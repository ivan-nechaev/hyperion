import asyncio
import json
import logging
import random

from curl_cffi import AsyncSession, Response

from redis import Redis

from core.base_worker import BaseWorker
from core.proxy_manager import ProxyManager
from core.schemas import SessionData
from core.session_manager import SessionManager
from clickhouse_connect.driver import Client

from core.wb_basket_router import WBBasketRouter

logger = logging.getLogger(__name__)
class Enricher(BaseWorker):
	def __init__(self,
		redis: Redis,
		proxy_manager: ProxyManager,
		session_manager: SessionManager,
		wb_basket_router: WBBasketRouter,
		clickhouse_client: Client
	):
		super().__init__(
			redis=redis,
			proxy_manager=proxy_manager,
			queue_name="tasks:enrich",
			worker_name="Enricher"
		)
		self.proxy_version = "IPv4"
		self.session_manager = session_manager

		self.buffer_products = []

		self.BATCH_SIZE_API = 100
		self.BATCH_SIZE_DB = 5_000

		self.basket_router = wb_basket_router
		self.semaphore = asyncio.Semaphore(5)
		self.ch_client = clickhouse_client

	async def run(self):
		"""Переопределение главного цикла для работы с пачками"""
		logger.info(f"[{self.name}] Запущен, читает из {self.queue_name} по {self.BATCH_SIZE_API} артикулов")

		while self._is_running:
			try:
				raw_skus = await self.redis.spop(self.queue_name, self.BATCH_SIZE_API)

				if not raw_skus:
					if len (self.buffer_products) > 0:
						logger.info(f"[{self.name}] Очередь пуста. Принудительно сбрасываю остатки ({len(self.buffer_products)} шт)")
						await self._flush_to_db()

					await asyncio.sleep(2)
					continue

				skus_batch = [
					int(sku.decode('utf-8')) if isinstance(sku, bytes) else int(sku) 
					for sku in raw_skus
				]

				logger.debug(f"[{self.name}] Взято {len(skus_batch)} артикулов в работу")
				await self.process_task(skus_batch)
			except asyncio.CancelledError:
				logger.info(f"[{self.name}] Получен сигнал остановки...")
				self._is_running = False
				break
			except Exception as e:
				logger.exception(f"[{self.name}] Ошибка в главном цикле: {e}")
				await asyncio.sleep(1)


	async def process_task(self, skus_batch: list[int]):
		proxy = await self.proxy_manager.get_proxy_url(self.proxy_version)
		proxies = {"http": proxy, "https": proxy}
		session = await self.session_manager.get_session()
		is_failed = False
		
		try:
			async with AsyncSession(proxies=proxies, impersonate="chrome120", timeout=15.0) as client:
				success_skus, failed_skus = await self.fetch_cards_data(client, session, skus_batch)
				logger.warning(failed_skus)
				#Скидываем хорошие карточки в буфер
				if success_skus:
					self.buffer_products.extend(success_skus)

				#Возвращаем сломанные артикулы в enrich очередь
				if failed_skus:
					await self._return_skus_to_queue(failed_skus)

				#Если буфер переполнил, скидываем все в кликхаус
				if len(self.buffer_products) >= self.BATCH_SIZE_DB:
					asyncio.create_task(self._flush_to_db())

		except Exception as e:
			is_failed = True
			logger.error(f'[Enricher] Критическая ошибка: {e}')
			await self._return_skus_to_queue(skus_batch)
		finally:
			if proxy:
				if not is_failed:
					await self.proxy_manager.put_back(proxy, self.proxy_version)
				else:
					await self.proxy_manager.report_failure(proxy, self.proxy_version)
			if session and not is_failed:
				await self.session_manager.add_session(session)



	async def _fetch_single_card(self, client: AsyncSession, sku: int):
		"""Запрос для получения card.json"""
		url = await self.basket_router.get_card_url(sku)
		try:
			res = await client.get(url, timeout=3)
			if res.status_code == 200:
				data = res.json()
				return {
					"sku": sku,
					"description": data.get("description", ''),
					"options": data.get("options", [])
				}
			logger.warning(f"[Enricher] WB вернул {res.status_code}")
			return None
		except Exception:
			return None

	async def fetch_cards_data(self, client: AsyncSession, session: SessionData, skus: list[int]):
		"""Сбор всех данных пачки: 1 на весь пакет + отдельно на каждый card.json"""
		headers = self._build_headers(session)
		success_skus = []
		failed_skus = []
		
		try:
			nm_param = ';'.join(map(str, skus))
			detail_url = f"https://www.wildberries.ru/__internal/u-card/cards/v4/detail?appType=1&curr=rub&dest=1259570991&spp=30&hide_vflags=4294967296&ab_testing=false&lang=ru&nm={nm_param}"
			
		
			async def sem_fetch(sku: int):
				async with self.semaphore:
					await asyncio.sleep(random.uniform(0.02, 0.12))
					return await self._fetch_single_card(client, sku)

			tasks = [sem_fetch(sku) for sku in skus]
			cards_result = await asyncio.gather(
				client.get(detail_url, headers=headers, timeout=10.0), #Общий	запрос на всю пачку
				*tasks, 
				return_exceptions=True
			)

			detail_res = cards_result[0] # Результат общего запроса
			cards_data = cards_result[1:] #Результаты одиночный запросов

			#Если общий запрос упал
			if not isinstance(detail_res, Response) or detail_res.status_code != 200:
				status = getattr(detail_res, "status_code", type(detail_res).__name__)
				raise ValueError(f"Ошибка получения detail. Код: {status}")
			
			products = detail_res.json().get("products", [])
			cards_dict = {item["sku"]: item for item in cards_data if isinstance(item, dict)}
			
			#склейка и фильтрация
			for prod in products:
				sku  = prod.get("id")
				if not sku:
					logger.warning('sku нет')
					continue
				
				try: 
					card_meta = cards_dict.get(sku, {})
					status = 'ok' if card_meta else "partial"
					raw_json = json.dumps({"pulse_data": prod, "meta_data": card_meta}, ensure_ascii=False)
					success_skus.append([sku, raw_json, status])

				except Exception as e:
					logger.error(f"[{self.name}] Ошибка сборки артикула {sku}: {e}")
					failed_skus.append(sku)
			return success_skus, failed_skus
		except Exception as e:
			logging.error(f"[Enricher] Ошибка выкачивания: {e}")
			raise e

	def _build_headers(self, session: SessionData) -> dict:
		"""Получить headers зароса"""
		return {
			"Accept": "*/*",
			"Cookie": session["cookies"],
			"User-Agent": session["user_agent"],
			"X-Requested-With": "XMLHttpRequest",
			"Referer": "https://www.wildberries.ru/"
    }

	async def _flush_to_db(self):
		"""Ассинхронный сброс буфера в кликхаус"""
		if not self.buffer_products:
			return
		
		data = self.buffer_products.copy()
		self.buffer_products.clear()

		try:
			await asyncio.to_thread(
				self.ch_client.insert,
				'raw_enrich_cards',
				data,
				column_names=['nm_id', 'raw_data', 'status']
			)
			logger.info(f"[Enricher] Сброшено {len(data)} сырых карточек в кликхаус")
		
		except Exception as e:
			logger.error(f"[Enricher] Ошибка записи в CH: {e}")
			self.buffer_products.extend(data)

	async def _return_skus_to_queue(self, skus: list[int]):
		"""Возвращает пачку артикулов обратно в redis при ошибке"""
		async def _delayed_push():
			await asyncio.sleep(2) #чтобы не долбить WB сразу же
			raw_ids = [str(sku) for sku in skus]
			if raw_ids:
				#возввращаем
				await self.redis.sadd(self.queue_name, *raw_ids)
				logger.info(f"[{self.name}] Успешно спас и вернул {len(raw_ids)} артикулов в очередь.")

		#Чтобы не блокировалось
		asyncio.create_task(_delayed_push())