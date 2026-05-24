import asyncio
import json
import logging
import random

import httpx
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
		self.buffer_metrics = []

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
		session = await self.session_manager.get_session()
		is_failed = False

		try:
			async with httpx.AsyncClient(proxy=proxy) as client:
				detail_json, cards_dict = await self.fetch_cards_data(client, session, skus_batch)
				
				if detail_json is None:
					raise ValueError("Пустой ответ от вб")

				products = detail_json.get("products", [])
				for prod in products:
					sku = prod.get("id")

					card_meta = cards_dict.get(sku, {}) if cards_dict else {}

					raw_combined = {
						"pulse_data": prod,
						"meta_data": card_meta
					}

					#Сериализуем в строку для кликхауса
					raw_json_str = json.dumps(raw_combined, ensure_ascii=False)

					status = "ok" if card_meta else "partial"
					self.buffer_products.append([sku, raw_json_str, status])

				if len(self.buffer_products) >= self.BATCH_SIZE_DB:
					await self._flush_to_db()
		except Exception as e:
			is_failed = True
			logger.error(f'[Enricher] Критическая ошибка: {e}')
			await self._return_skus_to_queue(skus_batch)
		finally:
			if proxy:
				await self.proxy_manager.put_back(proxy, self.proxy_version)
			if session and not is_failed:
				await self.session_manager.add_session(session)



	async def _fetch_single_card(self, client: httpx.AsyncClient, sku: int):
		"""Запрос для получения card.json"""
		url = await self.basket_router.get_card_url(sku)
		try:
			res = await client.get(url, timeout=3)
			if res.status_code == 200:
				data = json.loads(res.read())
				return {
					"sku": sku,
					"description": data.get("description", ''),
					"options": data.get("options", [])
				}
			logger.warning(f"[Enricher] WB вернул {res.status_code}")
			return None
		except Exception:
			return None

	async def fetch_cards_data(self, client: httpx.AsyncClient, session: SessionData, skus: list[int]):
		"""Сбор всех данных пачки: 1 на весь пакет + отдельно на каждый card.json"""
		headers = self._build_headers(session)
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

			detail_res = cards_result[0] #Результат общего запроса
			cards_data = cards_result[1:] #Результаты одиночный запросов

			if isinstance(detail_res, httpx.Response) and detail_res.status_code == 200:
				detail_json = json.loads(detail_res.read())

				cards_dict = {
					item["sku"]: item
					for item in cards_data
					if isinstance(item, dict)
				}
				return detail_json, cards_dict
			return None, None
		except Exception as e:
			logging.error(f"[Enricher] Ошибка выкачивания: {e}")
			return None, None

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