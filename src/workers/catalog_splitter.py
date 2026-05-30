import asyncio
import json
import logging
import math
import random

import httpx
from redis import Redis

from core.base_worker import BaseWorker
from core.proxy_manager import ProxyManager
from core.schemas import CatalogTask, SessionData
from core.session_manager import SessionManager

logger = logging.getLogger(__name__)
class CatalogSplitter(BaseWorker):
	def __init__(self, redis: Redis, proxy_manager: ProxyManager, session_manager: SessionManager):
		super().__init__(
			redis=redis,
			proxy_manager=proxy_manager,
			queue_name="tasks:catalog",
			worker_name="CatalogSplitter"
		)
		self.proxy_version = "IPv6"
		self.session_manager = session_manager
		self.search_url = "https://www.wildberries.ru/__internal/u-search/exactmatch/ru/common/v18/search"



	async def process_task(self, task_data: CatalogTask):
		category_name = task_data["category_name"]
		price_min = task_data["price_min"]
		price_max = task_data["price_max"]
		pages_to_fetch = task_data.get("pages")

		logger.info(f"Проверяю [{category_name}] ({price_min} - {price_max} руб.)")


		proxy_url = await self.proxy_manager.get_proxy_url(self.proxy_version)
		session = await self.session_manager.get_session()

		params = self._build_params(task_data)
		headers = self._build_headers(session)


		is_failed = False
		try:
			async with httpx.AsyncClient(proxy=proxy_url, headers=headers, timeout=20) as client:
				#Точечная докачка страниц
				if isinstance(pages_to_fetch, list):
					await self._collect_ids(task_data, client)
					return

				res = await client.get(self.search_url, params=params)
				if res.status_code != 200:
					logger.error(f"[Splitter] WB вернул статус {res.status_code}")
					if proxy_url:
						if res.status_code == 498:
							is_failed = True
						await self._return_task_to_queue(task_data)
					return 
				
				data = res.json()
				total = data.get("total", 0)


				if total > 10_000 and price_min < price_max:
					mid_price = (price_min + price_max) // 2

					task_left = {**task_data, "price_min": price_min, "price_max": mid_price}
					task_right = {**task_data, "price_min": mid_price+1, "price_max": price_max}

					await self.redis.rpush(self.queue_name, json.dumps(task_left))
					await self.redis.rpush(self.queue_name, json.dumps(task_right))

					logger.info(f"[{category_name}] Роняем лимит ({total} > 10к). Дробим цены.")
				
				else:
					if total > 0:
						max_pages = min(34, math.ceil(total / 300))
						task_data["pages"] = list(range(1, max_pages+1))


						await self._collect_ids(task_data, client)
					else:
						logger.debug(f"[{category_name}] Пусто...")
		except httpx.ConnectTimeout:
			logger.warning(f"[Splitter] Время подключения истекло.")
			is_failed = True
			await self._return_task_to_queue(task_data)
		except httpx.ReadTimeout:
			logger.warning(f"[Splitter] Время чтения истекло.")
			is_failed = True
			await self._return_task_to_queue(task_data)
		except Exception as e:
			logger.error(f"[Splitter] Ошибка в категории {category_name}: {e}", exc_info=True)
			is_failed = True
			await self._return_task_to_queue(task_data)
		finally:
			if proxy_url:
					if is_failed:
						await self.proxy_manager.report_failure(proxy_url, self.proxy_version)
					else:
						await self.proxy_manager.put_back(proxy_url, self.proxy_version)
			if session:
				if not is_failed:
					await self.session_manager.add_session(session)
				pass

	async def _fetch_single_page(self, page: int, base_params: dict, client: httpx.AsyncClient) -> list:
		"""Метод для скачивания конкретной страницы"""
		page_params = {**base_params, "page": page}
		try:
			res = await client.get(self.search_url, params=page_params)
			data = res.json()

			if res.status_code == 200:
				products = data.get("products", [])
				return [prod["id"] for prod in products if "id" in prod]

			if "page param malformed" in data.get("error", ""):
				logger.debug(f"Конец каталога на странице {page}.")
				return []

			return None
		except Exception:
			logger.warning(f"Произошла ошибка при получении страницы")
			pass
			return None


	async def _collect_ids(self, task_data: CatalogTask, client: httpx.AsyncClient):
		category_name = task_data["category_name"]
		pages_to_fetch = task_data["pages"]
		base_params = self._build_params(task_data)

		sem = asyncio.Semaphore(5) #Чтобы не спалиться, когда делаю на сервере. (Он отправляет сразу овер много запросов)

		async def sem_fetch(page: int):
			async with sem:
				await asyncio.sleep(random.uniform(0.02, 0.12))
				return await self._fetch_single_page(page, base_params, client)

		tasks = [sem_fetch(page) for page in pages_to_fetch]
		pages_results = await asyncio.gather(*tasks)

		failed_pages = []
		all_skus = []

		for page_num, page_skus in zip(pages_to_fetch, pages_results):
			if page_skus is not None:
				all_skus.extend(page_skus)
			else:
				failed_pages.append(page_num)

		failed_count = len(failed_pages)
		if failed_count > 0:
			logger.warning(f"[METRIC_PAGES] category='{category_name}' failed_pages={failed_count}")

			task_data["pages"] = failed_pages
			await self._return_task_to_queue(task_data)

		if all_skus:
			raw_ids = [str(sku) for sku in all_skus]
			await self.redis.sadd("tasks:enrich", *raw_ids)
			logger.info(f"[Splitter] Собрано и отправлено {len(raw_ids)} ID в 'tasks:enrich' для [{category_name}]")
	


	async def _return_task_to_queue(self, task_data: CatalogTask):
		async def _delayed_push():
			await asyncio.sleep(1) #Чтобы не долбить вб быстрыми рестартами
			await self.redis.rpush(self.queue_name, json.dumps(task_data))

		asyncio.create_task(_delayed_push())





	def _build_params(self, task_data: CatalogTask) -> dict:
		"""Получить параметры запроса к вб"""
		return {
			"ab_testing": "false",
			"appType": 64,
			"autoselectFilters": "false",
			"curr": "rub",
			"dest": 1259570983,  
			"hide_vflags": 4294967296,
			"inheritFilters": "false",
			"lang": "ru",
			"locale": "ru",
			"query": task_data['search_query'],
			"resultset": "catalog",
			"scale": 5,
			"spp": 30,
			"suppressSpellcheck": "false",
			"limit": 300,        
			"page": 1,
			"priceU": f"{task_data['price_min'] * 100};{task_data['price_max'] * 100}" 
		}
	
	def _build_headers(self, session: SessionData) -> dict:
		"""Получить headers зароса"""
		return {
			"Accept": "*/*",
			"Cookie": session["cookies"],
			"User-Agent": session["user_agent"],
			"X-Requested-With": "XMLHttpRequest",
			"Referer": "https://www.wildberries.ru/"
    }
	