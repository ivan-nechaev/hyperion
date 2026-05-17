import asyncio
import json
import logging
import math

import httpx
from redis import Redis

from core.base_worker import BaseWorker
from core.proxy_manager import ProxyManager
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


	async def process_task(self, task_data: dict):
		category_name = task_data["category_name"]
		search_query = task_data["search_query"]
		price_min = task_data["price_min"]
		price_max = task_data["price_max"]

		logger.info(f"Проверяю [{category_name}] ({price_min} - {price_max} руб.)")

		params = {
			"ab_testing": "false",
			"appType": 64,
			"autoselectFilters": "false",
			"curr": "rub",
			"dest": 1259570983,  
			"hide_vflags": 4294967296,
			"inheritFilters": "false",
			"lang": "ru",
			"locale": "ru",
			"query": search_query,
			"resultset": "catalog",
			"scale": 5,
			"spp": 30,
			"suppressSpellcheck": "false",
			"limit": 300,        
			"page": 1,
			"priceU": f"{price_min * 100};{price_max * 100}" 
		}

		proxy_url = await self.proxy_manager.get_proxy_url(self.proxy_version)
		session = await self.session_manager.get_session()

		headers = {
			"Accept": "*/*",
			"Cookie": session["cookies"],
			"User-Agent": session["user_agent"],
			"X-Requested-With": "XMLHttpRequest",
			"Referer": "https://www.wildberries.ru/"
    }

		is_failed = False

		try:
			async with httpx.AsyncClient(proxy=proxy_url, headers=headers, timeout=15) as client:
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
						await self._collect_ids(category_name, total, params, client)
					else:
						logger.debug(f"[{category_name}] Пусто...")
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
			if res.status_code == 200:
				products = res.json().get("products", [])
				return [prod["id"] for prod in products if "id" in prod]
		except Exception:
			logger.warning(f"Произошла ошибка при получении страницы")
			pass
		return []


	async def _collect_ids(self, category_name: str, total: int, base_params: dict, client: httpx.AsyncClient):
		max_pages = math.ceil(total / 300)

		all_skus = []
		if max_pages > 0:
			logger.info(f"[{category_name}] Всего скачиваю страниц: {max_pages}")
		
		tasks = [
			self._fetch_single_page(page, base_params, client) 
			for page in range(1, max_pages + 1)
		]

		pages_results = await asyncio.gather(*tasks)

		failed_count = 0
		for page_skus in pages_results:
			if page_skus:
				all_skus.extend(page_skus)
			else:
				failed_count += 1

		if failed_count > 0:
			logger.warning(f"[METRIC_PAGES] category='{category_name}' total_pages={max_pages} failed_pages={failed_count}")

		if all_skus:
			raw_ids = [str(sku) for sku in all_skus]
			await self.redis.rpush("tasks:enrich", *raw_ids)
			logger.info(f"[Splitter] Собрано и отправлено {len(raw_ids)} ID в 'tasks:enrich' для [{category_name}]")
	
	async def _return_task_to_queue(self, task_data: dict):
		await asyncio.sleep(1) #Чтобы не долбить вб быстрыми рестартами
		await self.redis.rpush(self.queue_name, json.dumps(task_data))