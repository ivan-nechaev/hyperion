from asyncio.log import logger
import json

import httpx
from redis import Redis

from core.base_worker import BaseWorker
from core.proxy_manager import ProxyManager
from core.schemas import CatalogTask


class CatalogScout(BaseWorker):
	def __init__(self, redis: Redis, proxy_manager: ProxyManager):
		super().__init__(
			redis=redis,
			proxy_manager=proxy_manager,
			queue_name="tasks:scout",
			worker_name="CatalogScout"
		)
		self.proxy_version = "IPv4"
		self.menu_url = "https://static-basket-01.wbbasket.ru/vol0/data/main-menu-ru-ru-v3.json"

	async def process_task(self, task_data: dict):
		"""
		Триггер зауска получения url.
		Ожидает {"action": "start"}
		"""

		logger.info("[Scout] Начинаю сбор актуального дерева категорий Wildberries")
	
		proxy_url = await self.proxy_manager.get_proxy_url(self.proxy_version)

		try:
			async with httpx.AsyncClient(proxy=proxy_url, timeout=15) as client:
				res = await client.get(self.menu_url)
				if res.status_code != 200: 
					logger.error(f"[Scout] WB вернул код: {res.status_code} при запросе каталога")
					return
				catalog_tree = res.json()

				# Возвращаем прокси в пул (ок)
				if proxy_url:
					await self.proxy_manager.put_back(proxy_url, self.proxy_version)

				# Обход дерева категорий
				total_added = 0
				for root_node in catalog_tree:
					total_added += await self._traverse_tree(root_node)
				
				logger.info(f"[Scout] Сбор завершен! Создано {total_added} стартовых задач (url) в 'tasks:catalog'")

		except Exception as e:
			logger.error(f"[Scout] Ошибка при парсинге дерева категорий: {e}")
			if proxy_url: 
				await self.proxy_manager.report_failure(proxy_url, self.proxy_version)
			
			await self.redis.rpush(self.queue_name, json.dumps(task_data))

	async def _traverse_tree(self, node: dict) -> int:
		"""
		Рекурсивная функция обхода дерева котолога.
		Ищет конечные категории и отправляет в очередь 'tasks:catalog'
		"""
		added_count = 0
		url = node.get("url")
		childs = node.get("childs")
		search_query = node.get("searchQuery")

		if not childs and url and search_query: #Категория дочерняя и готова к парсингу
			start_task: CatalogTask = {
				"category_name": node.get("name", "Unknown"),
				"url": url,
				"search_query": search_query,
				"pages": None,
				"price_min": 1,
				"price_max": 1_000_000
			}
		
			await self.redis.rpush("tasks:catalog", json.dumps(start_task))
			added_count += 1
		
		elif isinstance(childs, list):
			for child in childs:
				added_count += await self._traverse_tree(child)
		
		return added_count