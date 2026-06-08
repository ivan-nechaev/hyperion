from asyncio.log import logger
import json

import httpx
from redis import Redis

from core.base_worker import BaseWorker
from core.proxy_manager import ProxyManager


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

		except Exception as e:
			logger.error(f"[Scout] Ошибка при парсинге дерева категорий: {e}")
			if proxy_url: 
				await self.proxy_manager.report_failure(proxy_url, self.proxy_version)
			await self.redis.rpush(self.queue_name, json.dumps(task_data))
			return 

		if catalog_tree:
				try:
					# Обход дерева категорий
					seed_queries = set()
					for root_node in catalog_tree:
						self._traverse_tree(root_node, seed_queries)

					if seed_queries:
						await self.redis.rpush("tasks:catalog", *seed_queries)

					logger.info(f"[Scout] Сбор завершен! Создано {len(seed_queries)} стартовых задач (запросов) в 'tasks:catalog'")
				except Exception as e:
					logger.error(f"[Scout] Ошибка при парсинге: {e}")


	def _traverse_tree(self, node: dict, results_list: set) -> int:
		"""
		Рекурсивная функция обхода дерева котолога.
		Ищет конечные категории и отправляет в очередь 'tasks:catalog'
		"""
		url = node.get("url")
		childs = node.get("childs")
		category_name = node.get("name")

		if not childs and url and category_name: #Категория дочерняя и готова к парсингу
			clean_name = category_name.strip().lower()
			results_list.add(clean_name)
		
		elif isinstance(childs, list):
			for child in childs:
				self._traverse_tree(child, results_list)