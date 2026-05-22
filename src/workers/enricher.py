import asyncio
import logging

import httpx
from redis import Redis

from core.base_worker import BaseWorker
from core.proxy_manager import ProxyManager
from core.session_manager import SessionManager
from clickhouse_connect.driver import ClickhouseClient

logger = logging.getLogger(__name__)
class Enricher(BaseWorker):
	def __init__(self, redis: Redis, proxy_manager: ProxyManager, session_manager: SessionManager, clickhouse_client: ClickhouseClient):
		super().__init__(
			redis=redis,
			proxy_manager=proxy_manager,
			queue_name="tasks:catalog",
			worker_name="CatalogSplitter"
		)
		self.proxy_version = "IPv4"
		self.session_manager = session_manager

		self.buffer_products = []
		self.buffer_metrics = []

		self.BATCH_SIZE_API = 100
		self.BATCH_SIZE_DB = 10_000

		self.semaphore = asyncio.Semaphore(25)
		self.ch_client = clickhouse_client

	async def process_task(self, ):
		pass
	
	async def fetch_single_card(self, client: httpx.AsyncClient, sku: int):
		"""Запрос для получения card.json"""
		url = self._get_card_json_url(sku)
		async with self.semaphore:
			proxy = await self.proxy_manager.get_proxy_url()
			try:
				res = await client.get(url, proxy=proxy, timeout=3)
				if res.status_code == 200:
					pass
			except Exception:
				return None

	def _get_card_json_url(sku: int) -> str:
		vol = sku // 100000 #Том
		part = sku // 1000 #Часть
		
		#Таблица маршрутизации серверов вб
		if vol >= 0 and vol <= 143: basket = "01"
		elif vol <= 287: basket = "02"
		elif vol <= 431: basket = "03"
		elif vol <= 719: basket = "04"
		elif vol <= 1007: basket = "05"
		elif vol <= 1061: basket = "06"
		elif vol <= 1115: basket = "07"
		elif vol <= 1169: basket = "08"
		elif vol <= 1313: basket = "09"
		elif vol <= 1601: basket = "10"
		elif vol <= 1655: basket = "11"
		elif vol <= 1919: basket = "12"
		elif vol <= 2045: basket = "13"
		elif vol <= 2189: basket = "14"
		elif vol <= 2405: basket = "15"
		elif vol <= 2621: basket = "16"
		elif vol <= 2837: basket = "17"
		else: basket = "18"
		
		return f"https://basket-{basket}.wbbasket.ru/vol{vol}/part{part}/{sku}/info/ru/card.json"