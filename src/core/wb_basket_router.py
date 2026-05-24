import logging
import re

import httpx
from redis import asyncio as aioredis
from core.proxy_manager import ProxyManager
from core.schemas import ProxyVersion

logger = logging.getLogger(__name__)
class WBBasketRouter:
	def __init__(self, redis: aioredis.Redis, proxy_manager: ProxyManager = None):
		self.redis = redis
		self.proxy_manager = proxy_manager
		self.proxy_version: ProxyVersion = "IPv4"
		self.wb_basket_key = "wb:basket"
		self.js_url = "https://static-basket-01.wbbasket.ru/vol2/site/app/entry.a9a09307b07d6fb9b59f.js"

	
	async def update_routes(self):
		"""Обновляет маршрутизацию и записывает её в redis wb:basket"""
		proxy = await self.proxy_manager.get_proxy_url(self.proxy_version)
		try:
			async with httpx.AsyncClient(proxy=proxy, timeout=15) as client:
				res = await client.get(self.js_url)
				js_code = res.text
		except Exception as e:
				logger.error(f"Ошибка при получении маршрутизации баскетов вб: {e}")
				return
		finally:
				if proxy:
					await self.proxy_manager.put_back(proxy, self.proxy_version)

		func_pattern = re.compile(
			r"volHostV2\s*\(\s*e\s*,\s*t\s*=\s*!1\s*\)\s*\{.*?switch\s*\(\s*!0\s*\)\s*\{(.*?)\}",
			re.DOTALL
		)

		match = func_pattern.search(js_code)
		if not match:
			return
		
		switch_body = match.group(1)
		case_pattern = re.compile(r'case.*?<=\s*(\d+):\s*r\s*=\s*[\'"](\d+)[\'"]', re.DOTALL)
		matches = case_pattern.findall(switch_body)

		if not matches: 
			return

		try:
			pipe = self.redis.pipeline()
			pipe.delete(self.wb_basket_key)

			zset_data = {f"{limit}:{basket_id}": int(limit) for limit, basket_id in matches}
			pipe.zadd(self.wb_basket_key, zset_data)
			await pipe.execute()

			logger.info("Маршрутизация баскетов успешно обновлена")
		except Exception as e:
			logger.error(f"[WBBasketRouter] Ошибка в получении маршутизации баскетов: {e}")


		
	async def _get_basket(self, sku: int) -> str:
		vol = sku // 100_000

		try:
			res = await self.redis.zrange(
				self.wb_basket_key,
				start=vol,
				end=float('inf'),
				byscore=True,
				offset=0,
				num=1
			)

			if res:
				res_str = res[0].decode('utf-8') if isinstance(res[0], bytes) else res[0]
				return res_str.split(':')[1]
		
			#Если привысил все лимиты, возвращаем дефолтный последний баскет
			last_element = await self.redis.zrange(self.wb_basket_key, start=-1, stop=-1)

			if last_element:
				res_str = last_element[0].decode('utf-8') if isinstance(last_element[0], bytes) else last_element[0]
				return res_str.split(':')[1]
			
			raise ValueError("Таблица маршрутизации в Redis пуста")
		
		except Exception as e:
			logger.error(f"[WBBasketRouter] Ошибка при получении баcкета для SKU {sku}: {e}")
			return -1

	async def get_card_url(self, sku: int) -> str:
		"""Генерирует ссылку на card.json"""

		basket = await self._get_basket(sku)
		vol = sku // 100_000
		part = sku // 1_000

		return f"https://basket-{basket}.wbbasket.ru/vol{vol}/part{part}/{sku}/info/ru/card.json"
	

