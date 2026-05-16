import asyncio
import logging

import time
from typing import Literal, get_args
from urllib.parse import urlparse

from core.schemas import ProxyData, ProxyVersion


logger = logging.getLogger(__name__)



from redis import asyncio as aioredis
class ProxyManager:
	def __init__(self, redis: aioredis.Redis, cooldown_sec: int = 300):
		self.redis = redis
		self.cooldown_sec = cooldown_sec
		self.key_pattern = "proxies:{version}:{status}"

	def _get_keys(self, version: ProxyVersion):
		"""Возвращает ключи для [ready, cooldown]"""
		return (
			self.key_pattern.format(version=version, status="ready"),
			self.key_pattern.format(version=version, status="cooldown")
		)

	def _url_to_dict(self, proxy_url: str) -> ProxyData:
		"""Превращает URL прокси в ProxyData"""
		parsed = urlparse(proxy_url)
		server = f"{parsed.scheme}://{parsed.hostname}:{parsed.port}"
		logger.info(f'{server}, {parsed.username}, {parsed.password}')
		return {
			"server": server,
			"username": parsed.username or "",
			"password": parsed.password or ""
		}

	async def get_proxy_data(self, version: ProxyVersion) -> ProxyData:
		"""
		Получить прокси объектом ProxyData (для Playwright)
		"""
		proxy_url = await self.get_proxy_url(version)
		return self._url_to_dict(proxy_url)

	async def get_proxy_url(self, version: ProxyVersion) -> str:
		"""
		Получить прокси (IPv4 или IPv6) формата: http://user:pass@ip:port
		Если прокси нет -> воркер ждет
		"""
		ready_key, _ = self._get_keys(version)

		# (key, value)
		_, proxy = await self.redis.blpop(ready_key, timeout=0)
	
		if proxy:
			return proxy.decode('utf-8')
	
	
	async def put_back(self, proxy: str, version: ProxyVersion):
		"""Возвращает прокси в конец очереди, если все прошло ок"""
		ready_key, _ = self._get_keys(version)
		await self.redis.rpush(ready_key, proxy)
	
	async def report_failure(self, proxy: str, version: ProxyVersion):
		"""Кидает прокси в cooldown очередь, если он перегрелся"""
		_, cooldown_key = self._get_keys(version)
		unban_time = time.time() + self.cooldown_sec
		#ZADD для сортированного set
		await self.redis.zadd(cooldown_key, {proxy: unban_time})
		

	async def restore_all_versions(self):
		"""Вход для фоновой задачи: проверка и IPv6, и IPv4"""
		for version in get_args(ProxyVersion):
			await self.restore_cooldown_proxies(version)


	async def restore_cooldown_proxies(self, version: ProxyVersion):
		'''Восстоновление прокси конкретной версии'''
		ready_key, cooldown_key = self._get_keys(version)
		now = time.time()

		#Получаем всех, кто возможно остыл (у кого 0 < score < now )
		expired_proxy = await self.redis.zrangebyscore(cooldown_key, 0, now)
		if not expired_proxy: return


		#пайплайн, чтобы операция либо выполнилась полностью, либо не выполнилась вовсе
		async with self.redis.pipeline(transaction=True) as pipe:
			for proxy_bytes in expired_proxy:
				proxy = proxy_bytes.decode("utf-8")

				#cooldown -> ready
				pipe.zrem(cooldown_key, proxy)
				pipe.rpush(ready_key, proxy)
			await pipe.execute()

		logger.info(f"{version}: {len(expired_proxy)} вернулись в строй по таймеру.")

	async def start_maintenance_loop(self, interval_sec: int = 30):
		"""
		Бесконечный цикл поддержки пула прокси
		"""
		logger.info("Фоновый мониторинг пула прокси запущен")
		while True:
			try:
				await self.restore_all_versions()
				await asyncio.sleep(interval_sec)
			except Exception as e:
				logger.error(f"Ошибка в цикле мониторинга пула прокси: {e}")
