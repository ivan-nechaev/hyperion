import logging
from pathlib import Path
from typing import get_args

from src.core.proxy_manager import ProxyManager, ProxyVersion


logger = logging.getLogger(__name__)
class ProxySeeder:
	def __init__(self, manager: ProxyManager, data_dir: str = "data/proxies"):
		self.manager = manager,
		self.data_dir = Path(data_dir)
	
	async def seed_from_files(self, overwrite: bool = True):
		"""
		Наполняет Redis прокси из файла.
		overwrite=Ture, очищет текущие очереди перед заливкой
		"""
		for version in get_args(ProxyVersion):
			file_path = self.data_dir / f"proxies_{version}.txt"

			if not file_path.exists():
				logger.warging(f"Файл {file_path} не найден. Пропускаем {version} прокси.")
				continue
				
			#Читаем и чистим строки
			with open(file_path, "r", encoding="utf-8") as f:
				proxies = [line.strip() for line in f if line.strip()]

			if not proxies:
				logger.warning(f"Файл {file_path} пуст.")
				continue

			ready_key, cooldown_key = self.manager._get_keys(version)

			if overwrite:
				# Полная очистка перед стартом
				await self.manager.redis.delete(ready_key, cooldown_key)
				logger.info(f"Очереди для {version} очищены.")
			
			#Заливаем пачкой 
			await self.manager.redis.rpush(ready_key, *proxies)
			logger.info(f"Загружено {len(proxies)} прокси в очередь {version}.")