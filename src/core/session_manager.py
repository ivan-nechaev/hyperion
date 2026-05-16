import asyncio
import json
import logging
from redis import asyncio as aioredis
from core.schemas import SessionData

# from typing import TYPE_CHECKING
# if TYPE_CHECKING:
from core.session_generator import SessionGenerator

logger = logging.getLogger(__name__)
class SessionManager:
	def __init__(self, redis: aioredis.Redis, generator: SessionGenerator = None,  target_limit: int = 10):
		self.redis = redis
		self.ready_key = "sessions:ready"
		self.target_limit = target_limit
		self.generator = generator
		self._is_generating = False #Генерируются ли сессии

	async def get_session(self) -> SessionData:
		"""
		Получить сессию
		Если нет -> воркер ждет
		"""

		# (key, value)
		_, raw = await self.redis.blpop(self.ready_key, timeout=0)
		return json.loads(raw.decode('utf-8'))

	async def add_session(self, session_data: dict):
		"""Добавить новую сессию в очередь"""
		data_str = json.dumps(session_data)
		logger.debug(data_str)
		await self.redis.rpush(self.ready_key, data_str)

	async def _maintain_pool(self):
		"""Фоновая задача. Проверяет остаток и дозаправляет, если нужно."""
		if self._is_generating:
			logger.debug("Генерация сессий уже идет, прпоускаем цикл проверки.")
			return 
		
		cur_count = await self.redis.llen(self.ready_key)
		needed_count = self.target_limit - cur_count
		if needed_count > 0: 
			logger.info(f"Пул сессий просел: {cur_count}/{self.target_limit}. Генерируем {needed_count} шт.")
			self._is_generating = True
			try:
				await self.generator.generate_batch(needed_count, self)
				
			except Exception as e:
				logger.error(f"Ошибка при фоновом пополнении сессий: {e}")
			finally:
				self._is_generating = False

	async def start_maintenance_loop(self, interval_sec: int = 10):
		"""
		Бесконечный цикл поддержки пула сессий
		"""
		logger.info("Фоновый монитор пула сессий запущен")
		while True:
			try:
				await self._maintain_pool()
				await asyncio.sleep(interval_sec)
			except Exception as e:
				logger.error(f"Ошибка в цикле мониторинга сессий: {e}")