from abc import ABC, abstractmethod
import json
import logging

from redis import Redis
import asyncio

from core.proxy_manager import ProxyManager

logger = logging.getLogger(__name__)
class BaseWorker(ABC): #Может быть только с дочерним
	def __init__(self, redis: Redis, proxy_manager: ProxyManager, queue_name: str, worker_name: str):
		"""Базовый класс воркера для всех в системе"""
		self.redis = redis
		self.proxy_manager = proxy_manager
		self.queue_name = queue_name
		self.name = worker_name
		self._is_running = True

	async def run(self):
		"""Главный цикл воркера"""
		logger.info(f"Воркер [{self.name}] успешно запущен и слушает очередь {self.queue_name}")
		

		while self._is_running:
			try:
				task = await self.redis.blpop(self.queue_name, timeout=5)

				if task is None: 
					continue
			
				raw_data = task[1].decode('utf-8')

				try:
					task_data = json.loads(raw_data)
				except json.JSONDecodeError:
					logger.error(f"[{self.name}] Битая задача (Ошибка JSON decode): {raw_data}")
					continue
				
				try:
					await self.process_task(task_data)
				except Exception as e:
					logger.exception(f"[{self.name}] Ошибка при обработке задачи: {e}")

			except asyncio.CancelledError:
				logger.info(f"[{self.name}] Получен сигнал остановки контейнера. Завершаю работу...")
				self._is_running = False
				break
			except Exception as e:
				logger.error(f"[{self.name} Системная ошибка в цикле: {e}]")
				await asyncio.sleep(2)
		
	@abstractmethod
	async def process_task(self, task_data: dict):
		"""Метод должен быть переопределен каждым воркером"""
		pass