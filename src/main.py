import argparse
import logging

import asyncio
from redis.asyncio import Redis

from core.proxy_manager import ProxyManager
from core.seeder import ProxySeeder
from core.session_generator import SessionGenerator
from core.session_manager import SessionManager
from workers.catalog_scout import CatalogScout
from workers.catalog_splitter import CatalogSplitter


logger = logging.getLogger(__name__)



async def run_orchestrator(redis: Redis):
	"""Заливает прокси и запускает фоновые задачи"""
	logger.info("Запуск оркестратора...")
	
	# Компоненты управления
	proxy_manager = ProxyManager(redis, cooldown_sec=300)
	session_generator = SessionGenerator(proxy_manager)
	session_manager = SessionManager(
		redis=redis,
		generator=session_generator,
		target_limit=30
	)

	#Заливаем прокси в Redis
	seeder = ProxySeeder(proxy_manager)
	await seeder.seed_from_files(overwrite=True)

	#Запускаем фоновые задачи
	session_task = asyncio.create_task(session_manager.start_maintenance_loop(interval_sec=30))
	proxy_task = asyncio.create_task(proxy_manager.start_maintenance_loop(interval_sec=60))
	maintainer_tasks = [session_task, proxy_task]

	try:
		while True: await asyncio.sleep(3600)
	except asyncio.CancelledError:
		logger.info("Получен сигнал остановки оркестратора. Завершаем...")
	finally:
		logger.info("Очистка ресурсов: отмена фоновых задач")

		for task in maintainer_tasks:
			if not task.done(): task.cancel()

		await asyncio.gather(*maintainer_tasks, return_exceptions=True)
		logger.info("Все фоновые процессы оркестратора остановлены. Выход...")


async def main():
	# Аргументы командной строки
	parser = argparse.ArgumentParser(description="Hyperion Parser CLI Pipeline")
	parser.add_argument(
			'--worker', 
			type=str, 
			required=True, 
			choices=['orchestrator', 'scout', 'splitter', 'enricher'],
			help="Какую роль или воркера запустить в этом контейнере"
	)
	args = parser.parse_args()

	redis = await Redis.from_url("redis://redis:6379")
	proxy_manager = ProxyManager(redis)
	session_manager = SessionManager(redis)
	try:
		if args.worker == 'orchestrator':
			await run_orchestrator(redis)
		elif args.worker == 'scout':
				worker = CatalogScout(redis=redis, proxy_manager=proxy_manager)
				await worker.run()
		elif args.worker == 'splitter':
				worker = CatalogSplitter(redis=redis, proxy_manager=proxy_manager, session_manager=session_manager)
				await worker.run()
				
		elif args.worker == 'enricher':
				await asyncio.sleep(5)
		
	except asyncio.CancelledError:
			logger.info(f"Получен сигнал отмены для роли [{args.worker}]. Завершение...")
	except Exception as e:
			logger.critical(f"Критическая ошибка в работе роли [{args.worker}]: {e}")
	finally:
			await redis.aclose()

if __name__ == "__main__":
	try:
		asyncio.run(main())
	except KeyboardInterrupt:
		pass