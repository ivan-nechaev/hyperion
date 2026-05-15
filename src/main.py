import asyncio
import logging
from core.seeder import ProxySeeder
from core.proxy_manager import ProxyManager
from redis import asyncio as aioredis

from core.session_generator import SessionGenerator
from core.session_manager import SessionManager

# Логирование
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s [%(levelname)s] %(name)s: %(message)s'
)
logger = logging.getLogger(__name__)



async def session_maintainer_task(session_manager: SessionManager):
    """Фоновая задача, которая следит за баком с сессиями"""
    logger.info("⚙️ Фоновый монитор сессий запущен.")
    while True:
        try:
            await session_manager.maintain_pool()
        except Exception as e:
            logger.error(f"❌ Ошибка в цикле мониторинга: {e}")
        
        # Проверяем каждые 30 секунд. 
        # Если сессий мало — запустится генератор, если норма — просто поспит.
        await asyncio.sleep(30)


async def bootstrap():
    try:
        # 1. Подключаемся к Redis
        redis = await aioredis.from_url("redis://redis:6379")

        # 2. Создаем компонентыы
        proxy_manager = ProxyManager(redis, cooldown_sec=300)

        session_generator = SessionGenerator(proxy_manager)
        session_manager = SessionManager(
            redis=redis,
            generator=session_generator,
            target_limit=10
        )
        

        # 2. Заливаем прокси
        seeder = ProxySeeder(proxy_manager)
        await seeder.seed_from_files(overwrite=True)
        
        # 3. Создаем сессии
        maintainer_task = asyncio.create_task(session_maintainer_task(session_manager))

        while True:
            current_sessions = await session_manager.redis.llen(session_manager.ready_key)
            logger.info(f"📊 Текущее состояние пула сессий: {current_sessions}/10")

            await asyncio.sleep(5)
        
        # 3. Воркеры
        print("Система инициализирована и готова к работе.")
    except asyncio.CancelledError:
         logger.info("Получен сигнал на остановку...")
    
    except Exception as e:
         print(f"Критическая ошибка при запуске: {e}")
    finally:
         await redis.aclose()
         logger.info("Ресурсы очищены. Выход.")

if __name__ == "__main__":
    try:
        asyncio.run(bootstrap())
    except KeyboardInterrupt:
        pass