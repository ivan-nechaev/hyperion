import asyncio
from core.seeder import ProxySeeder
from core.proxy_manager import ProxyManager
from redis import asyncio as aioredis


async def bootstrap():
    # 1. Подключаемся к Redis
    redis = await aioredis.from_url("redis://localhost")
    manager = ProxyManager(redis, cooldown_sec=300)
    
    # 2. Заливаем прокси
    seeder = ProxySeeder(manager)
    await seeder.seed_from_files(overwrite=True)
    
    # 3. Воркеры
    print("Система инициализирована и готова к работе.")

if __name__ == "__main__":
	asyncio.run(bootstrap())