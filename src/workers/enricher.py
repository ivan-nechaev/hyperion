from redis import Redis

from core.base_worker import BaseWorker
from core.proxy_manager import ProxyManager
from core.session_manager import SessionManager


class Enricher(BaseWorker):
	def __init__(self, redis: Redis, proxy_manager: ProxyManager, session_manager: SessionManager):
		super().__init__(
			redis=redis,
			proxy_manager=proxy_manager,
			queue_name="tasks:catalog",
			worker_name="CatalogSplitter"
		)
		