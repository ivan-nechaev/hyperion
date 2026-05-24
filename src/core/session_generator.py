import asyncio
import logging
from typing import TYPE_CHECKING

from playwright.async_api import async_playwright
from playwright_stealth import Stealth

from core.proxy_manager import ProxyManager
from core.schemas import ProxyVersion, SessionData

if TYPE_CHECKING:
	from core.session_manager import SessionManager
	
USER_AGENT = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
logger = logging.getLogger(__name__)
class SessionGenerator:
	def __init__(self, proxy_manager: ProxyManager):
		self.proxy_manager = proxy_manager
		self.proxy_version: ProxyVersion = "IPv4"

	async def generate_batch(self, count: int, session_manager: "SessionManager"):
		"""Создает определенное количество сессий и добавляет в менеджер"""
		try:
			async with async_playwright() as p:
				browser = await p.chromium.launch(
					headless=True, 
					args=["--no-sandbox", "--disable-setuid-sandbox", "--disable-dev-shm-usage"] #чтобы не падало от нехватки памяти
				)

				for _ in range(count):
					context = None
					page = None
					proxy_url = None
					is_failled = False
					try:
						proxy_url = await self.proxy_manager.get_proxy_url(self.proxy_version)
						proxy = self.proxy_manager._url_to_dict(proxy_url)


						context = await browser.new_context(
							user_agent=USER_AGENT,
							proxy=proxy
						)

						page = await context.new_page()
						await Stealth().apply_stealth_async(page)

						await page.goto("https://www.wildberries.ru/", wait_until='networkidle', timeout=60_000)

						await asyncio.sleep(2)

						cookies = await context.cookies()
						cookie_str = "; ".join([f"{c['name']}={c['value']}" for c in cookies])
						ua = await page.evaluate("navigator.userAgent")

						if "x_wbaas_token" in cookie_str or "wbaas" in cookie_str.lower():
							data: SessionData = {
								"cookies": cookie_str,
								"user_agent": ua
							}
							await session_manager.add_session(data)
						else: 
							logger.warning('Не удалось получить x_wbaas_token')
							continue
					except Exception as inner_e:
						logger.error(f"Ошибка при генерации одной сессии: {inner_e}")
						is_failled = True

					finally:
						if proxy_url: 
							if not is_failled: 
								await self.proxy_manager.put_back(proxy_url, version=self.proxy_version)
							else: 
								await self.proxy_manager.report_failure(proxy_url, version=self.proxy_version)
						if page: await page.close()
						if context: await context.close()
			if browser:
				await browser.close()

		except Exception as e:
			logger.error(f"Ошибка при генерации пачки сессии: {e}")


