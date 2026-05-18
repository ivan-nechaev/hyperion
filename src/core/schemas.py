from typing import List, Literal, TypedDict

class SessionData(TypedDict):
	"""Данные сессии: cookies, user_agent"""
	cookies: str
	user_agent: str

class ProxyData(TypedDict):
	"""Данные прокси: server, username, password"""
	server: str
	username: str
	password: str

class CatalogTask(TypedDict):
	"""Задача для очереди каталог"""
	category_name: str
	url: str
	search_query: str
	pages: List[int] | None
	price_min: int
	price_max: int

ProxyVersion = Literal["IPv4", "IPv6"]
