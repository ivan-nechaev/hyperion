from typing import Literal, TypedDict

class SessionData(TypedDict):
	"""Данные сессии: cookies, user_agent"""
	cookies: str
	user_agent: str

class ProxyData(TypedDict):
	"""Данные прокси: server, username, password"""
	server: str
	username: str
	password: str

ProxyVersion = Literal["IPv4", "IPv6"]
