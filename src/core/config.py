from pathlib import Path

from pydantic_settings import BaseSettings, SettingsConfigDict

BASE_DIR = Path(__file__).resolve().parent.parent.parent
ENV_FILE = BASE_DIR / ".env"

class Settings(BaseSettings):
	# Общие настройки
	LOG_LEVEL: str

	# Настройки Redis 
	REDIS_HOST: str
	REDIS_PORT: str
	REDIS_PASS: str
	REDIS_DB: int

	# Настройки ClickHouse
	CH_HOST: str
	CH_PORT: str
	CH_USER: str
	CH_PASS: str
	CH_DATABASE: str

	CH_BATCH_SIZE_: int

	# Ролько воркера (по умолчанию)
	WORKER_ROLE: str
	MAX_CONCURRENT_TASKS: int

	# Настройка парсинга
	REQUEST_TIMEOUT: int
	MAX_RETRIES: int
	RETRY_DELAY: float

	# Прокси и куки
	COOKIE_LIFETIME_HOURS: int
	USER_AGENT_VERSION: str
	PROXY_COOLDOWN_SECONDS: int

	# Телеграм бот
	TELEGRAM_TOKEN: str

	model_config = SettingsConfigDict(
		env_file=ENV_FILE,
		env_file_encoding="utf-8",
		extra="ignore"
	)

settings = Settings()