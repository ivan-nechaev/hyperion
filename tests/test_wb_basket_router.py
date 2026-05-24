import pytest
from unittest.mock import AsyncMock, MagicMock
from core.wb_basket_router import WBBasketRouter


@pytest.mark.asyncio
async def test_update_routes_saves_to_redis(mocker):
    """1. Проверка: парсер забирает JS и записывает маршруты в Redis"""
    mock_redis = MagicMock()
    mock_pipe = MagicMock()
    mock_pipe.execute = AsyncMock()
    mock_redis.pipeline.return_value = mock_pipe
    
    mock_pm = MagicMock()
    mock_pm.get_proxy_url.return_value = None

    # Правильный мок для асинхронного httpx контекстного менеджера
    mock_res = MagicMock()
    mock_res.text = 'volHostV2(e, t = !1){switch(!0){case s<=143:r="01";}}'
    
    mock_client = MagicMock()
    mock_client.get = AsyncMock(return_value=mock_res)
    
    # Мокаем сам контекстный менеджер, чтобы __aenter__ возвращал наш mock_client
    mock_client_context = MagicMock()
    mock_client_context.__aenter__ = AsyncMock(return_value=mock_client)
    mock_client_context.__aexit__ = AsyncMock(return_value=None)
    
    mocker.patch("httpx.AsyncClient", return_value=mock_client_context)

    router = WBBasketRouter(redis=mock_redis, proxy_manager=mock_pm)
    await router.update_routes()

    # Проверяем, что в Redis улетел правильный диапазон
    mock_pipe.zadd.assert_called_once_with(router.wb_basket_key, {"143:01": 143})
    mock_pipe.execute.assert_called_once()


@pytest.mark.asyncio
async def test_get_card_url_calculates_correctly():
    """2. Проверка: маршруты успешно получаются и ссылка собирается корректно"""
    mock_redis = MagicMock()
    # Имитируем, что Redis вернул нужный бакет
    mock_redis.zrange = AsyncMock(return_value=["143:01"])
    
    router = WBBasketRouter(redis=mock_redis, proxy_manager=MagicMock())
    
    sku = 146972859
    expected_url = "https://basket-01.wbbasket.ru/vol1469/part146972/146972859/info/ru/card.json"
    
    url = await router.get_card_url(sku)
    assert url == expected_url