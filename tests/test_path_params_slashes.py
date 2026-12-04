"""Regression tests ensuring :path parameters accept '/' without route shadowing."""

import urllib.parse
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from httpx import ASGITransport, AsyncClient

from new_agri_bot_backend.main import app
from new_agri_bot_backend.tables import (
    AvailableStock,
    ClientAddress,
    DetailsForOrders,
    FreeStock,
    MovedData,
    OrderChatMessage,
    Remains,
    Submissions,
    ValidWarehouseAdmin,
)
from new_agri_bot_backend.telegram_auth import get_current_telegram_user


class _FakeQuery:
    """Awaitable Piccolo query stub supporting .where/.order_by/.limit/.first/.run."""

    def __init__(self, return_data):
        self._data = return_data

    def where(self, *args, **kwargs):
        return self

    def order_by(self, *args, **kwargs):
        return self

    def limit(self, *args, **kwargs):
        return self

    def first(self):
        return _FakeQuery(self._data[0] if isinstance(self._data, list) and self._data else None)

    async def run(self):
        return self._data

    def __await__(self):
        return self.run().__await__()


def _make_query_mock(return_data):
    return _FakeQuery(return_data)


@pytest.fixture
def auth_override():
    user = {
        "telegram_id": 548019148,
        "username": "manager_test",
        "full_name_for_orders": "Іван Петренко",
        "is_allowed": True,
        "is_admin": False,
        "role": "manager",
    }
    app.dependency_overrides[get_current_telegram_user] = lambda: user
    try:
        yield user
    finally:
        app.dependency_overrides.pop(get_current_telegram_user, None)


@pytest.mark.asyncio
async def test_get_address_by_client_with_slash_and_without(auth_override):
    """GET /get_address_by_client/{client:path} handles '/' and plain names."""
    slash_client = "Мрія СФГ Бондарівка Харків/Лозова"
    encoded_slash = urllib.parse.quote(slash_client, safe="")

    with patch.object(
        ClientAddress,
        "select",
        return_value=_make_query_mock([{"client": slash_client, "city": "Бондарівка"}]),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            r1 = await ac.get(f"/get_address_by_client/{encoded_slash}")
            assert r1.status_code == 200
            assert r1.json()[0]["city"] == "Бондарівка"

            r2 = await ac.get("/get_address_by_client/AgroClient")
            assert r2.status_code == 200


@pytest.mark.asyncio
async def test_data_retrieval_slash_path_params_and_no_shadowing(auth_override):
    """Checks :path routes in data_retrieval and ensures static/batch siblings still match."""
    with (
        patch.object(Submissions, "select", return_value=_make_query_mock([{"contract_supplement": "123/2026"}])),
        patch.object(MovedData, "select", return_value=_make_query_mock([{"contract": "123/2026"}])),
        patch.object(DetailsForOrders, "select", return_value=_make_query_mock([])),
        patch.object(Remains, "select", return_value=_make_query_mock([{"warehouse": "Київ", "buh": 5.0}])),
        patch.object(Remains, "raw", new=AsyncMock(return_value=[{"warehouse": "Коротич"}])),
        patch.object(
            AvailableStock,
            "select",
            return_value=_make_query_mock([{"product": "PROD/1", "division": "Київ", "available": 10.0}]),
        ),
        patch.object(FreeStock, "select", return_value=_make_query_mock([])),
        patch.object(ValidWarehouseAdmin, "select", return_value=_make_query_mock([{"name": "Коротич"}])),
    ):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            r_contract = await ac.get("/data/contract_detail/123%2F2026")
            assert r_contract.status_code == 200

            r_moved = await ac.get("/data/moved_products_for_order/123%2F2026")
            assert r_moved.status_code == 200

            r_details = await ac.get("/data/details_for_orders/123%2F2026")
            assert r_details.status_code == 200

            r_remains = await ac.get("/data/remains/PROD%2F1")
            assert r_remains.status_code == 200

            r_av = await ac.get("/data/av_stock/PROD%2F1")
            assert r_av.status_code == 200

            # Static route /remains/warehouses must NOT be shadowed by /remains/{product_id:path}
            r_wh = await ac.get("/data/remains/warehouses")
            assert r_wh.status_code == 200
            assert r_wh.json() == ["Коротич"]

            # POST batch route must NOT be affected by GET /details_for_orders/{order:path}
            r_batch = await ac.post("/data/details_for_orders/batch", json=["123/2026"])
            assert r_batch.status_code == 200


@pytest.mark.asyncio
async def test_order_chat_slash_in_order_ref(auth_override):
    """Checks /{order_ref:path}/chat/messages accepts '/' in order_ref."""
    with patch.object(OrderChatMessage, "select", return_value=_make_query_mock([])):
        async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
            resp = await ac.get("/orders/ORD%2F123/chat/messages")
            assert resp.status_code == 200
            assert resp.json() == []


@pytest.mark.asyncio
async def test_openapi_schema_builds_cleanly():
    """Ensures FastAPI OpenAPI schema generation succeeds after :path updates."""
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as ac:
        resp = await ac.get("/openapi.json")
        assert resp.status_code == 200
        schema = resp.json()
        assert "/get_address_by_client/{client}" in schema["paths"]
