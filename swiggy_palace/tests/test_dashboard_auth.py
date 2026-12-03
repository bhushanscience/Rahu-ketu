import sys
from pathlib import Path

import pytest
from aiohttp import web
from aiohttp.test_utils import make_mocked_request

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
from swiggy_palace import doremon_bot


@pytest.mark.asyncio
async def test_dashboard_api_rejects_missing_admin_token(monkeypatch):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", "test-dashboard-secret")
    request = make_mocked_request("GET", "/api/orders")
    response = await doremon_bot.dashboard_auth(request, lambda _request: None)
    assert isinstance(response, web.Response)
    assert response.status == 401


@pytest.mark.asyncio
async def test_dashboard_api_accepts_valid_bearer_token(monkeypatch):
    monkeypatch.setenv("DASHBOARD_ADMIN_TOKEN", "test-dashboard-secret")
    request = make_mocked_request(
        "GET", "/api/orders", headers={"Authorization": "Bearer test-dashboard-secret"}
    )

    async def handler(_request):
        return web.json_response({"ok": True})

    response = await doremon_bot.dashboard_auth(request, handler)
    assert response.status == 200
    assert response.body == b'{"ok": true}'


@pytest.mark.asyncio
async def test_dashboard_home_remains_public_but_contains_no_data(monkeypatch):
    monkeypatch.delenv("DASHBOARD_ADMIN_TOKEN", raising=False)
    request = make_mocked_request("GET", "/")
    response = await doremon_bot.dashboard_auth(request, doremon_bot.dashboard_home)
    assert response.status == 200
    assert b"Admin access token" in response.body
