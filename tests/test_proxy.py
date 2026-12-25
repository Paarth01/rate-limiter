import httpx
from fastapi.testclient import TestClient

import app.main as main
from app.rate_limiter import RateLimitResult


def test_proxy_forwards_upstream_status_body_and_headers(monkeypatch):
    async def allow(_client_id):
        return RateLimitResult(allowed=True, tokens_remaining=5)

    def backend(_request):
        return httpx.Response(
            201,
            json={"ok": True},
            headers=[("cache-control", "no-store"), ("set-cookie", "a=1"), ("set-cookie", "b=2")],
        )

    monkeypatch.setattr(main.limiter, "check", allow)
    with TestClient(main.app) as client:
        monkeypatch.setattr(main, "http_client", httpx.AsyncClient(transport=httpx.MockTransport(backend)))
        response = client.get("/api/hello")

    assert response.status_code == 201
    assert response.json() == {"ok": True}
    assert response.headers["cache-control"] == "no-store"
    assert response.headers.get_list("set-cookie") == ["a=1", "b=2"]
    assert response.headers["content-type"] == "application/json"
    assert response.headers["x-served-by"] == main.INSTANCE_ID
