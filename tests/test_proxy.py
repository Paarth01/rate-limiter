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


async def test_proxy_keeps_header_bytes_and_drops_connection_named_headers(monkeypatch):
    # Uses httpx's ASGI transport rather than Starlette's TestClient: TestClient decodes
    # response headers to str and cannot represent non-ASCII header bytes on its side.
    utf8_disposition = 'attachment; filename="报告.csv"'.encode()

    async def allow(_client_id):
        return RateLimitResult(allowed=True, tokens_remaining=5)

    def backend(_request):
        return httpx.Response(
            200,
            content=b"a,b\n",
            headers=[
                (b"content-disposition", utf8_disposition),  # not Latin-1: must not 500
                (b"connection", b"X-Hop-Trace"),
                (b"x-hop-trace", b"upstream-only"),  # hop-by-hop because Connection names it
            ],
        )

    monkeypatch.setattr(main.limiter, "check", allow)
    monkeypatch.setattr(main, "http_client", httpx.AsyncClient(transport=httpx.MockTransport(backend)))
    transport = httpx.ASGITransport(app=main.app)
    async with httpx.AsyncClient(transport=transport, base_url="http://gateway") as client:
        response = await client.get("/api/report")

    assert response.status_code == 200
    assert (b"content-disposition", utf8_disposition) in response.headers.raw
    assert "x-hop-trace" not in response.headers
