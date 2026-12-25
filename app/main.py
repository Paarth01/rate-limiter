import math
import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI, Request, Response
from fastapi.responses import JSONResponse

from app.config import settings
from app.rate_limiter import limiter

INSTANCE_ID = os.getenv("INSTANCE_ID", "gateway")

# Upstream response headers the proxy must not copy: hop-by-hop headers apply to one
# connection only (RFC 9110 7.6.1), and content-length/content-encoding no longer match
# once httpx has decoded the body (Starlette sets the correct length itself).
_NOT_FORWARDED = frozenset({
    "connection", "keep-alive", "proxy-authenticate", "proxy-authorization", "te",
    "trailer", "transfer-encoding", "upgrade", "content-length", "content-encoding",
})

http_client: httpx.AsyncClient | None = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    # A pooled, reused client. Creating a new httpx.AsyncClient per request
    # tears down and re-establishes the TCP connection to the backend every
    # single time — under load this dominates latency far more than the rate
    # limiter's own Redis round trip does.
    global http_client
    http_client = httpx.AsyncClient(timeout=5.0)
    yield
    await http_client.aclose()


app = FastAPI(title="Rate Limiting Gateway", lifespan=lifespan)


def client_identity(request: Request) -> str:
    # An allowlisted API key gets its own bucket; anything else is limited by client IP.
    # Behind Nginx, request.client.host is the real client because uvicorn applies
    # X-Forwarded-For from trusted proxies (FORWARDED_ALLOW_IPS) and Nginx overwrites that
    # header with $remote_addr, so a client cannot inject an address of its choosing.
    api_key = request.headers.get("x-api-key")
    if api_key and api_key in settings.API_KEYS:
        return f"key:{api_key}"
    return f"ip:{request.client.host}"


@app.middleware("http")
async def rate_limit_middleware(request: Request, call_next):
    if request.url.path == "/health":
        return await call_next(request)

    client_id = client_identity(request)
    result = await limiter.check(client_id)

    if not result.allowed:
        retry_after = math.ceil(1 / settings.REFILL_RATE_PER_SEC)
        headers = {
            "Retry-After": str(retry_after),
            "X-RateLimit-Limit": str(settings.BUCKET_CAPACITY),
            "X-RateLimit-Remaining": "0",
            "X-Served-By": INSTANCE_ID,
        }
        if result.limited_by_fail_open:
            headers["X-RateLimit-Degraded"] = "redis-unavailable-fail-closed"
        if result.circuit_open:
            headers["X-Circuit-Breaker"] = "open"
        return JSONResponse(
            status_code=429,
            content={"error": "rate_limit_exceeded", "retry_after_seconds": retry_after},
            headers=headers,
        )

    response: Response = await call_next(request)
    response.headers["X-RateLimit-Limit"] = str(settings.BUCKET_CAPACITY)
    response.headers["X-RateLimit-Remaining"] = str(int(result.tokens_remaining))
    response.headers["X-Served-By"] = INSTANCE_ID
    if result.limited_by_fail_open:
        response.headers["X-RateLimit-Degraded"] = "redis-unavailable-fail-open"
    if result.circuit_open:
        response.headers["X-Circuit-Breaker"] = "open"
    return response


@app.get("/health")
async def health():
    return {"status": "ok", "instance": INSTANCE_ID}


@app.api_route("/api/{path:path}", methods=["GET", "POST", "PUT", "DELETE", "PATCH"])
async def proxy(path: str, request: Request):
    """Forward whatever survived the rate limiter to the real backend."""
    url = f"{settings.BACKEND_URL}/{path}"
    body = await request.body()
    try:
        upstream = await http_client.request(
            request.method,
            url,
            content=body,
            headers={k: v for k, v in request.headers.items() if k.lower() != "host"},
            params=request.query_params,
        )
    except httpx.RequestError:
        return JSONResponse(status_code=502, content={"error": "backend_unreachable"})

    response = Response(content=upstream.content, status_code=upstream.status_code)
    # Headers named in Connection are hop-by-hop as well (RFC 9110 7.6.1).
    skip = _NOT_FORWARDED | {
        token.strip().lower()
        for value in upstream.headers.get_list("connection")
        for token in value.split(",")
    }
    # Copy the raw byte pairs: re-encoding httpx's decoded strings can fail (a UTF-8
    # filename is not Latin-1) or change the bytes. Repeated headers stay separate.
    response.raw_headers.extend(
        (name, value) for name, value in upstream.headers.raw if name.decode("latin-1").lower() not in skip
    )
    response.headers["X-Served-By"] = INSTANCE_ID
    return response
