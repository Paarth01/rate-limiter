from pathlib import Path

import yaml
from starlette.requests import Request

from app.config import settings
from app.main import client_identity

ROOT = Path(__file__).resolve().parent.parent


def _request(api_key: str | None = None, client_ip: str = "203.0.113.7") -> Request:
    headers = [(b"x-api-key", api_key.encode())] if api_key else []
    return Request({"type": "http", "headers": headers, "client": (client_ip, 50000)})


def test_allowlisted_key_gets_its_own_bucket(monkeypatch):
    monkeypatch.setattr(settings, "API_KEYS", frozenset({"demo"}))
    assert client_identity(_request("demo")) == "key:demo"


def test_unknown_or_missing_key_falls_back_to_client_ip(monkeypatch):
    # Rotating made-up keys must not mint fresh buckets.
    monkeypatch.setattr(settings, "API_KEYS", frozenset({"demo"}))
    assert client_identity(_request("made-up-1")) == "ip:203.0.113.7"
    assert client_identity(_request("made-up-2")) == "ip:203.0.113.7"
    assert client_identity(_request(None)) == "ip:203.0.113.7"


def test_proxy_setup_identifies_real_clients_and_cannot_be_spoofed():
    # Gateways trust X-Forwarded-For (FORWARDED_ALLOW_IPS) only because Nginx overwrites it
    # with the peer address. If either half changes, IP-based limiting breaks or is spoofable.
    nginx = (ROOT / "nginx" / "nginx.conf").read_text()
    assert "proxy_set_header X-Forwarded-For $remote_addr;" in nginx
    assert "$proxy_add_x_forwarded_for" not in nginx

    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
    gateways = {n: s for n, s in services.items() if n.startswith("gateway-")}
    assert len(gateways) == 3
    for name, svc in gateways.items():
        assert "FORWARDED_ALLOW_IPS=*" in svc["environment"], name
        assert "ports" not in svc, f"{name} must only be reachable through Nginx"
