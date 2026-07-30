"""
Load test the gateway to produce real throughput/latency numbers.

Run against the docker-compose stack:
    locust -f tests/locustfile.py --host http://localhost:8080

Then open http://localhost:8089, set concurrent users and spawn rate, and
watch requests/sec, p95/p99 latency, and 429 rate in the web UI.
"""

from locust import HttpUser, task, between


class GatewayUser(HttpUser):
    wait_time = between(0.01, 0.05)

    @task
    def hit_backend(self):
        self.client.get("/api/hello", headers={"x-api-key": "load-test-client"})
