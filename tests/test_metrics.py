import asyncio
import http.client
import socket
import unittest

from nuncio.metrics import Counter, Histogram, MetricsRegistry, default_buckets
from nuncio.server import NuncioServer
from nuncio.sdk import NuncioClient


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class TestMetricsUnit(unittest.TestCase):
    def test_counter_label_enforcement(self) -> None:
        counter = Counter("nuncio_test_counter", "test", labelnames=["message_type"])
        counter.inc(message_type="REQUEST")
        with self.assertRaises(ValueError):
            counter.inc(role="TRADING_AGENT")

    def test_histogram_observe(self) -> None:
        buckets = default_buckets()["handshake"]
        hist = Histogram("nuncio_test_histogram", "test", buckets=buckets)
        hist.observe(10)
        output = hist.render()
        self.assertIn("nuncio_test_histogram_bucket", output)
        self.assertIn("nuncio_test_histogram_sum", output)
        self.assertIn("nuncio_test_histogram_count", output)


class TestMetricsIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.ws_port = _free_port()
        self.metrics_port = _free_port()
        self.server = NuncioServer(
            host="127.0.0.1",
            port=self.ws_port,
            metrics_enabled=True,
            metrics_host="127.0.0.1",
            metrics_port=self.metrics_port,
        )
        await self.server.start()

    async def asyncTearDown(self) -> None:
        await self.server.stop()

    async def test_metrics_endpoint_after_handshake(self) -> None:
        client = NuncioClient(
            uri=f"ws://127.0.0.1:{self.ws_port}",
            role="TRADING_AGENT",
            agent_id="trading-1",
            token="dev-token",
            capabilities=["handshake"],
        )
        await client.connect()
        await client.close()

        # Wait briefly for metrics to flush
        await asyncio.sleep(0.05)

        conn = http.client.HTTPConnection("127.0.0.1", self.metrics_port, timeout=2)
        conn.request("GET", "/metrics")
        resp = conn.getresponse()
        body = resp.read().decode("utf-8")
        conn.close()

        self.assertEqual(resp.status, 200)
        self.assertIn("nuncio_handshake_success_total", body)
        self.assertIn("nuncio_connections_active", body)


