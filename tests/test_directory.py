import asyncio
import http.client
import socket
import unittest

from nuncio.directory import AuthContext
from nuncio.server import NuncioServer
from nuncio.sdk import NuncioClient


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class TestDirectoryIntegration(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        self.ws_port = _free_port()
        self.directory_port = _free_port()

        def on_auth_context(token: str):
            if token == "allow":
                return AuthContext(allowed_roles=["RISK_AGENT"], can_discover=True)
            return None

        self.server = NuncioServer(
            host="127.0.0.1",
            port=self.ws_port,
            directory_enabled=True,
            directory_host="127.0.0.1",
            directory_port=self.directory_port,
            on_auth_context=on_auth_context,
        )
        await self.server.start()

    async def asyncTearDown(self) -> None:
        await self.server.stop()

    async def test_discoverable_only(self) -> None:
        discoverable = NuncioClient(
            uri=f"ws://127.0.0.1:{self.ws_port}",
            role="RISK_AGENT",
            agent_id="risk-1",
            token="dev-token",
            capabilities=["discoverable"],
        )
        hidden = NuncioClient(
            uri=f"ws://127.0.0.1:{self.ws_port}",
            role="TRADING_AGENT",
            agent_id="trading-1",
            token="dev-token",
            capabilities=[],
        )
        await discoverable.connect()
        await hidden.connect()

        await asyncio.sleep(0.05)

        conn = http.client.HTTPConnection("127.0.0.1", self.directory_port, timeout=2)
        conn.request("GET", "/agents", headers={"Authorization": "Bearer allow"})
        resp = conn.getresponse()
        body = resp.read().decode("utf-8")
        conn.close()

        self.assertEqual(resp.status, 200)
        self.assertIn("RISK_AGENT", body)
        self.assertNotIn("TRADING_AGENT", body)

        await discoverable.close()
        await hidden.close()

    async def test_unauthorized(self) -> None:
        conn = http.client.HTTPConnection("127.0.0.1", self.directory_port, timeout=2)
        conn.request("GET", "/agents")
        resp = conn.getresponse()
        conn.close()
        self.assertEqual(resp.status, 401)


