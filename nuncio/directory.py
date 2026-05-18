from __future__ import annotations

import json
import os
import threading
import time
from dataclasses import dataclass
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Callable, Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse


@dataclass(frozen=True)
class AuthContext:
    allowed_roles: List[str]
    can_discover: bool


@dataclass
class AgentDirectoryEntry:
    session_id: str
    agent_role: str
    agent_id: str
    capabilities: List[str]
    discoverable: bool
    connected_at: float

    def to_dict(self) -> Dict[str, object]:
        return {
            "session_id": self.session_id,
            "agent_role": self.agent_role,
            "agent_id": self.agent_id,
            "capabilities": list(self.capabilities),
            "discoverable": self.discoverable,
            "connected_at": self.connected_at,
        }


class AgentDirectory:
    def __init__(self) -> None:
        self._entries: Dict[Tuple[str, str], AgentDirectoryEntry] = {}

    def register(self, entry: AgentDirectoryEntry) -> None:
        key = (entry.session_id, entry.agent_role)
        self._entries[key] = entry

    def unregister(self, session_id: str, agent_role: str) -> None:
        self._entries.pop((session_id, agent_role), None)

    def list_entries(
        self,
        *,
        role: Optional[str] = None,
        session_id: Optional[str] = None,
        allowed_roles: Optional[Iterable[str]] = None,
    ) -> List[AgentDirectoryEntry]:
        allowed_set = set(allowed_roles or [])
        allow_all = "*" in allowed_set if allowed_set else False
        results: List[AgentDirectoryEntry] = []
        for entry in self._entries.values():
            if not entry.discoverable:
                continue
            if role and entry.agent_role != role:
                continue
            if session_id and entry.session_id != session_id:
                continue
            if allowed_set and not allow_all and entry.agent_role not in allowed_set:
                continue
            results.append(entry)
        return results


def enabled_from_env() -> bool:
    value = os.getenv("NUNCIO_DIRECTORY_ENABLED", "false").strip().lower()
    return value in ("1", "true", "yes", "on")


def resolve_host_port(default_host: str) -> Tuple[str, int]:
    host = os.getenv("NUNCIO_DIRECTORY_HOST", default_host)
    port = int(os.getenv("NUNCIO_DIRECTORY_PORT", "9091"))
    return host, port



def _extract_token(headers) -> Optional[str]:
    auth = headers.get("Authorization")
    if not auth:
        return None
    parts = auth.split()
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    return parts[1]


class _DirectoryHandler(BaseHTTPRequestHandler):
    def do_GET(self) -> None:
        server = self.server  # type: ignore[assignment]
        directory: AgentDirectory = server.directory  # type: ignore[attr-defined]
        auth_resolver: Callable[[str], Optional[AuthContext]] = server.auth_resolver  # type: ignore[attr-defined]

        if self.path.startswith("/agents") is False:
            self.send_response(404)
            self.end_headers()
            return

        token = _extract_token(self.headers)
        if not token:
            self.send_response(401)
            self.end_headers()
            return

        auth_ctx = auth_resolver(token)
        if auth_ctx is None or not auth_ctx.can_discover:
            self.send_response(403)
            self.end_headers()
            return

        parsed = urlparse(self.path)
        params = parse_qs(parsed.query)
        role = params.get("role", [None])[0]
        session_id = params.get("session_id", [None])[0]

        entries = directory.list_entries(
            role=role,
            session_id=session_id,
            allowed_roles=auth_ctx.allowed_roles,
        )
        payload = json.dumps([e.to_dict() for e in entries]).encode("utf-8")
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, fmt: str, *args) -> None:
        return


class DirectoryHTTPServer:
    def __init__(
        self,
        host: str,
        port: int,
        directory: AgentDirectory,
        auth_resolver: Callable[[str], Optional[AuthContext]],
    ) -> None:
        self._server = ThreadingHTTPServer((host, port), _DirectoryHandler)
        self._server.directory = directory  # type: ignore[attr-defined]
        self._server.auth_resolver = auth_resolver  # type: ignore[attr-defined]
        self._thread: Optional[threading.Thread] = None

    def start(self) -> None:
        if self._thread is not None:
            return
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)
        self._thread.start()

    def stop(self) -> None:
        if self._thread is None:
            return
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=2)
        self._thread = None

    @property
    def address(self) -> Tuple[str, int]:
        host, port = self._server.server_address
        return str(host), int(port)


def make_entry(
    *,
    session_id: str,
    agent_role: str,
    agent_id: str,
    capabilities: Iterable[str],
) -> AgentDirectoryEntry:
    caps = list(capabilities)
    return AgentDirectoryEntry(
        session_id=session_id,
        agent_role=agent_role,
        agent_id=agent_id,
        capabilities=caps,
        discoverable="discoverable" in caps,
        connected_at=time.time(),
    )
