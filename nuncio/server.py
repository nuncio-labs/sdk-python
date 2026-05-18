import asyncio
import os
import time
import uuid
from dataclasses import dataclass
from typing import Callable, Dict, Iterable, Optional

import websockets
from websockets.legacy.server import WebSocketServerProtocol

from .nuncio_pb2 import Envelope, MessageType, ErrorCode, Hello, Welcome
from .directory import (
    AgentDirectory,
    AuthContext,
    DirectoryHTTPServer,
    enabled_from_env as directory_enabled_from_env,
    make_entry,
    resolve_host_port as directory_host_port,
)
from .metrics import Metrics, MetricsHTTPServer, MetricsRegistry, default_buckets, enabled_from_env


def now_ms() -> int:
    return int(time.time() * 1000)


class HandshakeState:
    NEW = "NEW"
    HELLO = "HELLO_RECEIVED"
    AUTH = "AUTH_RECEIVED"
    READY = "READY"


@dataclass
class SessionContext:
    websocket: WebSocketServerProtocol
    state: str = HandshakeState.NEW
    session_id: str = ""
    role: str = ""
    seq: int = 1
    handshake_started_ms: Optional[int] = None
    agent_id: str = ""
    capabilities: Iterable[str] = ()


class SessionRegistry:
    def __init__(self) -> None:
        # sessions[session_id] -> { "roles": { role: ws }, "ids": { agent_id: ws } }
        self.sessions: Dict[str, Dict[str, Dict[str, WebSocketServerProtocol]]] = {}

    def register(self, session_id: str, role: str, agent_id: str, ws: WebSocketServerProtocol) -> None:
        # Prevent "Zombie Sessions": Remove this role/ID from any other sessions first
        for sid, session in list(self.sessions.items()):
            if sid != session_id:
                if role in session["roles"]:
                    del session["roles"][role]
                if agent_id and agent_id in session["ids"]:
                    del session["ids"][agent_id]

        session = self.sessions.setdefault(session_id, {"roles": {}, "ids": {}})
        session["roles"][role] = ws
        if agent_id:
            session["ids"][agent_id] = ws
        self.mark_recent(role)

    def unregister(self, session_id: str, role: str, agent_id: str) -> None:
        if not session_id or session_id not in self.sessions:
            return
        session = self.sessions[session_id]
        session["roles"].pop(role, None)
        if agent_id:
            session["ids"].pop(agent_id, None)
        if not session["roles"] and not session["ids"]:
            self.sessions.pop(session_id, None)

    def peer(self, session_id: str, role: str) -> Optional[WebSocketServerProtocol]:
        session = self.sessions.get(session_id, {})
        role_map = session.get("roles", {})
        for r, ws in role_map.items():
            if r != role:
                return ws
        return None

    def find_peer(self, target_role: str, target_agent_id: str, message_type: int = 0) -> Optional[WebSocketServerProtocol]:
        # Global search: prioritize agent_id if provided.
        for sid, session in self.sessions.items():
            # 1. Exact ID match
            if target_agent_id:
                ws = session["ids"].get(target_agent_id)
                if ws: return ws
                # Fallback: Maybe they passed a role in the ID field?
                ws = session["roles"].get(target_agent_id)
                if ws: return ws

            # 2. Exact Role match
            if target_role:
                ws = session["roles"].get(target_role)
                if ws: return ws
                # Fallback: Deep lookup - Maybe they passed an ID in the Role field (Common for platform delegation)
                ws = session["ids"].get(target_role)
                if ws:
                    return ws
        return None

    def mark_recent(self, role: str) -> None:
        """Track that a role was recently active to help distinguish transient vs permanent offline."""
        if not hasattr(self, "_recent_roles"):
            self._recent_roles = set()
        self._recent_roles.add(role)
        # Keep it small
        if len(self._recent_roles) > 200:
            try:
                self._recent_roles.pop()
            except KeyError: pass

    def was_recent(self, role: str) -> bool:
        return hasattr(self, "_recent_roles") and role in self._recent_roles


@dataclass
class ErrorContext:
    session_id: str
    role: str
    state: str
    message_type: int


class NuncioServer:
    def __init__(
        self,
        host: str = "0.0.0.0",
        port: int = 8080,
        server_capabilities: Optional[Iterable[str]] = None,
        server_version: str = "1.0",
        on_auth: Optional[Callable[[str], bool]] = None,
        on_auth_context: Optional[Callable[[str], Optional[AuthContext]]] = None,
        on_peer_lookup: Optional[Callable[[str, str, Envelope], Optional[WebSocketServerProtocol]]] = None,
        on_error: Optional[Callable[[ErrorCode, str, str, ErrorContext], None]] = None,
        metrics_enabled: Optional[bool] = None,
        metrics_host: Optional[str] = None,
        metrics_port: Optional[int] = None,
        directory_enabled: Optional[bool] = None,
        directory_host: Optional[str] = None,
        directory_port: Optional[int] = None,
    ) -> None:
        self.host = host
        self.port = port
        self.server_version = server_version
        self.server_capabilities = list(server_capabilities or ["handshake", "negotiation", "streaming"])
        self.on_auth = on_auth or (lambda _token: True)
        self.on_auth_context = on_auth_context
        self.on_peer_lookup = on_peer_lookup
        self.on_error = on_error
        self._registry = SessionRegistry()
        self._active_session_id: Optional[str] = None
        self._server = None
        self._metrics_enabled = enabled_from_env() if metrics_enabled is None else metrics_enabled
        self._metrics_host = metrics_host or os.getenv("NUNCIO_METRICS_HOST", host)
        self._metrics_port = metrics_port or int(os.getenv("NUNCIO_METRICS_PORT", "9090"))
        self._metrics_registry = MetricsRegistry() if self._metrics_enabled else None
        self._metrics = Metrics(self._metrics_registry, default_buckets()) if self._metrics_enabled else None
        self._metrics_server: Optional[MetricsHTTPServer] = None
        self._directory_enabled = directory_enabled_from_env() if directory_enabled is None else directory_enabled
        self._directory = AgentDirectory() if self._directory_enabled else None
        default_host, default_port = directory_host_port(host)
        self._directory_host = directory_host or default_host
        self._directory_port = directory_port or default_port
        self._directory_server: Optional[DirectoryHTTPServer] = None

    async def start(self):
        if self._metrics_enabled and self._metrics_registry is not None:
            self._metrics_server = MetricsHTTPServer(self._metrics_host, self._metrics_port, self._metrics_registry)
            self._metrics_server.start()
        if self._directory_enabled and self._directory is not None:
            self._directory_server = DirectoryHTTPServer(
                self._directory_host,
                self._directory_port,
                self._directory,
                self._resolve_auth_context,
            )
            self._directory_server.start()
        # Enforce max_size=1MB to prevent volumetric OOM DoS attacks
        self._server = await websockets.serve(
            self._handler, 
            self.host, 
            self.port,
            max_size=1048576, 
        )
        return self._server

    async def serve_forever(self) -> None:
        await self.start()
        await asyncio.Future()

    def run(self) -> None:
        asyncio.run(self.serve_forever())

    async def stop(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
        if self._metrics_server is not None:
            self._metrics_server.stop()
        if self._directory_server is not None:
            self._directory_server.stop()

    def _resolve_auth_context(self, token: str) -> Optional[AuthContext]:
        if self.on_auth_context is not None:
            return self.on_auth_context(token)
        if self.on_auth(token):
            return AuthContext(allowed_roles=["*"], can_discover=False)
        return None

    def _select_session_id(self, previous_session_id: str = "") -> str:
        if previous_session_id:
            if self._metrics:
                self._metrics.sessions_created_total.inc()
            return previous_session_id
            
        if self._active_session_id and self._active_session_id in self._registry.sessions:
            role_map = self._registry.sessions[self._active_session_id]
            if len(role_map) < 2:
                return self._active_session_id

        self._active_session_id = str(uuid.uuid4())
        if self._metrics:
            self._metrics.sessions_created_total.inc()
        return self._active_session_id

    def _negotiate_version(self, requested: str) -> str:
        if not requested:
            return self.server_version
        if requested.startswith("1."):
            return requested
        return self.server_version

    def _base_envelope(self, context: SessionContext) -> Envelope:
        env = Envelope()
        env.session_id = context.session_id
        env.seq = context.seq
        env.timestamp_ms = now_ms()
        context.seq += 1
        return env

    async def _send_error(self, context: SessionContext, code: ErrorCode, message: str, detail: str) -> None:
        if self.on_error:
            error_context = ErrorContext(
                session_id=context.session_id,
                role=context.role,
                state=context.state,
                message_type=MessageType.ERROR,
            )
            self.on_error(code, message, detail, error_context)
        if self._metrics:
            self._metrics.errors_total.inc(error_code=ErrorCode.Name(code))
            self._metrics.messages_sent_total.inc(message_type=MessageType.Name(MessageType.ERROR))
        env = self._base_envelope(context)
        env.type = MessageType.ERROR
        env.error.code = code
        env.error.message = message
        env.error.detail = detail
        await context.websocket.send(env.SerializeToString())

    def _session_id_match(self, context: SessionContext, env: Envelope) -> bool:
        return not env.session_id or env.session_id == context.session_id

    async def _handle_message(self, context: SessionContext, env: Envelope) -> None:
        route_start = now_ms()
        if env.type == MessageType.HELLO:
            if context.state != HandshakeState.NEW:
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_STATE))
                await self._send_error(context, ErrorCode.INVALID_STATE, "HELLO not expected", context.state)
                return
            if not env.HasField("hello"):
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_ENVELOPE))
                await self._send_error(context, ErrorCode.INVALID_ENVELOPE, "HELLO payload required", "missing hello")
                return
            hello: Hello = env.hello
            if not hello.agent_role:
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.SEMANTIC_ERROR))
                await self._send_error(context, ErrorCode.SEMANTIC_ERROR, "agent_role required", "missing agent_role")
                return

            context.session_id = self._select_session_id(getattr(hello, "previous_session_id", ""))
            context.role = hello.agent_role
            context.agent_id = hello.agent_id
            context.capabilities = list(hello.capabilities)
            context.state = HandshakeState.HELLO
            context.handshake_started_ms = now_ms()
            self._registry.register(context.session_id, context.role, context.agent_id, context.websocket)
            if self._metrics:
                self._metrics.sessions_active.set(len(self._registry.sessions))
            if self._directory:
                entry = make_entry(
                    session_id=context.session_id,
                    agent_role=context.role,
                    agent_id=context.agent_id,
                    capabilities=context.capabilities,
                )
                self._directory.register(entry)

            welcome = Welcome()
            welcome.session_id = context.session_id
            welcome.negotiated_version = self._negotiate_version(hello.version)
            welcome.server_capabilities.extend(self.server_capabilities)

            response = self._base_envelope(context)
            response.type = MessageType.WELCOME
            response.welcome.CopyFrom(welcome)
            await context.websocket.send(response.SerializeToString())
            if self._metrics:
                self._metrics.messages_sent_total.inc(message_type=MessageType.Name(MessageType.WELCOME))
            return

        if env.type == MessageType.AUTH:
            if context.state != HandshakeState.HELLO:
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_STATE))
                await self._send_error(context, ErrorCode.INVALID_STATE, "AUTH not expected", context.state)
                return
            if not env.HasField("auth"):
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_ENVELOPE))
                await self._send_error(context, ErrorCode.INVALID_ENVELOPE, "AUTH payload required", "missing auth")
                return
            if not self._session_id_match(context, env):
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.SEMANTIC_ERROR))
                await self._send_error(context, ErrorCode.SEMANTIC_ERROR, "session_id mismatch", env.session_id)
                return
            token = env.auth.token
            if not self.on_auth(token):
                if self._metrics:
                    self._metrics.auth_failure_total.inc(auth_reason="rejected")
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.UNAUTHORIZED))
                await self._send_error(context, ErrorCode.UNAUTHORIZED, "Unauthorized", "auth rejected")
                return
            if self._metrics:
                self._metrics.auth_success_total.inc()
            context.state = HandshakeState.AUTH
            return

        if env.type == MessageType.READY:
            if context.state != HandshakeState.AUTH:
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_STATE))
                await self._send_error(context, ErrorCode.INVALID_STATE, "READY not expected", context.state)
                return
            if not env.HasField("ready"):
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_ENVELOPE))
                await self._send_error(context, ErrorCode.INVALID_ENVELOPE, "READY payload required", "missing ready")
                return
            if not self._session_id_match(context, env):
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.SEMANTIC_ERROR))
                await self._send_error(context, ErrorCode.SEMANTIC_ERROR, "session_id mismatch", env.session_id)
                return
            context.state = HandshakeState.READY
            if self._metrics:
                self._metrics.handshake_success_total.inc()
                if context.handshake_started_ms is not None:
                    self._metrics.handshake_latency_ms.observe(now_ms() - context.handshake_started_ms)
            return

        if env.type == MessageType.DISCOVER:
            if self._directory:
                from .nuncio_pb2 import DiscoverResponse
                discover_resp = DiscoverResponse()
                agents = self._directory.list()
                for a in agents:
                    # In a real impl, filter by env.discover.required_capabilities
                    record = discover_resp.agents.add()
                    record.agent_id = a.agent_id
                    record.agent_role = a.agent_role
                    record.capabilities.extend(a.capabilities)
                    
                response = self._base_envelope(context)
                response.type = MessageType.DISCOVER_RESPONSE
                response.discover_response.CopyFrom(discover_resp)
                await context.websocket.send(response.SerializeToString())
            else:
                await self._send_error(context, ErrorCode.UNAVAILABLE, "Discovery disabled", "Directory not enabled")
            return

        if env.type in (
            MessageType.REQUEST,
            MessageType.RESPONSE,
            MessageType.NEGOTIATE,
            MessageType.STREAM,
            MessageType.ERROR,
        ):
            if context.state != HandshakeState.READY:
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_STATE))
                await self._send_error(context, ErrorCode.INVALID_STATE, "Handshake not complete", context.state)
                return
            if not self._session_id_match(context, env):
                if self._metrics:
                    self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.SEMANTIC_ERROR))
                await self._send_error(context, ErrorCode.SEMANTIC_ERROR, "session_id mismatch", env.session_id)
                return
            peer = None
            if self.on_peer_lookup:
                peer = self.on_peer_lookup(context.session_id, context.role, env)
            if peer is None:
                # Use explicit target addressing if available
                if env.target_role or env.target_agent_id:
                    # IMPLEMENTATION FIX: Peer Discovery Resilience
                    # Background agents in K8s may take a few seconds to reconnect or complete handshake.
                    # Instead of failing immediately, we poll for the peer for up to 5 seconds.
                    for attempt in range(10):
                        peer = self._registry.find_peer(env.target_role, env.target_agent_id, env.type)
                        if peer:
                            break
                        
                        # Only retry if it's a REQUEST (not RESPONSE/ERROR) and if the role was recently seen or expected
                        if env.type != MessageType.REQUEST:
                            break
                            
                        # If we are sure the peer is gone, we could break early, 
                        # but for now, we just wait a bit.
                        await asyncio.sleep(0.5)
                
                # Fallback to session based routing if no global match or no target specified
                if peer is None:
                    peer = self._registry.peer(context.session_id, context.role)
            if not peer:
                if self._metrics:
                    self._metrics.errors_total.inc(error_code=ErrorCode.Name(ErrorCode.PEER_NOT_CONNECTED))
                # Dump registry state so we can diagnose exactly which agents were connected
                registry_snapshot = {
                    sid: {"roles": list(s.get("roles", {}).keys()), "ids": list(s.get("ids", {}).keys())}
                    for sid, s in self._registry.sessions.items()
                }
                import logging as _logging
                _logging.getLogger("nuncio.server").warning(
                    f"PEER_NOT_CONNECTED: target_role={env.target_role!r} "
                    f"target_agent_id={env.target_agent_id!r} "
                    f"from_role={context.role!r} from_session={context.session_id!r} "
                    f"registry={registry_snapshot}"
                )
                await self._send_error(context, ErrorCode.PEER_NOT_CONNECTED, "Peer not connected", "no peer for session")
                return
            await peer.send(env.SerializeToString())
            if self._metrics:
                self._metrics.messages_sent_total.inc(message_type=MessageType.Name(env.type))
                self._metrics.route_latency_ms.observe(now_ms() - route_start, message_type=MessageType.Name(env.type))
            return

        await self._send_error(context, ErrorCode.NOT_IMPLEMENTED, "Unsupported message type", str(env.type))

    async def _handler(self, websocket: WebSocketServerProtocol) -> None:
        context = SessionContext(websocket=websocket)
        if self._metrics:
            self._metrics.connections_total.inc()
            self._metrics.connections_active.inc()
            
        async def _watchdog():
            await asyncio.sleep(5.0)
            if context.state != HandshakeState.READY:
                await websocket.close(1008, "handshake_timeout")
                
        watchdog_timer = asyncio.create_task(_watchdog())
        
        try:
            async for data in websocket:
                if isinstance(data, str):
                    data = data.encode("utf-8")
                env = Envelope()
                try:
                    env.ParseFromString(data)
                except Exception as exc:
                    if self._metrics:
                        self._metrics.handshake_failure_total.inc(error_code=ErrorCode.Name(ErrorCode.INVALID_ENVELOPE))
                    await self._send_error(context, ErrorCode.INVALID_ENVELOPE, "Invalid protobuf envelope", str(exc))
                    continue
                if self._metrics:
                    self._metrics.messages_received_total.inc(message_type=MessageType.Name(env.type))
                await self._handle_message(context, env)
        finally:
            if context.session_id and context.role:
                self._registry.unregister(context.session_id, context.role, context.agent_id)
                if self._metrics:
                    self._metrics.sessions_active.set(len(self._registry.sessions))
                    if context.session_id not in self._registry.sessions:
                        self._metrics.sessions_ended_total.inc()
                if self._directory:
                    self._directory.unregister(context.session_id, context.role)
            if self._metrics:
                self._metrics.connections_active.dec()
            watchdog_timer.cancel()


def serve(
    host: str = "0.0.0.0",
    port: int = 8080,
    *,
    server_capabilities: Optional[Iterable[str]] = None,
    server_version: str = "1.0",
    on_auth: Optional[Callable[[str], bool]] = None,
    on_auth_context: Optional[Callable[[str], Optional[AuthContext]]] = None,
    on_peer_lookup: Optional[Callable[[str, str], Optional[WebSocketServerProtocol]]] = None,
    on_error: Optional[Callable[[ErrorCode, str, str, ErrorContext], None]] = None,
    metrics_enabled: Optional[bool] = None,
    metrics_host: Optional[str] = None,
    metrics_port: Optional[int] = None,
    directory_enabled: Optional[bool] = None,
    directory_host: Optional[str] = None,
    directory_port: Optional[int] = None,
) -> None:
    server = NuncioServer(
        host=host,
        port=port,
        server_capabilities=server_capabilities,
        server_version=server_version,
        on_auth=on_auth,
        on_auth_context=on_auth_context,
        on_peer_lookup=on_peer_lookup,
        on_error=on_error,
        metrics_enabled=metrics_enabled,
        metrics_host=metrics_host,
        metrics_port=metrics_port,
        directory_enabled=directory_enabled,
        directory_host=directory_host,
        directory_port=directory_port,
    )
    server.run()
