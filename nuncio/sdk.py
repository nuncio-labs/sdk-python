import asyncio
import time
import uuid
from dataclasses import dataclass
from typing import Dict, Iterable, Optional, Tuple

import websockets

from .nuncio_pb2 import (
    Envelope,
    Hello,
    Welcome,
    Auth,
    Ready,
    Request,
    Response,
    Negotiate,
    Stream,
    Error,
    MessageType,
    ErrorCode,
    Constraints,
    Tools,
    Reasoning,
    Context,
    NegotiationProposal,
    NegotiationDecision,
    Decision,
    ApprovalRequest,
    ApprovalResponse,
)


def now_ms() -> int:
    return int(time.time() * 1000)


class NuncioClient:
    def __init__(
        self,
        uri: str,
        role: str,
        agent_id: str,
        token: str,
        capabilities: Optional[Iterable[str]] = None,
    ) -> None:
        self.uri = uri
        self.role = role
        self.agent_id = agent_id
        self.token = token
        self.capabilities = list(capabilities or [])
        self.session_id = ""
        self.seq = 1
        self.websocket = None

    async def connect(self) -> None:
        self.websocket = await websockets.connect(self.uri)
        await self._send_hello()
        welcome = await self._recv_expect(MessageType.WELCOME)
        self.session_id = welcome.welcome.session_id
        await self._send_auth()
        await self._send_ready()

    async def close(self) -> None:
        if self.websocket:
            await self.websocket.close()

    async def send_envelope(self, envelope: Envelope) -> None:
        if not self.websocket:
            raise RuntimeError("WebSocket not connected")
        await self.websocket.send(envelope.SerializeToString())

    async def recv_envelope(self) -> Envelope:
        if not self.websocket:
            raise RuntimeError("WebSocket not connected")
        data = await self.websocket.recv()
        if isinstance(data, str):
            data = data.encode("utf-8")
        envelope = Envelope()
        envelope.ParseFromString(data)
        return envelope

    async def _recv_expect(self, message_type: int) -> Envelope:
        while True:
            envelope = await self.recv_envelope()
            if envelope.type == message_type:
                return envelope

    def build_envelope(
        self, 
        message_type: int, 
        target_role: str = "", 
        target_agent_id: str = "",
        trace_id: str = "",
        span_id: str = ""
    ) -> Envelope:
        envelope = Envelope()
        envelope.session_id = self.session_id
        envelope.seq = self.seq
        envelope.timestamp_ms = now_ms()
        envelope.type = message_type
        
        envelope.source_agent_id = self.agent_id
        envelope.source_role = self.role
        if target_agent_id:
            envelope.target_agent_id = target_agent_id
        if target_role:
            envelope.target_role = target_role
        if trace_id:
            envelope.trace_id = trace_id
        if span_id:
            envelope.span_id = span_id
            
        self.seq += 1
        return envelope

    async def _send_hello(self) -> None:
        envelope = self.build_envelope(MessageType.HELLO)
        hello = Hello()
        hello.version = "1.0"
        hello.capabilities.extend(self.capabilities)
        hello.agent_role = self.role
        hello.agent_id = self.agent_id
        envelope.hello.CopyFrom(hello)
        await self.send_envelope(envelope)

    async def _send_auth(self) -> None:
        envelope = self.build_envelope(MessageType.AUTH)
        auth = Auth()
        auth.token = self.token
        envelope.auth.CopyFrom(auth)
        await self.send_envelope(envelope)

    async def _send_ready(self) -> None:
        envelope = self.build_envelope(MessageType.READY)
        ready = Ready()
        ready.agent_role = self.role
        ready.ready = True
        envelope.ready.CopyFrom(ready)
        await self.send_envelope(envelope)


@dataclass
class ServerHandshakeResult:
    session_id: str
    client_role: str
    client_agent_id: str
    negotiated_version: str


async def server_handshake(websocket, server_capabilities: Iterable[str], server_version: str) -> ServerHandshakeResult:
    # Expect HELLO
    data = await websocket.recv()
    if isinstance(data, str):
        data = data.encode("utf-8")
    env = Envelope()
    env.ParseFromString(data)
    if env.type != MessageType.HELLO or not env.HasField("hello"):
        await send_error_raw(websocket, ErrorCode.INVALID_ENVELOPE, "HELLO required", "handshake")
        raise RuntimeError("HELLO required")

    hello = env.hello
    if not hello.agent_role:
        await send_error_raw(websocket, ErrorCode.SEMANTIC_ERROR, "agent_role required", "handshake")
        raise RuntimeError("agent_role required")

    session_id = str(uuid.uuid4())
    negotiated = server_version if not hello.version or not hello.version.startswith("1.") else hello.version

    welcome = Envelope()
    welcome.session_id = session_id
    welcome.seq = 1
    welcome.timestamp_ms = now_ms()
    welcome.type = MessageType.WELCOME
    welcome.welcome.session_id = session_id
    welcome.welcome.negotiated_version = negotiated
    welcome.welcome.server_capabilities.extend(list(server_capabilities))
    await websocket.send(welcome.SerializeToString())

    # Expect AUTH
    data = await websocket.recv()
    if isinstance(data, str):
        data = data.encode("utf-8")
    env = Envelope()
    env.ParseFromString(data)
    if env.type != MessageType.AUTH or not env.HasField("auth"):
        await send_error_raw(websocket, ErrorCode.INVALID_ENVELOPE, "AUTH required", "handshake")
        raise RuntimeError("AUTH required")

    # Expect READY
    data = await websocket.recv()
    if isinstance(data, str):
        data = data.encode("utf-8")
    env = Envelope()
    env.ParseFromString(data)
    if env.type != MessageType.READY or not env.HasField("ready"):
        await send_error_raw(websocket, ErrorCode.INVALID_ENVELOPE, "READY required", "handshake")
        raise RuntimeError("READY required")

    return ServerHandshakeResult(
        session_id=session_id,
        client_role=hello.agent_role,
        client_agent_id=hello.agent_id,
        negotiated_version=negotiated,
    )


async def send_error_raw(websocket, code: ErrorCode, message: str, detail: str) -> None:
    env = Envelope()
    env.seq = 0
    env.timestamp_ms = now_ms()
    env.type = MessageType.ERROR
    env.error.code = code
    env.error.message = message
    env.error.detail = detail
    await websocket.send(env.SerializeToString())


class NuncioBuilders:
    @staticmethod
    def request(
        intent: str,
        request_id: Optional[str] = None,
        min_confidence: float = 0.0,
        deadline_ms: int = 0,
        required_tools: Optional[Iterable[str]] = None,
        allowed_tools: Optional[Iterable[str]] = None,
        trace_requested: bool = False,
        memory_refs: Optional[Iterable[str]] = None,
        parameters: str = "",
        content_type: str = "application/json",
    ) -> Request:
        request = Request()
        request.intent = intent
        request.request_id = request_id or str(uuid.uuid4())
        request.constraints.min_confidence = min_confidence
        request.constraints.deadline_ms = deadline_ms
        request.tools.required.extend(list(required_tools or []))
        request.tools.allowed.extend(list(allowed_tools or []))
        request.reasoning.trace_requested = trace_requested
        request.context.memory_refs.extend(list(memory_refs or []))
        request.parameters = parameters
        request.content_type = content_type
        return request

    @staticmethod
    def response(
        intent: str, 
        request_id: str, 
        content: str, 
        confidence: float, 
        trace: str = "",
        content_type: str = "application/json",
        is_final: bool = True
    ) -> Response:
        response = Response()
        response.intent = intent
        response.request_id = request_id
        response.content = content
        response.confidence = confidence
        response.is_final = is_final
        response.trace = trace
        response.content_type = content_type
        return response

    @staticmethod
    def stream(
        stream_id: str, 
        request_id: str, 
        chunk_index: int, 
        content: str,
        content_type: str = "text/plain",
        is_final: bool = False,
    ) -> Stream:
        stream = Stream()
        stream.stream_id = stream_id
        stream.request_id = request_id
        stream.chunk_index = chunk_index
        stream.content = content
        stream.content_type = content_type
        stream.is_final = is_final
        return stream

    @staticmethod
    def negotiate_proposal(intent: str, request_id: str, achievable_confidence: float, updated_deadline_ms: int, note: str = "") -> Negotiate:
        negotiation = Negotiate()
        negotiation.intent = intent
        negotiation.request_id = request_id
        negotiation.proposal.achievable_confidence = achievable_confidence
        negotiation.proposal.updated_deadline_ms = updated_deadline_ms
        negotiation.note = note
        return negotiation

    @staticmethod
    def negotiate_decision(intent: str, request_id: str, decision: int, modified_constraints: Optional[Constraints] = None) -> Negotiate:
        negotiation = Negotiate()
        negotiation.intent = intent
        negotiation.request_id = request_id
        negotiation.decision.decision = decision
        if modified_constraints:
            negotiation.decision.modified_constraints.CopyFrom(modified_constraints)
        return negotiation

    @staticmethod
    def approval_request(
        approval_id: Optional[str] = None,
        target_name: str = "",
        target_id: str = "",
        parameters: str = "",
        reason: str = "",
        metadata: Optional[Dict[str, str]] = None,
    ) -> ApprovalRequest:
        req = ApprovalRequest()
        req.approval_id = approval_id or str(uuid.uuid4())
        req.target_name = target_name
        req.target_id = target_id
        req.parameters = parameters
        req.reason = reason
        if metadata:
            for k, v in metadata.items():
                req.metadata[k] = str(v)
        return req

    @staticmethod
    def approval_response(
        approval_id: str,
        decision: int,
        note: str = "",
        modified_parameters: str = "",
    ) -> ApprovalResponse:
        resp = ApprovalResponse()
        resp.approval_id = approval_id
        resp.decision = decision
        resp.note = note
        resp.modified_parameters = modified_parameters
        return resp
