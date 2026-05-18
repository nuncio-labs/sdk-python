import asyncio
import os
import sys
import uuid

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", ".."))

from nuncio.client import NuncioClient, NuncioBuilders
from nuncio.nuncio_pb2 import Envelope, MessageType, Decision, Constraints


async def run() -> None:
    uri = os.getenv("NUNCIO_WS_URI", "ws://localhost:8080/nuncio")
    agent = NuncioClient(
        uri=uri,
        role="TRADING_AGENT",
        agent_id=str(uuid.uuid4()),
        token=os.getenv("NUNCIO_TOKEN", "dev-token"),
        capabilities=["request", "negotiation", "streaming"],
    )

    await agent.connect()
    print("[trading] connected session_id=", agent.session_id)

    request = NuncioBuilders.request(
        intent="evaluate_trade",
        min_confidence=0.9,
        deadline_ms=2000,
        required_tools=["risk_model"],
        trace_requested=True,
        parameters="symbol=ACME qty=100 side=BUY",
    )

    envelope = agent.build_envelope(MessageType.REQUEST)
    envelope.request.CopyFrom(request)
    await agent.send_envelope(envelope)
    print("[trading] sent request", request.request_id)

    while True:
        incoming = await agent.recv_envelope()
        if incoming.type == MessageType.NEGOTIATE:
            proposal = incoming.negotiate.proposal
            print(
                f"[trading] negotiate proposal confidence={proposal.achievable_confidence} deadline={proposal.updated_deadline_ms}"
            )
            decision = Decision.ACCEPT
            modified = None
            if proposal.achievable_confidence < 0.85:
                decision = Decision.REJECT
            elif proposal.updated_deadline_ms > 5000:
                decision = Decision.MODIFY
                modified = Constraints(min_confidence=0.85, deadline_ms=4000)

            negotiate = NuncioBuilders.negotiate_decision(
                intent=incoming.negotiate.intent,
                request_id=incoming.negotiate.request_id,
                decision=decision,
                modified_constraints=modified,
            )
            response_env = agent.build_envelope(MessageType.NEGOTIATE)
            response_env.negotiate.CopyFrom(negotiate)
            await agent.send_envelope(response_env)
            print("[trading] sent negotiation decision", decision)

        elif incoming.type == MessageType.STREAM:
            print(
                f"[trading] stream[{incoming.stream.chunk_index}]: {incoming.stream.content}"
            )

        elif incoming.type == MessageType.RESPONSE:
            print(
                f"[trading] response confidence={incoming.response.confidence} content={incoming.response.content}"
            )
            break

        elif incoming.type == MessageType.ERROR:
            print("[trading] error", incoming.error.message, incoming.error.detail)
            break

    await agent.close()


if __name__ == "__main__":
    asyncio.run(run())

