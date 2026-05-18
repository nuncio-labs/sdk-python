import asyncio
import os
import sys
import time
import uuid

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "..", ".."))

from nuncio.client import NuncioClient, NuncioBuilders
from nuncio.nuncio_pb2 import MessageType, Decision, Constraints


def mock_llm_score() -> float:
    return 0.82


async def stream_reasoning(agent: NuncioClient, request_id: str) -> None:
    stream_id = str(uuid.uuid4())
    steps = [
        "Assessing market volatility and liquidity...",
        "Evaluating risk exposure vs. portfolio constraints...",
        "Synthesizing confidence score based on recent signals...",
    ]
    for idx, step in enumerate(steps):
        envelope = agent.build_envelope(MessageType.STREAM)
        envelope.stream.CopyFrom(NuncioBuilders.stream(stream_id, request_id, idx, step))
        await agent.send_envelope(envelope)
        await asyncio.sleep(0.2)


async def run() -> None:
    uri = os.getenv("NUNCIO_WS_URI", "ws://localhost:8080/nuncio")
    agent = NuncioClient(
        uri=uri,
        role="RISK_AGENT",
        agent_id=str(uuid.uuid4()),
        token=os.getenv("NUNCIO_TOKEN", "dev-token"),
        capabilities=["analysis", "negotiation", "streaming"],
    )

    await agent.connect()
    print("[risk] connected session_id=", agent.session_id)

    while True:
        incoming = await agent.recv_envelope()
        if incoming.type == MessageType.REQUEST:
            request = incoming.request
            print(
                f"[risk] received request {request.request_id} intent={request.intent} min_confidence={request.constraints.min_confidence} deadline={request.constraints.deadline_ms}"
            )

            achievable = mock_llm_score()
            proposed_deadline = max(request.constraints.deadline_ms, 3500)

            if request.constraints.min_confidence > achievable or request.constraints.deadline_ms < 3000:
                negotiation = NuncioBuilders.negotiate_proposal(
                    intent=request.intent,
                    request_id=request.request_id,
                    achievable_confidence=achievable,
                    updated_deadline_ms=proposed_deadline,
                    note="Constraints too strict for current model confidence.",
                )
                env = agent.build_envelope(MessageType.NEGOTIATE)
                env.negotiate.CopyFrom(negotiation)
                await agent.send_envelope(env)
                print("[risk] sent negotiate proposal")

                decision_env = await agent._recv_expect(MessageType.NEGOTIATE)
                decision = decision_env.negotiate.decision.decision
                if decision == Decision.REJECT:
                    response = NuncioBuilders.response(
                        intent=request.intent,
                        request_id=request.request_id,
                        content="Trade evaluation rejected due to strict constraints.",
                        confidence=achievable,
                    )
                    env = agent.build_envelope(MessageType.RESPONSE)
                    env.response.CopyFrom(response)
                    await agent.send_envelope(env)
                    continue
                elif decision == Decision.MODIFY:
                    modified = decision_env.negotiate.decision.modified_constraints
                    request.constraints.CopyFrom(modified)
                    print("[risk] constraints modified", modified)

            await stream_reasoning(agent, request.request_id)
            response = NuncioBuilders.response(
                intent=request.intent,
                request_id=request.request_id,
                content="Risk analysis complete: moderate risk, acceptable with hedging.",
                confidence=min(achievable, request.constraints.min_confidence),
                trace="Reasoning streamed in prior steps.",
            )
            env = agent.build_envelope(MessageType.RESPONSE)
            env.response.CopyFrom(response)
            await agent.send_envelope(env)

        elif incoming.type == MessageType.ERROR:
            print("[risk] error", incoming.error.message, incoming.error.detail)


if __name__ == "__main__":
    asyncio.run(run())

