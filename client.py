"""
client.py - A2A streaming client.
Connects, streams events, and displays them in real-time.
"""

import asyncio
import uuid

import httpx
from a2a.client.card_resolver import A2ACardResolver
from a2a.client.client import ClientConfig
from a2a.client.client_factory import ClientFactory
from a2a.types import (
    Message,
    Part,
    Role,
    TaskArtifactUpdateEvent,
    TaskState,
    TaskStatusUpdateEvent,
    TextPart,
)

BASE_URL = "http://localhost:8001"


def parts_text(parts: list[Part]) -> str:
    out = []
    for p in parts:
        root = getattr(p, "root", None)
        if getattr(root, "text", None):
            out.append(root.text)
    return " ".join(out).strip()


async def main() -> None:
    print("A2A Streaming Client\n")

    async with httpx.AsyncClient(timeout=None) as http:
        card = await A2ACardResolver(http, BASE_URL).get_agent_card()
        print(f"Agent: {card.name}")
        print(f"Streaming: {card.capabilities.streaming}\n")

        client = await ClientFactory.connect(
            card,
            client_config=ClientConfig(
                supported_transports=[card.preferred_transport],
                httpx_client=http,
                streaming=True,
                polling=False,
            ),
        )

        try:
            msg = Message(
                role=Role.user,
                message_id=str(uuid.uuid4()),
                parts=[Part(root=TextPart(text="Start processing."))],
            )

            print("--- Events ---")
            status_count = 0
            artifact_count = 0
            last_state: TaskState | None = None

            async for task, update in client.send_message(msg):
                last_state = task.status.state

                if isinstance(update, TaskStatusUpdateEvent) and update.status.message:
                    text = parts_text(update.status.message.parts)
                    status_count += 1
                    print(f"  {task.status.state.value}: {text}")

                elif isinstance(update, TaskArtifactUpdateEvent):
                    text = parts_text(update.artifact.parts)
                    artifact_count += 1
                    print(f"  artifact: {update.artifact.name} -> {text}")

            print("\n--- Summary ---")
            print(f"Status updates: {status_count}")
            print(f"Artifacts: {artifact_count}")
            print(f"Final state: {last_state.value if last_state else 'unknown'}")

        finally:
            await client.close()


if __name__ == "__main__":
    asyncio.run(main())
