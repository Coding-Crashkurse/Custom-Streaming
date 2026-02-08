"""
server.py - A2A server that runs the LangGraph graph from script.py
and forwards custom stream events as A2A task status updates via SSE.
"""

import logging
import uvicorn

from a2a.server.agent_execution import AgentExecutor, RequestContext
from a2a.server.apps import A2ARESTFastAPIApplication
from a2a.server.events import EventQueue
from a2a.server.request_handlers import DefaultRequestHandler
from a2a.server.tasks import InMemoryTaskStore, TaskUpdater
from a2a.types import (
    AgentCapabilities,
    AgentCard,
    AgentSkill,
    Part,
    TaskState,
    TextPart,
    TransportProtocol,
)
from a2a.utils import new_task

from script import graph

HOST = "localhost"
PORT = 8001

logger = logging.getLogger(__name__)


class FileProcessingExecutor(AgentExecutor):
    async def execute(self, context: RequestContext, event_queue: EventQueue) -> None:
        task = context.current_task or new_task(context.message)
        await event_queue.enqueue_event(task)
        updater = TaskUpdater(event_queue, task.id, task.context_id)

        user_text = ""
        for p in context.message.parts:
            root = getattr(p, "root", None)
            if getattr(root, "text", None):
                user_text = root.text
                break

        logger.info(f"[Task {task.id[:8]}] Starting request: {user_text!r}")

        summary_text = ""

        async for mode, chunk in graph.astream(
            {"request": user_text, "summary": ""},
            stream_mode=["custom"],
        ):
            if mode != "custom":
                continue

            evt_type = chunk.get("type", "")
            if evt_type == "done":
                msg = f"[{chunk['index']}/{chunk['total']}] OK: {chunk['file']}"
                logger.info(f"[Task {task.id[:8]}] ✓ {chunk['file']}")
            elif evt_type == "error":
                msg = f"[{chunk['index']}/{chunk['total']}] FAILED: {chunk['file']}"
                logger.warning(f"[Task {task.id[:8]}] ✗ {chunk['file']} - FAILED")
            elif evt_type == "summary":
                msg = f"Summary: {chunk['succeeded']}/{chunk['total']} succeeded, {chunk['failed']} failed"
                summary_text = msg
                logger.info(f"[Task {task.id[:8]}] {msg}")
            else:
                continue

            await updater.update_status(
                TaskState.working,
                updater.new_agent_message([Part(root=TextPart(text=msg))]),
            )

        if summary_text:
            await updater.add_artifact(
                parts=[Part(root=TextPart(text=summary_text))],
                name="processing_summary.txt",
            )

        await updater.complete()
        logger.info(f"[Task {task.id[:8]}] Completed")

    async def cancel(self, context: RequestContext, event_queue: EventQueue) -> None:
        return


card = AgentCard(
    name="File Processing Agent",
    description="Processes 10 CSV files via LangGraph custom streaming. Files 4 and 7 fail.",
    url=f"http://{HOST}:{PORT}",
    version="1.0.0",
    protocol_version="0.3.0",
    preferred_transport=TransportProtocol.http_json,
    additional_interfaces=[],
    capabilities=AgentCapabilities(streaming=True, push_notifications=False),
    default_input_modes=["text/plain"],
    default_output_modes=["text/plain"],
    skills=[
        AgentSkill(
            id="process-files",
            name="Batch File Processor",
            description="Processes a batch of CSV files and reports progress.",
            tags=["files", "batch"],
        ),
    ],
)

handler = DefaultRequestHandler(
    agent_executor=FileProcessingExecutor(),
    task_store=InMemoryTaskStore(),
)

app = A2ARESTFastAPIApplication(agent_card=card, http_handler=handler).build()

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        datefmt="%H:%M:%S",
    )
    print(f"A2A File Processing Agent on http://{HOST}:{PORT}")
    uvicorn.run(app, host=HOST, port=PORT)
