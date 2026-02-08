import asyncio
from typing import TypedDict
from langgraph.graph import StateGraph, START, END
from langgraph.config import get_stream_writer

TOTAL = 10
BROKEN = {4, 7}
DELAY = 1.5


class FileProcessingState(TypedDict):
    pass


async def process_node(state: FileProcessingState):
    writer = get_stream_writer()
    succeeded = 0
    failed = 0

    for i in range(1, TOTAL + 1):
        name = f"report_{i:03d}.csv"
        await asyncio.sleep(DELAY)

        if i in BROKEN:
            failed += 1
            writer({"type": "error", "file": name, "index": i, "total": TOTAL})
        else:
            succeeded += 1
            writer({"type": "done", "file": name, "index": i, "total": TOTAL})

    writer(
        {"type": "summary", "succeeded": succeeded, "failed": failed, "total": TOTAL}
    )
    return {}


graph = (
    StateGraph(FileProcessingState)
    .add_node("process", process_node)
    .add_edge(START, "process")
    .add_edge("process", END)
    .compile()
)


async def main():
    async for mode, chunk in graph.astream(
        {},
        stream_mode=["custom"],
    ):
        evt_type = chunk.get("type", "")

        if evt_type == "done":
            print(f"✓ [{chunk['index']}/{chunk['total']}] {chunk['file']}")
        elif evt_type == "error":
            print(f"✗ [{chunk['index']}/{chunk['total']}] {chunk['file']} - FAILED")
        elif evt_type == "summary":
            print(f"\n{'=' * 50}")
            print(
                f"Summary: {chunk['succeeded']}/{chunk['total']} succeeded, {chunk['failed']} failed"
            )
            print(f"{'=' * 50}")


if __name__ == "__main__":
    asyncio.run(main())
