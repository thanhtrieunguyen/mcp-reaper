"""LlamaIndex MCP agent backed by `mcp_reaper.supervised_stdio_client`.

Requires:
    pip install mcp-reaper mcp llama-index-core llama-index-llms-openai
"""

from __future__ import annotations

import asyncio
from typing import Any

from llama_index.core.agent.workflow import FunctionAgent
from llama_index.core.tools import FunctionTool
from llama_index.llms.openai import OpenAI
from mcp import ClientSession

from mcp_reaper import ServerSpec, supervised_stdio_client


def _wrap_mcp_tool(session: ClientSession, name: str, description: str) -> FunctionTool:
    async def _call(**kwargs: Any) -> Any:
        result = await session.call_tool(name, arguments=kwargs)
        return [getattr(item, "text", str(item)) for item in result.content]

    return FunctionTool.from_defaults(async_fn=_call, name=name, description=description)


async def main() -> None:
    spec = ServerSpec(
        command="npx",
        args=["-y", "@modelcontextprotocol/server-filesystem", "."],
    )

    async with supervised_stdio_client(spec) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            listed = await session.list_tools()
            tools = [
                _wrap_mcp_tool(session, t.name, t.description or "")
                for t in listed.tools
            ]

            agent = FunctionAgent(
                name="SupervisedMCPAgent",
                description="LlamaIndex agent backed by mcp-reaper zero-leak stdio transport.",
                llm=OpenAI(model="gpt-4o"),
                tools=tools,
            )
            response = await agent.run(
                "List the files in the current directory using the available MCP tools."
            )
            print(response)


if __name__ == "__main__":
    asyncio.run(main())
