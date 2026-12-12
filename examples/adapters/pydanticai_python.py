"""PydanticAI MCP agent backed by `mcp_reaper.supervised_stdio_client`.

Requires:
    pip install mcp-reaper mcp pydantic-ai
"""

from __future__ import annotations

import asyncio
from typing import Any

from mcp import ClientSession
from pydantic_ai import Agent
from pydantic_ai.toolsets import FunctionToolset

from mcp_reaper import ServerSpec, supervised_stdio_client


def _make_tool_handler(session: ClientSession, mcp_tool: Any) -> Any:
    tool_name = mcp_tool.name

    async def _invoke(**kwargs: Any) -> Any:
        result = await session.call_tool(tool_name, arguments=kwargs)
        return [getattr(item, "text", str(item)) for item in result.content]

    _invoke.__name__ = tool_name
    _invoke.__doc__ = mcp_tool.description or tool_name
    return _invoke


def _build_mcp_toolset(session: ClientSession, listed_tools: list[Any]) -> FunctionToolset[Any]:
    toolset: FunctionToolset[Any] = FunctionToolset()
    for mcp_tool in listed_tools:
        toolset.add_function(_make_tool_handler(session, mcp_tool), name=mcp_tool.name)
    return toolset


async def main() -> None:
    spec = ServerSpec(
        command="npx",
        args=["-y", "@modelcontextprotocol/server-filesystem", "."],
    )

    async with supervised_stdio_client(spec) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            listed = await session.list_tools()
            toolset = _build_mcp_toolset(session, listed.tools)
            agent = Agent("openai:gpt-4o", toolsets=[toolset])
            result = await agent.run(
                "List the files in the current directory using the MCP tools."
            )
            print(result.output)


if __name__ == "__main__":
    asyncio.run(main())
