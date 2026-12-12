"""LlamaIndex MCP tool client using mcp-reaper's supervised_stdio_client."""

from __future__ import annotations

import asyncio

from mcp import ClientSession
from mcp_reaper import ServerSpec, supervised_stdio_client


async def run_llamaindex_mcp():
    """Connect to an MCP server via supervised_stdio_client and use with LlamaIndex."""
    async with supervised_stdio_client(
        ServerSpec(command="uvx", args=["-y", "@modelcontextprotocol/server-filesystem", "/tmp"])
    ) as (read_stream, write_stream):
        session = ClientSession(read_stream, write_stream)
        await session.initialize()

        # List available tools
        tools_result = await session.list_tools()
        print("Available tools:", tools_result.tools)

        # Call the echo tool
        result = await session.call_tool(
            {"name": "echo", "arguments": {"msg": "hello from llamaindex"}}
        )
        print("Echo result:", result.content[0].text)


if __name__ == "__main__":
    asyncio.run(run_llamaindex_mcp())
