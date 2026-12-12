"""LangChain MCP client backed by `mcp_reaper.supervised_stdio_client`.

Requires:
    pip install mcp-reaper mcp langchain-mcp-adapters langchain langchain-openai
"""

from __future__ import annotations

import asyncio

from langchain.agents import create_agent
from langchain_mcp_adapters.tools import load_mcp_tools
from mcp import ClientSession

from mcp_reaper import ServerSpec, supervised_stdio_client


async def main() -> None:
    spec = ServerSpec(
        command="npx",
        args=["-y", "@modelcontextprotocol/server-filesystem", "."],
    )

    async with supervised_stdio_client(spec) as (read_stream, write_stream):
        async with ClientSession(read_stream, write_stream) as session:
            await session.initialize()
            tools = await load_mcp_tools(session)
            agent = create_agent("openai:gpt-4o", tools)
            response = await agent.ainvoke(
                {"messages": "List the files in the current directory using the MCP tools."}
            )
            print(response["messages"][-1].content)


if __name__ == "__main__":
    asyncio.run(main())
