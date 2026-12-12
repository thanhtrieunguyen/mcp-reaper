# Framework Adapter Examples

Drop-in examples wiring `mcp-reaper` OS process containment into popular AI agent frameworks so stdio MCP servers are deterministically reaped on shutdown, cancellation, or crash.

| Framework | Language | File | Key packages |
| :--- | :--- | :--- | :--- |
| LangChain | Python | `langchain_python.py` | `mcp-reaper`, `mcp`, `langchain-mcp-adapters`, `langchain` |
| LlamaIndex | Python | `llamaindex_python.py` | `mcp-reaper`, `mcp`, `llama-index-core`, `llama-index-llms-openai` |
| PydanticAI | Python | `pydanticai_python.py` | `mcp-reaper`, `mcp`, `pydantic-ai` |
| LangChain.js | Node.js | `langchain_node.mjs` | `@mcp-reaper/core`, `@modelcontextprotocol/sdk`, `@langchain/mcp-adapters`, `@langchain/langgraph` |
