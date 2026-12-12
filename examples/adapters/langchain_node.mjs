// LangChain.js MCP client backed by `@mcp-reaper/core`'s `SupervisedStdioTransport`.
//
// Requires:
//   npm install @mcp-reaper/core @modelcontextprotocol/sdk @langchain/mcp-adapters @langchain/langgraph @langchain/openai

import { SupervisedStdioTransport } from "@mcp-reaper/core";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { loadMcpTools } from "@langchain/mcp-adapters";
import { createReactAgent } from "@langchain/langgraph/prebuilt";
import { ChatOpenAI } from "@langchain/openai";

async function main() {
  const client = new Client({ name: "langchain-mcp-reaper", version: "1.0.0" });
  const transport = new SupervisedStdioTransport({
    command: "npx",
    args: ["-y", "@modelcontextprotocol/server-filesystem", "."],
  });

  await client.connect(transport);
  try {
    const tools = await loadMcpTools("filesystem", client);
    const model = new ChatOpenAI({ model: "gpt-4o", temperature: 0 });
    const agent = createReactAgent({ llm: model, tools });
    const result = await agent.invoke({
      messages: [
        {
          role: "user",
          content: "List the files in the current directory using the MCP tools.",
        },
      ],
    });
    console.log(result.messages.at(-1)?.content);
  } finally {
    await client.close();
  }
}

main().catch((err) => {
  console.error(err);
  process.exit(1);
});
