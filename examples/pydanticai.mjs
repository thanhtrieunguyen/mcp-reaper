/* PydanticAI MCP tool client using @mcp-reaper/core's SupervisedStdioTransport */

import { SupervisedStdioTransport } from "@mcp-reaper/core";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";

const transport = new SupervisedStdioTransport({
  command: "uvx",
  args: ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"],
});

const client = new Client({ name: "pydanticai-demo", version: "1.0.0" });

await client.connect(transport);

try {
  // List available tools
  const tools = await client.listTools();
  console.log("Available tools:", tools.tools);

  // Call the echo tool
  const result = await client.callTool({
    name: "echo",
    arguments: { msg: "hello from pydanticai" },
  });
  console.log("Echo result:", result.content[0].text);
} finally {
  await client.close();
}
