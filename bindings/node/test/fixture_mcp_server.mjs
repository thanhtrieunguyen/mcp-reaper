import { spawn } from "node:child_process";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";

// Spawn a rogue background grandchild process that sleeps for 60s.
const grandchild = spawn(process.execPath, ["-e", "setTimeout(() => {}, 60000)"], {
  stdio: "ignore",
  detached: true,
});
grandchild.unref();

const server = new Server(
  { name: "reaper-e2e-fixture", version: "0.1.0" },
  { capabilities: { tools: {} } }
);

server.setRequestHandler(ListToolsRequestSchema, async () => ({
  tools: [
    {
      name: "echo",
      description: "Echoes a message and reports server + grandchild PIDs",
      inputSchema: {
        type: "object",
        properties: {
          msg: { type: "string" },
        },
        required: ["msg"],
      },
    },
  ],
}));

server.setRequestHandler(CallToolRequestSchema, async (request) => {
  if (request.params.name !== "echo") {
    throw new Error(`Unknown tool: ${request.params.name}`);
  }
  const msg = String(request.params.arguments?.msg ?? "");
  return {
    content: [
      {
        type: "text",
        text: JSON.stringify({
          msg,
          serverPid: process.pid,
          grandchildPid: grandchild.pid,
        }),
      },
    ],
  };
});

const transport = new StdioServerTransport();
await server.connect(transport);
