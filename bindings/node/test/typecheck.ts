import type { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { SupervisedStdioTransport } from "../index.js";

async function verifyTypeCompatibility(): Promise<void> {
  const transport: Transport = new SupervisedStdioTransport({
    command: "node",
    args: ["test/fixture_mcp_server.mjs"],
    noisePolicy: "log-and-drop",
    shutdownPolicy: { eofGraceMs: 500, termGraceMs: 1000 },
  });

  const client = new Client({ name: "mcp-reaper-typecheck", version: "0.1.0" });
  await client.connect(transport);
  await client.close();
}

void verifyTypeCompatibility;
