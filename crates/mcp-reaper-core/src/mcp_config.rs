//! Parser for standard `claude_desktop_config.json` and `mcp.json` server definitions.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::config::ServerSpec;
use crate::error::{ReaperError, Result};

/// Raw entry inside `mcpServers` in a standard MCP client JSON configuration.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct McpJsonServerEntry {
    #[serde(default)]
    pub command: Option<String>,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub cwd: Option<PathBuf>,
    #[serde(default)]
    pub disabled: bool,
    #[serde(default)]
    pub url: Option<String>,
    #[serde(default, rename = "type")]
    pub transport_type: Option<String>,
}

/// Top-level structure of `claude_desktop_config.json` / `mcp.json` / `.vscode/mcp.json`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpServersFile {
    #[serde(alias = "servers", default)]
    pub mcp_servers: BTreeMap<String, McpJsonServerEntry>,
}

/// Parses a `claude_desktop_config.json` / `mcp.json` JSON string into named stdio `ServerSpec`s.
///
/// Disabled entries (`"disabled": true`) and remote HTTP/SSE URL entries are skipped.
pub fn parse_mcp_servers_json(raw: &str) -> Result<BTreeMap<String, ServerSpec>> {
    let parsed: McpServersFile = serde_json::from_str(raw)
        .map_err(|e| ReaperError::InvalidConfig(format!("invalid MCP config JSON: {e}")))?;

    let mut specs = BTreeMap::new();
    for (name, entry) in parsed.mcp_servers {
        if entry.disabled {
            continue;
        }
        let is_remote = entry.url.is_some()
            || matches!(
                entry.transport_type.as_deref(),
                Some("sse" | "http" | "streamable-http" | "streamableHttp")
            );
        if is_remote && entry.command.is_none() {
            continue;
        }
        let command = entry
            .command
            .filter(|c| !c.trim().is_empty())
            .ok_or_else(|| {
                ReaperError::InvalidConfig(format!(
                    "MCP server `{name}` is missing a non-empty `command`"
                ))
            })?;

        let mut spec = ServerSpec::new(command).with_args(entry.args);
        spec.env = entry.env;
        spec.cwd = entry.cwd;
        specs.insert(name, spec);
    }

    Ok(specs)
}

/// Loads and parses a `claude_desktop_config.json` or `mcp.json` file from disk.
pub fn load_mcp_servers_file(path: impl AsRef<Path>) -> Result<BTreeMap<String, ServerSpec>> {
    let raw = std::fs::read_to_string(path.as_ref())?;
    parse_mcp_servers_json(&raw)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_standard_mcp_servers_skipping_disabled_and_remote() {
        let json = r#"{
            "mcpServers": {
                "fs": {
                    "command": "npx",
                    "args": ["-y", "@modelcontextprotocol/server-filesystem", "/tmp"],
                    "env": { "LOG_LEVEL": "info" },
                    "cwd": "/workspace"
                },
                "disabled-tool": {
                    "command": "python",
                    "args": ["unused.py"],
                    "disabled": true
                },
                "remote-sse": {
                    "type": "sse",
                    "url": "https://example.com/sse"
                }
            }
        }"#;

        let Ok(parsed) = parse_mcp_servers_json(json) else {
            panic!("valid MCP config should parse");
        };
        assert_eq!(parsed.len(), 1);
        let Some(fs) = parsed.get("fs") else {
            panic!("fs server should exist");
        };
        assert_eq!(fs.command, "npx");
        assert_eq!(
            fs.args,
            vec!["-y", "@modelcontextprotocol/server-filesystem", "/tmp"]
        );
        assert_eq!(fs.env.get("LOG_LEVEL").map(String::as_str), Some("info"));
        assert_eq!(fs.cwd, Some(PathBuf::from("/workspace")));
    }

    #[test]
    fn rejects_stdio_entry_without_command() {
        let json = r#"{ "mcpServers": { "broken": { "args": ["--stdio"] } } }"#;
        let Err(err) = parse_mcp_servers_json(json) else {
            panic!("missing command should fail");
        };
        assert!(err.to_string().contains("broken"));
    }
}
