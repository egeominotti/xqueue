//! Dynamic toolset discovery meta-tools (`bunqueue_find_tools`, `bunqueue_enable_toolsets`,
//! `bunqueue_call_tool`) matching `src/mcp/toolsets.ts`.

use super::{McpContext, arg_str, tool_error, tool_ok};
use crate::policy::{ALL_TOOLS, ALL_TOOLSETS, find_tool_spec, is_dynamic_meta_tool};
use serde_json::{Map, Value, json};
use std::collections::HashSet;

impl McpContext {
    pub(super) async fn call_dynamic_meta_tool(
        &self,
        name: &str,
        args: &Map<String, Value>,
        session_toolsets: &mut HashSet<String>,
    ) -> Option<Value> {
        match name {
            "bunqueue_find_tools" => Some(self.handle_find_tools(args, session_toolsets)),
            "bunqueue_enable_toolsets" => Some(self.handle_enable_toolsets(args, session_toolsets)),
            "bunqueue_call_tool" => Some(self.handle_call_tool_meta(args, session_toolsets).await),
            _ => None,
        }
    }

    fn handle_find_tools(
        &self,
        args: &Map<String, Value>,
        session_toolsets: &HashSet<String>,
    ) -> Value {
        let raw_query = arg_str(args, "request")
            .or_else(|| arg_str(args, "query"))
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        let ts_filter = arg_str(args, "toolset");
        let tokens: Vec<&str> = raw_query
            .split(|c: char| !c.is_alphanumeric() && c != '-' && c != '_')
            .filter(|t| t.len() >= 2)
            .collect();
        let has_wf = self.workflow_store.is_some();

        let mut scored: Vec<(usize, &crate::policy::ToolSpec)> = ALL_TOOLS
            .iter()
            .filter(|t| (!t.optional || has_wf) && ts_filter.is_none_or(|f| t.toolset == f))
            .filter_map(|t| {
                if raw_query.is_empty() {
                    return Some((1, t));
                }
                let ts_desc = ALL_TOOLSETS
                    .iter()
                    .find(|(k, _)| *k == t.toolset)
                    .map(|(_, d)| d.to_ascii_lowercase())
                    .unwrap_or_default();
                let hay = format!("{} {} {} {ts_desc}", t.name, t.toolset, t.description)
                    .to_ascii_lowercase();
                let mut score = 0usize;
                if hay.contains(&raw_query) {
                    score += 10;
                }
                for tok in &tokens {
                    if t.name.to_ascii_lowercase().contains(tok) {
                        score += 4;
                    } else if t.toolset.contains(tok) {
                        score += 3;
                    } else if hay.contains(tok) {
                        score += 1;
                    }
                }
                (score > 0).then_some((score, t))
            })
            .collect();
        scored.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.name.cmp(b.1.name)));

        let mut matched_ts = Vec::new();
        let tools: Vec<Value> = scored
            .into_iter()
            .map(|(_, t)| {
                if !matched_ts.contains(&t.toolset) {
                    matched_ts.push(t.toolset);
                }
                json!({
                    "name": t.name,
                    "toolset": t.toolset,
                    "description": t.description,
                    "enabled": session_toolsets.contains(t.toolset),
                    "destructive": t.destructive,
                })
            })
            .collect();
        tool_ok(json!({
            "tools": tools,
            "toolsets": matched_ts,
            "count": tools.len(),
        }))
    }

    fn handle_enable_toolsets(
        &self,
        args: &Map<String, Value>,
        session_toolsets: &mut HashSet<String>,
    ) -> Value {
        let Some(arr) = args.get("toolsets").and_then(Value::as_array) else {
            return tool_error("bunqueue_enable_toolsets requires non-empty 'toolsets' array");
        };
        let list: Vec<String> = arr
            .iter()
            .filter_map(|x| x.as_str().map(|s| s.trim().to_ascii_lowercase()))
            .filter(|s| !s.is_empty())
            .collect();
        if list.is_empty() {
            return tool_error("bunqueue_enable_toolsets requires at least one toolset");
        }
        let valid: HashSet<&str> = ALL_TOOLSETS.iter().map(|(k, _)| *k).collect();
        let has_wf = self.workflow_store.is_some();
        let mut added = Vec::new();
        for ts in list {
            if !valid.contains(ts.as_str()) {
                return tool_error(format!("Unknown toolset '{ts}'"));
            }
            if ts == "workflows" && !has_wf {
                return tool_error(
                    "Toolset 'workflows' requires BUNQUEUE_MCP_WORKFLOW_DB to be configured",
                );
            }
            session_toolsets.insert(ts.clone());
            added.push(ts);
        }
        let mode = self.config.confirm_mode;
        let loaded: Vec<Value> = ALL_TOOLS
            .iter()
            .filter(|t| added.iter().any(|ts| ts == t.toolset))
            .map(|t| t.to_mcp_tool_json_with_mode(mode))
            .collect();
        tool_ok(json!({
            "enabled": added,
            "activeToolsets": session_toolsets.iter().cloned().collect::<Vec<_>>(),
            "tools": loaded,
            "note": "These tools are now listed. If your client does not refresh its tool list, call them through bunqueue_call_tool.",
        }))
    }

    async fn handle_call_tool_meta(
        &self,
        args: &Map<String, Value>,
        session_toolsets: &mut HashSet<String>,
    ) -> Value {
        let Some(inner_name) = arg_str(args, "name").or_else(|| arg_str(args, "tool")) else {
            return tool_error("bunqueue_call_tool requires 'name'");
        };
        if inner_name == "bunqueue_call_tool" {
            return tool_error("Recursive bunqueue_call_tool invocation is not allowed");
        }
        let Some(spec) = find_tool_spec(inner_name) else {
            return tool_error(format!("Unknown tool {inner_name}"));
        };
        if !is_dynamic_meta_tool(inner_name) && !session_toolsets.contains(spec.toolset) {
            return tool_error(format!(
                "{inner_name} is not loaded; call bunqueue_enable_toolsets with [\"{}\"] first",
                spec.toolset
            ));
        }
        let inner_args = args
            .get("arguments")
            .or_else(|| args.get("args"))
            .and_then(Value::as_object)
            .cloned()
            .unwrap_or_default();
        Box::pin(self.call_tool(inner_name, &inner_args, session_toolsets)).await
    }
}
