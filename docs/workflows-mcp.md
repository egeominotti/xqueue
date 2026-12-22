# Workflows, AgentJournal & MCP Server

Back to [AGENTS.md](../AGENTS.md).

## Workflow & Saga Engine (`crates/xqueue-workflow`)

- **12-node deterministic DSL:** `step`, `parallel`, `branch`, `waitFor`, `sleep`, `sleepUntil`, `map`, `forEach`, `doUntil`, `doWhile`, `subWorkflow`, and `pivot`, sealed with SHA-256 `definitionHash`.
- **Execution states & rollback:** `running`, `waiting`, `completed`, `failed`, `cancelled`, `compensating`, `compensation-stuck` paired with orthogonal `rollbackStatus` (`completed`, `not-applicable`, `stuck`).
- **Pivot & compensation semantics:**
  - Reaching `pivot()` records `committedAt` and disables all backward compensation (`rollbackStatus: not-applicable`).
  - Pre-pivot failures unwind completed and failed compensable steps in reverse order, including recursive sub-workflow compensation, with 30s default compensator timeouts, `resumeCompensation`, `abandonCompensation`, `cancel`, and `registerLegacy`.
- **Durable persistence:** Both SQLite (`v3`) and PostgreSQL (`v2`) workflow stores persist step outputs, decisions, `waitingSince` gate deadlines, and rollback state.

## Independent `AgentJournal` (`crates/xqueue-workflow/src/agents`)

- Dedicated SQLite database with custom binary application header (`0x4251414a`, version 1), `O_NOFOLLOW` main + WAL header validation, and WAL frame salt verification.
- Deterministic effect keys: `'bq-agent-' + sha256(JSON.stringify([executionId, stepId, callId]))`.
- `effects.result` stored in `{"value": ...}` JSON envelope for direct binary compatibility with `bunqueue`.
- CAS-protected effect execution and `reconcile`, strict progress event allowlist, `checkpoint_session` byte caps, and `consume_agent_turn`.

## Native MCP Server (`crates/xqueue-mcp`, binary `xqueue-mcp`)

- **Transports:** JSON-RPC 2.0 over `stdio` and Streamable HTTP (`127.0.0.1:6791/mcp`) with fail-closed non-loopback checks, `Host`/`Origin` allowlists, Bearer auth, session lifecycle (`400`/`401`/`403`/`404`/`405`/`503`), and `GET` SSE streams.
- **85 tools:** 79 broker tools + 3 workflow tools + 3 dynamic meta-tools (`bunqueue_find_tools`, `bunqueue_enable_toolsets`, `bunqueue_call_tool`), all backed by full JSON Schemas.
- **Resources & prompts:** 5 static `bunqueue://` resources, 2 URI templates, and 3 live-backed diagnostic prompts (`bunqueue_health_report`, `bunqueue_debug_queue`, `bunqueue_incident_response`).
- **Safety:** `BUNQUEUE_MCP_PROFILE=agent` activates dynamic toolsets (0 preloaded) and `BUNQUEUE_MCP_CONFIRM=destructive` requiring the exact target string (returning `isError: true` on mismatch). `bunqueue_register_handler` runs SSRF-validated background HTTP workers.
- **Diagnostics:** `xqueue-mcp --doctor [--json]`.
