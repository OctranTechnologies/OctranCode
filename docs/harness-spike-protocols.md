# Harness protocol spikes

Slice 0 of `docs/local-agent-integration-plan.md`, run 2026-12-03 on Windows. No product code, prompt or model turn; every process had a 20-second cap and tree kill. A scratch Git repository at `<scratch>/repo` was used; no user project was used and no user session file was opened. `<home>` is the user profile, `<scratch>` the scratch root, `<exe>` the row's executable.

## Environment

| Tool | Version | Executable |
|---|---|---|
| Codex CLI / app-server | 0.170.0 | `<exe>` |
| OpenCode | 2.3.2 | `<exe>` |
| Claude Code | 2.1.328 | `<exe>` |
| claude-agent-acp | absent from PATH | n/a |
| gemini | absent from PATH | n/a |
| cursor-agent | absent from PATH | n/a |
| agy | absent from PATH | n/a |

Isolation: Codex used `CODEX_HOME=<scratch>/codex-home`. OpenCode and Claude used `HOME` and `USERPROFILE` plus `XDG_DATA_HOME`, `XDG_CONFIG_HOME`, `XDG_STATE_HOME` and `XDG_CACHE_HOME`, all under `<scratch>`. Claude also received `--no-session-persistence`. No install, fetch, `sudo` or system change.

## Codex app-server

| Request | Outcome | Response keys |
|---|---|---|
| `initialize` with `clientInfo` name `octran-spike`, version `0` | Success, id 1, 1.7 s | `userAgent`, `codexHome`, `platformFamily`, `platformOs`; `codexHome` equalled `<scratch>/codex-home` |
| `initialized` notification | Accepted, no response | - |
| `thread/list` with `limit: 1` | Success, id 2 | `data` (empty), `readStates` (empty), `nextCursor`, `backwardsCursor` |
| `account/read` with `{}` | Success, id 3 | `account`, `requiresOpenaiAuth`, `userId`, `workspaceRouting`; keys only, no values recorded |
| Server notification during the session | Observed | `remoteControl/status/changed` |

No errors occurred. `thread/start` and `turn/start` were not sent. Initialize has no capability list; version comes from `userAgent`/`--version`. `app-server --help` labels the surface `[experimental]`; transport defaults to `stdio://`.

Schema generation: `codex app-server generate-json-schema --out <scratch>/schema` exited 0 and wrote 329 JSON files: 37 top-level, 2 under `v1/`, 290 under `v2/`. Names include `codex_app_server_protocol.schemas.json`, `codex_app_server_protocol.v2.schemas.json`, `ClientRequest.json`, `ClientNotification.json`, `ServerRequest.json`, `ServerNotification.json`, the `JSONRPC*.json` envelopes, `v1/InitializeParams.json`, `v1/InitializeResponse.json`, and per-method `v2/<Method>Params.json` / `Response.json` files. A `generate-ts` subcommand exists but was not run.

The default schema defines 206 distinct names: 109 client requests, 1 client notification (`initialized`), 10 server requests and 86 server notifications. Generating again with `--experimental` into `<scratch>/schema-experimental` wrote 479 files and 282 names, adding `thread/queue/*`, `thread/timeline/list`, `thread/backgroundTerminals/*`, `thread/guardianReview`, `thread/memory/*`, `thread/sample*`, `thread/search*` and `turn/settings/update`. Plan methods present: `initialize`, `thread/start`, `thread/resume`, `thread/fork`, `thread/list`, `thread/turns/list`, `turn/start`, `turn/interrupt`, `review/start`, `account/read`, `config/read`. Server requests include `item/commandExecution/requestApproval`, `item/fileChange/requestApproval`, `item/permissions/requestApproval`, `item/tool/requestUserInput`, `mcpServer/elicitation/request` and legacy `execCommandApproval` / `applyPatchApproval`. Command and file decisions are `accept`, `acceptForSession`, `decline`, `cancel`; permission scope is `turn` or `session`; sandbox values are `read-only`, `workspace-write`, `danger-full-access`; approval policy is `untrusted`, `on-request`, `never`.

Schema drift: the live `thread/list` response included `readStates` and the live `account/read` response included `workspaceRouting`; neither appeared in the default `v2/ThreadListResponse.json` or `v2/GetAccountResponse.json` properties.

## OpenCode ACP

| Request | Outcome | Response keys |
|---|---|---|
| `initialize` with `protocolVersion: 1`, `clientCapabilities: {}` | Success, id 1, 3.7 s | `protocolVersion`, `agentCapabilities`, `authMethods`, `agentInfo`, `_meta` |
| `session/new` with `cwd: <scratch>/repo`, `mcpServers: []` | Success, id 2 | `sessionId`, `configOptions`; config ids were `model` and `mode`; no prompt sent |
| Notification after `session/new` | Observed | `session/update` |

Advertised capabilities: `loadSession: true`; `sessionCapabilities` contains `additionalDirectories`, `close`, `delete`, `fork`, `list`, `resume`; `mcpCapabilities` contains `http: true`, `sse: false`; `promptCapabilities` contains `embeddedContext: true`, `image: true`; `_meta` contains `opencode/child-session-updates: true`; `_meta.steering.supported: true`; one auth method, id `opencode-login`; `agentInfo` name `OpenCode`, version `2.3.2`. `acp --help` offers only `--login` plus global flags; no port or transport flag.

`session/list` and `session/load` are advertised: `sessionCapabilities.list` is present and `loadSession` is true. They were not exercised. No permission or cancel method name appears in `agentCapabilities`; only the `session/update` notification was observed. Session id not recorded.

## OpenCode serve

`opencode serve --help` exited 0. Flags: `--hostname string`, `--port integer`, `--cors string` (repeatable), `--service`, `--stdio`. The help gives no default port and does not mention authentication or show an auth flag. Not started.

## Claude Code

| Request | Outcome | Response keys / types |
|---|---|---|
| `claude --help` | Exit 0 | See flags below |
| `claude -p --input-format stream-json --output-format stream-json --no-session-persistence` plus one control request `initialize` | Process exited before answering; stderr: `Error: When using --print, --output-format=stream-json requires --verbose` | None |
| Same, with `--verbose`, plus the same single control request | Answered within 20 s; one `control_response`, subtype `success`; stayed open | Response keys included `capabilities`, `models`, `commands`, `current_permission_mode`, `session_state`, `claude_code_version`; an `account` field was present but its value was not read or recorded |

No `system` or `result` message appeared because no user message was sent. Relevant help flags: `--input-format` works only with `--print` and accepts `text` or `stream-json`; `--resume [value]` accepts a session id, name or picker; `--permission-mode` accepts `acceptEdits`, `auto`, `bypassPermissions`, `manual`, `dontAsk`, `plan`; `--strict-mcp-config` restricts MCP to `--mcp-config`; `--restricted` is present and removes code-running tools and WebFetch unless named, ignores user/project/local settings, confines file tools to working directories and refuses `bypassPermissions`; `--no-session-persistence` works only with `--print`; `--permission-prompts` accepts `host` or `none`.

With `--no-session-persistence`, Claude still created PID-scoped runtime files under `.claude/sessions/` in the scratch home (a `.json` and a `.key`). They were not opened; whether any conversation transcript was written is unverified.

## Claude ACP adapter

`claude-agent-acp` is not on PATH. Nothing was installed. Every adapter-dependent fact is unverified.

## Other agents

`gemini`, `cursor-agent` and `agy` were absent from PATH. No help was run, so their ACP flags are unverified.

## Store inventory

Only file counts, directory depth and file-extension metadata were read. No file was opened.

| Store | Files | Dirs | Depth pattern |
|---|---|---|---|
| `~/.claude/projects` | 1,427 | 160 | Files at depths 2-5; dirs at depths 1-4; 38 project-first directories, no numeric levels |
| `~/.codex/sessions` | 1,307 | 104 | All files at depth 4; dirs at depths 1-3, all numeric: `<YYYY>/<MM>/<DD>/<file>`; 1,243 `.zst`, 64 `.jsonl` |
| `~/.local/share/opencode/storage` | 4 | 1 | One file at depth 1, three at depth 2; layout not inspected |
| `~/.pi` | 166 | 23 | Files at depths 2-7; dirs at depths 1-6; no numeric levels; layout not inspected |

## Honoured overrides

| Tool | Variables set | Observed evidence | Conclusion |
|---|---|---|---|
| Codex | `CODEX_HOME`, `HOME`, `USERPROFILE` | `initialize` echoed `codexHome`; state, log and skill files were written there; `thread/list` was empty | `CODEX_HOME` honoured; `HOME` vs `USERPROFILE` unclear |
| OpenCode | `HOME`, `USERPROFILE`, all four `XDG_*` | Database and log under `data/`, config and cache populated; no `.local/share` fallback | XDG data/config/cache honoured; no state write; `HOME` precedence unclear |
| Claude | `HOME`, `USERPROFILE`, all four `XDG_*` | `.claude/` and `.claude.json` under the scratch home; XDG empty | `HOME`/`USERPROFILE` honoured; XDG not observed |

## Unverified

- **Claude ACP adapter:** absent, so arguments, version, Node need, `loadSession`, `session/list`, permission shapes, cancel and model discovery are unverified.
- **OpenCode permission/cancel and `session/list`/`load`:** no permission or cancel names are advertised and no prompt was sent; list/load are advertised but not exercised.
- **OpenCode serve:** default port and authentication are absent from help and the server was not started.
- **Codex errors, sessions and compression:** no invalid request was sent, so `-32600` is unverified; the scratch store was empty, so no turn, approval, real resume or provider-mismatch fork ran; 1,243 `.zst` files were not opened, so their record schema is unknown.
- **Claude persistence and models:** runtime files appeared despite `--no-session-persistence`, but transcript persistence was not inspected; account values were not read and model contents were not evaluated.
- **Gemini, Cursor, Antigravity:** all absent; their ACP commands and capabilities are unverified.
- **Pi schema:** 166 files exist but none was opened, so layout and record format remain unknown.
- **ACP crate:** version negotiation and cancel semantics were not tested.

## What this changes in the plan

| Section 2 row | Status | Change |
|---|---|---|
| Codex | Confirmed | stdio works; planned methods exist; approval methods and decision values are known; use `--experimental` for the full set; version comes from `userAgent`/`--version`, not initialize capabilities; errors and real resume remain open |
| Claude Code | Changed | Native stream-json works with `--verbose`; `--restricted` exists; permission-mode choices are known; the ACP adapter is absent, so decision 1 and adapter facts stay open |
| OpenCode | Confirmed, partly open | ACP works; `session/list`, `loadSession`, `resume`, `fork`, `close`, `delete` are advertised; permission/cancel were not; `serve` port/auth remain open |
| Gemini CLI | Still open | Absent; unverified |
| Cursor | Still open | Absent; unverified |
| Antigravity | Still open | Absent; unverified |
| Pi | Still open | Store exists (166 files); schema unknown |
| Other ACP agents | Still open | No crate or registry test was run |

Section 4 sizes are confirmed but details changed: Claude 1,427 files, Codex 1,307 (mostly `.zst`, not plain JSONL), OpenCode 4, Pi 166. Codex import must not assume every rollout is readable JSONL. The protocol-handshake part of slice 0 is complete; approvals, resume/fork, cancel, real import and cwd recovery remain.
