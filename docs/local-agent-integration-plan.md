# Local agent integration plan

**Status:** Decisions accepted 2026-12-03 (all recommendations). Done and committed: the slice 0 protocol spikes (`docs/harness-spike-protocols.md`), the slice 1 foundation, the frame codec, the stdio transport, and the Codex app-server adapter (`src-tauri/src/harness/codex.rs`). The adapter is tested only against scripted channels. Not done: supervisor integration, the approval bridge, the Claude adapter, imports, and any live model turn. Decision 1 is open: the Claude ACP adapter is not installed, so it could not be checked, while Claude's native stream-json mode completes a handshake with `--verbose`.

Merges A2 and B2, verified at `improvement`/`f8a2f6a`. Code-settled disagreements are in the body; the remaining one is section 10, decision 1.

## 1. Goal and non-goals

**Goal.** Octran Code drives the coding agents already installed and signed in on the user's machine as first-class Octran tasks. The agent keeps its own engine, sign-in and sandbox; Octran supplies the isolated worktree, live activity, approvals, durable history, review, apply and draft-PR delivery. One conversation survives turns and restarts.

**Non-goals.** No model gateway or resold inference; no credential storage, token refresh or keychain reads; no Octran claude.ai login or pooled rate limits; no automatic multi-account switching; no replay of imported tool calls; no remote execution in v1; no claim of filesystem or network containment where only process containment exists; no injection of Octran's MCP servers into an agent.

**Acceptance.** Codex, Claude Code or OpenCode keeps one conversation across turns and a restart; every harness turn shows its worktree, branch, mode and enforcement state; imports are previewed, labelled, bounded and masked; an agent approval cannot override an Octran denial; a blocked containment policy never starts a process; the UI says "reduced safety", never "enforced".

## 2. Interface per agent

Codex alone gets a native adapter: its app-server is the documented route to thread list, resume/fork and approvals. ACP covers everything else. No shell, `npx` or download-on-first-run; use the installed agent's executable and literal arguments; probe version and capabilities.

| Agent | Chosen interface | Reason | Fallback | Spike still needed |
|---|---|---|---|---|
| **Codex** | `codex app-server` JSON-RPC/stdio: `initialize`/`initialized`, `thread/{start,resume,fork,list}`, `thread/turns/list`, `turn/{start,interrupt}`, `review/start`, `account/read`, `config/read` | First-party thread history, resume/fork, approvals; documented import path | `codex-acp`, then legacy `codex exec` | Schemas/approval values; per-thread sandbox/model; version gate (`0.170.0` labels it `[experimental]`); `-32600` → `thread/fork`; same-provider resume |
| **Claude Code** | ACP via `claude-agent-acp`, subject to decision 1 | One permission/session model; T3-proven; avoids the CLI permission bridge | Native `claude --print --input-format stream-json --output-format stream-json --resume <id>` | Adapter args/version, Node need, `loadSession`/`session/list`, permission shapes, cancel, models; uses installed CLI/sign-in? |
| **OpenCode** | `opencode acp` | Native ACP; no HTTP port/token lifecycle; #19702 is serve-mode | `opencode serve` v2 API | `session/list`/`load`, updates, permission `once`, question, cancel, ordering |
| **Gemini CLI** | `gemini --acp` when installed | Native ACP per brief | Import/reference only | Version/command, `loadSession`, approvals, models; not installed here |
| **Cursor** | `cursor-agent acp` | Native ACP per brief | Import/reference only | Same as Gemini; not installed here |
| **Antigravity** | ACP only if installed `agy` exposes it; else detection/import | T3 lists it, but no verified `agy` ACP command | Reference text | `agy` ACP subcommand, version, capabilities |
| **Pi** | Import only | No verified protocol; `~/.pi` exists | Reference text | Store layout/schema; CLI protocol? |
| **Other ACP agents** | Generic ACP command (executable + literal args, no shell); ACP v2 preview, v1 fallback | Long tail incl. Kiro/Muse/fx if ACP-native; Rust crate `agent-client-protocol` 0.13.x | Reference-only import | Crate API, version negotiation, capability matrix, registry pinning |

## 3. Architecture

### 3.1 Supervisor and process lifetime

Rust only; `tokio`, `serde_json` and `reqwest` exist (`Cargo.toml:26-31`), the ACP crate is new. No Node sidecar: a second runtime/process root. Add `src-tauri/src/harness/` (`mod.rs`, `codex.rs`, `acp.rs`, `import.rs`). `HarnessSupervisor` beside `runs` (`state.rs:24-35`) maps a session to a `HarnessBinding` (instance, protocol, native id, cwd, model, mode, capabilities, last sequence). Add `execution_target`/`harness_binding`/`import_origin` to `AgentSession` with defaults; keep `execution_harness`/`execution_model` (`domain.rs:425-498`). `reserve_run` stays the gate (`state.rs:54-65`); queued follow-ups reuse `:74-93`. One process per active task; four concurrent; idle-reap after ten minutes between turns; kill the tree on drop.

Spawn through `prepare_command` (`containment/mod.rs:381-407`), not `run_program_streaming` (waits for exit, writes stdin once: `tools/process.rs:81-127`). Newline-delimited JSON, request ids, 8 MiB frames, 256 KiB redacted stderr ring, no shell. Shutdown: cancel, five seconds, drop; a Windows job close kills the tree (`containment/windows.rs:374-381`). On crash bindings are marked interrupted; a dead approval is never answered.

### 3.2 Event mapping

Adapters emit a normalised `HarnessEvent` mapped onto existing types (`domain.rs:237-249`, `:698-715`; `agent/mod.rs:19-25`).

| Event | Representation | Rule |
|---|---|---|
| Turn start | `Working` + Progress activity | One per turn |
| Text delta | `stream_chunk` | Coalesce ~100 ms; no per-token persistence |
| Assistant message | One `AgentMessage` | Cap 1 MiB |
| Tool | `AgentActivityKind` + `harness_tool_events` | Native id, kind, path; no invented argv. Activity capped at 250 (`agent/mod.rs:2423-2426`); detail at 2,000 rows/2 MiB per turn |
| Approval / question | `WaitingForPermission` + `pending_harness_approval`; `WaitingForUser` for questions | One pending slot; a question ends the turn if the protocol cannot answer |
| Usage / done | `UsageRecord` with `provider_id = "harness:<id>"`; Completed/Failed/Cancelled | Only when reported; persist before releasing the slot |

Never put foreign tool calls in `AgentMessage.tool_calls`: `prepare_context` replays every non-system message in the last eight turns (`agent/mod.rs:2489-2611`), including `tool_calls` (`domain.rs:756-765`), so a future native provider would receive them. Keep harness messages text-only with `provider_data` origin/harness/native id. Replayed `session/load` history is ingested only on first import; on resume it is discarded and deduped by native ids and last sequence.

### 3.3 Approvals

Code settles approval storage: `resolve_permission` requires `pending_tool_call` (`commands/mod.rs:3412-3421`) and spawns `agent::run` (`:3502-3507`); the UI keys on `pendingToolCall.id` (`App.tsx:669-673`, `:852`; `Conversation.tsx:113-114`). A harness approval has no Octran `ToolCall`, so it needs `pending_harness_approval` (agent kind, wire id, options, categories, `can_always_allow`) and a `resolve_harness_permission` command. Keep `pending_permission` for display; render the card when either field is present; add the IPC command at `ipc.ts:89`.

`assess_harness` derives categories from kind/path/argv/network/MCP, applies the existing outside/credential/privilege rules (`permissions.rs:28-140`), and fingerprints normalised argv, cwd, target, workspace root and task id (`:153-160`). If ACP gives only a title/kind, show a generic request and offer once/task only; never fabricate argv. `can_always_allow` is false for commands, network, outside-root and dangerous (`:132`).

| Mode | Behaviour |
|---|---|
| `Ask` | Most restrictive agent mode; prompt writes/commands/network/outside; auto in-root reads only if policy allows; dangerous always prompts |
| `WorkspaceWrite` | Auto in-root edits; prompt commands/network/outside/dangerous |
| `FullAccess` | Auto in-root edits, commands and network; still deny outside, credentials, privilege escalation, containment denials |

An approval is a grant, not a mode change, and never widens containment. Audit each; restart fails a pending approval. Project-wide grants only for native Codex with stable fingerprints and no `Dangerous`; ACP gets once/task.

### 3.4 Interrupt, cancel, resume and crash recovery

Interrupt stops the turn and keeps the task/process; cancel stops the task, denies pending work, persists `Cancelled` and keeps the native id. Codex uses `turn/interrupt`; ACP uses its cancel notification (name unverified); native Claude would use SIGINT/stdin close. `cancel_session` today only signals a watch channel (`commands/mod.rs:3630-3652`); the supervisor subscribes, sends the protocol cancel, waits five seconds and drops the job.

Resume at turn boundaries only: live process; new process + native load (`thread/resume`, `session/load`, `--resume`); new session + labelled recap of the last eight user requests, capped 48 KiB (`agent/mod.rs:2909-2947`). Tier three says "continued with recap", never "resumed". Native resume requires the recorded cwd to match; a Codex provider mismatch uses `thread/fork`; a model change creates a new session + recap. Branch mismatch fails before spawn (`agent/mod.rs:2819-2824`). Extend `recover_interrupted` (`persistence/mod.rs:1120-1151`), which today resets only `Queued`/`Planning`/`Working`, to both waiting states and dangling approvals; fail them clearly and keep the binding.

## 4. Project and conversation import

| Agent | Store | Method |
|---|---|---|
| Claude Code | `~/.claude/projects/<encoded-path>/<uuid>.jsonl` (~1,400) | Bounded header/footer for cwd/ids; encoding may be lossy |
| Codex | `~/.codex/sessions/YYYY/MM/DD/rollout-*.jsonl` (~1,300) | Bounded records; prefer `thread/list` |
| OpenCode | `~/.local/share/opencode/storage` (4 files) | ACP `session/list`; inspect schema in spike |
| Pi | `~/.pi` (~160) | Layout unknown; import-only spike |
| Gemini, Cursor, Antigravity | No store facts | ACP `session/list` when installed |

Metadata first: header/footer only until selection; show agent, project, activity, size. T3 defaults: Git repos active 30 days with ≥3 conversations pre-selected; added projects, Codex scratch and Downloads excluded; conversations active 30 days imported by default.

Fidelity: **continuable** (same instance/store/original cwd plus `session/list` and `loadSession`/`thread/resume`; native resume, imported copy read-only, replay authoritative, native-id dedupe); **imported conversation** (first user prompt + recent visible user/assistant messages, ≤200 messages/2 MiB; no tool calls/output, reasoning, system/developer messages, attachments or environment; report omissions; mark `provider_data`); **reference text** (existing 48 KiB path, `transcript.rs:19-82`, labelled, non-executable).

Limits: skip malformed/empty, files >4 GiB, >100k records, >32 MiB candidate text; read ≤100 conversations/4 GiB per project pass; stream-parse. Proposed Octran caps: 200 messages/2 MiB per conversation and 50 MiB per project pass. Both cite a 50 MiB cap; none is implemented. `commands/mod.rs:377-382` and `:3054-3059` are the 256-message session cap; `persistence/mod.rs:1591-1592` is the 20-follow-up/256-message queue cap. 50 MiB is new.

Idempotency: `harness_imports` unique on `(source_store, native_id)` plus path hash, size, mtime and first/last record ids; unchanged skip, changed file gets a refresh preview, never silent overwrite; second scan cannot duplicate. Mask on read with `secret_line_numbers`/`line_has_secret` (`context_migration.rs:995-1073`), replace with `[credential removed]` plus count; skip a source whose title/first prompt is a probable credential; never read auth files, keychains or env dumps; repository-relative paths; local only.

Imported tasks never auto-run and carry no approvals, grants, pending calls, MCP trust or write authority. Preview and confirm. If native load is unavailable use recap or reference. If ACP cannot answer a question, show `WaitingForUser` or end the turn; never hang.

## 5. Accounts and authentication

Octran never handles agent credentials: no token-file/keychain reads, no values in SQLite/logs, no refresh proxy. Credentials stay in the agent's store. Detection is PATH (`harnesses.rs:48-71`) plus a version and capability probe.

If not signed in, offer setup. The user terminal is one-shot and non-interactive (stdin null, 120 seconds; `commands/mod.rs:1506-1605`), so use it only for non-interactive login commands; otherwise open an OS terminal. Label it "runs as you, outside containment"; Octran never sees the result. Exact login commands are unverified.

Anthropic's policy, verbatim:

> Unless previously approved, Anthropic does not allow third party developers to offer claude.ai login or rate limits for their products, including agents built on the Claude Agent SDK. Use the API key authentication methods described in the Quickstart instead.

So: no Octran claude.ai sign-in or pooled/resold limits; no automatic switcher; the Claude harness is off by default behind a vendor-terms notice and kill switch; seek written clarification before default-on; Octran's native Anthropic provider remains API-key based. T3's use of an already-signed-in CLI is its position, not a legal assurance. The legal reading is unverified.

One active instance per agent in v1, no switcher. Later named instances may use a verified vendor config directory; Octran passes the path and never reads it; a separate OS user is the fallback. No key field in v1; if added, env-var names only, values in the OS environment or agent store via `env.inherit(keys)`. Auth failure shows the vendor error and a setup action; no silent fallback.

## 6. Features beyond T3 Code

**Must**

1. **Agent picker and binding.** Readiness, version, protocol, model, mode and branch; extend `HarnessStatus` (`harnesses.rs:34-46`).
2. **Worktree-owned task with review, apply and draft PR.** Creation (`commands/mod.rs:2556-2607`), diff (`:3546-3574`), apply (`review.rs:566`), draft PR (`commands/mod.rs:2281`; `git/worktree.rs:752`). A turn with changes must yield a reviewable diff.
3. **Approval relay and capability panel.** Cards, mode, `Reduced safety`/`Blocked`, agent-reported vs assessed capabilities; approvals are advisory, never "Enforced".
4. **Crash-safe resume and provider fallback.** Native or labelled recap; fall back to Octran's native provider from the transcript; never silently.
5. **Inspectable import.** Preview, provenance, masking, limits, idempotency.
6. **Inbox and queued follow-ups.** `TaskInbox.tsx`, `queue_follow_up` (`commands/mod.rs:3205`), run queue (`state.rs:74-93`).

**Should**

7. **Comparison lane.** One prompt, two agents/worktrees, side-by-side diffs, apply one; reuse linked child tasks (`domain.rs:433-434`; `commands/mod.rs:2488-2517`).
8. **Scheduled runs with preflight.** Extend `scheduler.rs:32-81`; check executable, adapter, sign-in and containment; record skips; review before apply.
9. **Plan handoff.** `plans.rs:202-216`; fresh task, permissions, worktree.
10. **Child tasks across agents.** Own worktree, budget, cancellation, reviewable diff.
11. **Effective context.** Compare Octran's snapshot (`commands/mod.rs:1006-1038`) with the agent's config; show divergence, never rewrite.

**Could:** usage/model discovery when reported; Jev advisories over activity/diffs; terminal and preview reuse; turn-boundary handoff with a capped recap; a curated ACP registry with pinned hashes and no silent auto-install.

## 7. Containment interplay

**Hard gate.** Only an opted-in Windows project with the machine switch on resolves to `ReducedSafety`; everything else is `Blocked` (`containment/mod.rs:348-364`), and `prepare_command` errors (`:381-407`). No bypass. Ship Windows-first; Linux waits for Phase 5 slices 4-5; macOS stays blocked.

**Today is process-only.** The Windows job enforces process count, memory and kill-on-close, with a 64-process/2 GiB default (`containment/mod.rs:787-797`; `windows.rs:132-135`); it does not enforce filesystem or network. Under reduced safety the agent can read `~/.claude`, `~/.codex` and OpenCode storage; disclose that. Approvals are not containment.

**Proposed `Harness` profile.** 256 processes and 8 GiB, selected per harness task, with a visible override and warning; 64/2 stays for native tool commands. An agent plus a language server, tests and a build can exceed 64 processes or 2 GiB. D6 chose 64/2 with a task-level raise; this adds a named harness profile and changes the default envelope for one task class, so it needs approval (decision 3). Keep D6 for everything else. Do not apply the 300-second wall clock (`containment/mod.rs:792`, data only) to harness turns; keep the 30-minute harness timer (`agent/mod.rs:2852`).

**Two layers.** The job bounds the process tree and memory only; the agent's own sandbox and modes remain. Never disable them; pass the closest mode. Under `FullAccess`, auto-answering removes the agent's guardrail; Octran still has no filesystem boundary.

**State directories and network.** Future enforcement needs a directory-scoped `agent.state`; `external.read`/`external.write` are file-scoped (`docs/phase5-containment-design.md:38`). Never grant `$HOME`/`%APPDATA%` wholesale. Network is task-wide (`:36`), so harness tasks use `EditWithNetwork` (`agent/mod.rs:2825-2829`).

**MCP and invalidation.** Do not inject Octran's MCP servers; the agent's own config and trust model stay authoritative. Crash: kill-on-close. Opt-out or kill switch: refuse new turns and stop live agents. Task end: drop the process. Say "Reduced safety", never "Enforced".

## 8. Migration from the current one-shot adapters

Keep detection, `HarnessId`, `task_command` and `run_task_harness` working as legacy for one release (`harnesses.rs:16-213`; `commands/mod.rs:313-421`). No silent fallback; label the old path "External tool (legacy)".

Add `src-tauri/src/harness/`; `harnesses.rs` becomes detection plus capability metadata. Schema: add `harness_bindings`, `harness_imports` and `harness_tool_events` (optionally `agent_instances`); bump `user_version` 19 to 20 (`persistence/mod.rs:422`); test an old DB. Sessions are JSON blobs (`:1515-1561`); keep rows bounded. Add `ExecutionTarget`, `HarnessBinding`, `ImportOrigin` and `pending_harness_approval` with serde defaults (`domain.rs:425-498`).

`create_session` requires a provider and model today (`commands/mod.rs:2520-2529`); for harness tasks validate the instance and the agent-reported model instead. `send_message` routes by binding to the supervisor, not `agent::run` (`:3104`); `run_task_harness` becomes a compatibility binder. `reserve_run` stays the gate (`state.rs:54-65`). Replace `validate_task_permissions` for harness tasks (`harnesses.rs:106-137` currently requires Codex `FullAccess`) with agent mode, isolated worktree, ready instance and containment not `Blocked`; keep the legacy validation for legacy runs. Old tasks have no binding and are legacy; their first harness turn is a recap. Remove legacy after one stable release.

## 9. Implementation slices

Spikes first; each slice commits alone.

| # | Slice | Tests and verification |
|---|---|---|
| 0 | **Spikes, no product code.** Prove Codex app-server and ACP handshakes, events, approvals, cancel/resume and version gates on the installed agents; inspect each import store with synthetic or sanitised records; confirm cwd recovery. Write `docs/harness-spike-*.md` | Fixtures parse; no real prompt text or personal data; open questions listed |
| 1 | **Foundation.** `HarnessEvent`, `HarnessAdapter`, supervisor skeleton, binding/import/tool-event tables, `pending_harness_approval`, `Harness` 256/8 profile plus override, feature flag | Serde, old-DB migration, one active turn, blocked/reduced matrix, no capability widening |
| 2 | **Interactive transport.** NDJSON/JSON-RPC over `PreparedCommand`, request ids, 8 MiB frames, stdin writer, stdout reader, stderr ring, cancel, four-task cap, idle reaper, kill tree | Fake agent; malformed/oversized frame, EOF, disconnect, cancel, blocked spawn, tree death on drop |
| 3 | **Codex adapter.** Handshake, start/resume/fork/list, turns/list, turn/start/interrupt, approvals, account/config read, version probe, mismatch fork, explicit legacy fallback | Fake JSON-RPC server (`-32600`, missing method, EOF), fixtures; manual Windows run |
| 4 | **ACP adapter and OpenCode.** Handshake v2→v1, session/new/load/list, prompt, updates, permissions, cancel | Fake ACP agent, missing capability, malformed/oversized frame, disconnect, cancel tree; manual OpenCode turn/edit/approval/resume |
| 5 | **Claude via ACP or native (decision 1).** Detection, adapter arguments/version, auth-failure UX, models, terms notice and kill switch, load/resume or recap | Fixtures plus manual sign-in and resume |
| 6 | **Approval bridge and UI.** `resolve_harness_permission`, mode mapping, once/task grants, cards, picker, live activity, resume/fallback badge, honest labels | Every mode and resolution, unknown request, timeout, restart failure; component fixtures and desktop flow |
| 7 | **Import discovery and structured import.** Four stores, metadata scan, T3 preselection and excludes, parsers, caps, masking, provenance, idempotency | Synthetic stores, duplicate scan, changed file, malformed/empty/oversized/symlink/4 GiB/100k, secrets, 200-message cap |
| 8 | **Native continuation.** `session/list`/`loadSession`/`thread/resume`, remote-id mapping, cwd rule, resume versus recap, replay once | Capability mismatch, missing cwd, replay dedupe, continuation labels |
| 9 | **Feature pairings.** Review/PR invariant, inbox/queue, comparison lane, scheduled preflight, plan handoff, effective context, child tasks | One commit per feature with its existing tests |
| 10 | **Docs, guards and rollout.** Spawn inventory, protocol/version matrix, blocked copy, privacy note, legacy label, default-on decision | Spawn-guard test (`containment/mod.rs:1357-1387`); Rust, clippy, format, typecheck, ESLint, Vitest; manual checklist |

## 10. Decisions for the user

**Accepted 2026-12-03, all recommendations:**

1. Claude: ACP through `claude-agent-acp`. The slice 0 spike can still reverse this.
2. Claude off by default, behind a vendor-terms notice and a kill switch.
3. A named harness profile of 256 processes and 8 GiB for agent turns; D6 stays at 64 processes and 2 GiB for native tools.
4. Imports: 200 messages and 2 MiB per conversation, and a 50 MiB cap per project pass (new; not yet implemented).
5. Worktree resume: recap or reference. Native resume in the original folder stays an explicit option for later.
6. Imported conversations continue natively only when instance, store, folder and capability all match; otherwise from a recap.
7. ACP approvals: once or for the task only. No project-wide grants in v1.
8. Accounts: one active instance per agent. No switcher and no key field.
9. Platform: a Windows-only alpha behind the reduced-safety opt-in.

**Options as written:**

1. **Claude interface.** (a) ACP via `claude-agent-acp`; (b) native CLI stream-json. **Recommend (a):** one permission/session model, T3-proven; native CLI fallback. **Tradeoff:** extra adapter, possibly Node, unverified; the spike may reverse it.
2. **Claude default.** (a) Off with a vendor-terms notice and kill switch; (b) on with the same notice. **Recommend (a)** until Anthropic clarifies. **Tradeoff:** less convenient; no full "bring your own subscription" at launch.
3. **Harness limits.** (a) Named `Harness` 256/8 GiB with a visible override; (b) keep D6's 64/2 and raise per task. **Recommend (a),** keeping D6 for native tools. **Tradeoff:** weaker fork-bomb and memory guarantees.
4. **Import fidelity.** (a) 200 messages/2 MiB per conversation and 50 MiB per project pass; (b) higher. **Recommend (a).** **Tradeoff:** middle turns, tool output and attachments lost.
5. **Worktree resume.** (a) Recap/reference; (b) native resume in the original folder as an explicit Direct task; (c) wait for a cwd-remap spike. **Recommend (a), offering (b).** **Tradeoff:** less continuity or less isolation.
6. **Imported continuation.** (a) Native only with the same instance, store, cwd and capability, else recap; (b) reference only. **Recommend (a).** **Tradeoff:** imported tasks can write immediately; native resumes may drift.
7. **ACP grants.** (a) Once/task only; (b) project-wide on a stable fingerprint. **Recommend (a);** native Codex may use project grants. **Tradeoff:** repetitive prompts.
8. **Accounts.** (a) One active instance, no switcher or key field; (b) named instances and config directories in v1. **Recommend (a).** **Tradeoff:** less convenient than T3.
9. **Platform.** (a) Windows-only alpha behind the reduced-safety opt-in; (b) wait for Linux and Phase 5. **Recommend (a).** **Tradeoff:** Linux and macOS wait; reduced safety is not a sandbox.

## 11. Verified facts and unverified claims

**Verified in this checkout at `f8a2f6a`**

- Detection covers five commands but only Codex and Claude execute (`harnesses.rs:16-32`); `task_command` fixes `codex exec`/`claude -p` (`:148-213`). One-shot per turn; follow-ups use 8 user messages/48 KiB (`agent/mod.rs:2724-2947`); 30-minute and 1 MiB caps (`:2852-2854`); final text only (`harnesses.rs:215-237`).
- `prepare_context` replays all non-system messages in the last eight turns (`agent/mod.rs:2489-2611`), including `AgentMessage.tool_calls` (`domain.rs:756-765`), so foreign tool calls must not enter messages.
- `resolve_permission` requires `pending_tool_call` (`commands/mod.rs:3412-3421`) and spawns `agent::run` (`:3502-3507`); the UI keys on `pendingToolCall.id` (`App.tsx:669-673`, `:852`; `Conversation.tsx:113-114`; `ipc.ts:89`).
- Session cap 256 messages (`commands/mod.rs:377-382`, `:3054-3059`; `persistence/mod.rs:1651-1656`); queue cap 20 follow-ups (`:1591-1592`). Schema 19 (`:422`); sessions are one JSON blob (`:1515-1561`); `recover_interrupted` resets only `Queued`/`Planning`/`Working` (`:1120-1151`).
- Containment: opted-in Windows reduced safety is the only runnable state (`containment/mod.rs:348-364`); `prepare_command` refuses otherwise (`:381-407`); default 64/2 GiB with a 300-second wall clock that is data only (`:787-797`); job close kills (`windows.rs:374-381`); harness runs use `EditWithNetwork` (`agent/mod.rs:2825-2829`).
- Existing: worktrees, review/apply, draft PR, inbox/queue, scheduler, plan handoff, effective context, 48 KiB transcripts, masking (`commands/mod.rs:2556-2607`, `:2281`, `:3205`; `review.rs:566`; `plans.rs:202-216`; `transcript.rs:19-82`; `context_migration.rs:995-1073`); Rust deps `Cargo.toml:26-31`.
- No 50 MiB project-import cap is implemented; the citations both proposals used resolve to the session/queue caps above.
- Phase 6 is in progress (`migration-readiness-roadmap.md:134-148`, `:196`); its Phase 5 row (`:195`) contradicts `phase5-containment-design.md:3` and the code.

**Verified from the brief (orchestrator, 2026-12-03)**

- T3 Code drives provider CLIs/agents and is not a harness; import defaults, limits and ACP behaviour are as quoted. Codex app-server methods and `-32600`; Claude SDK/CLI and the Anthropic quote; OpenCode `serve`/`acp` and #19702; ACP `session/load`/`list` and the Rust crate; installed versions and store counts.

**Unverified**

- Exact Codex app-server schemas, approval values, per-thread sandbox/model options, resume across providers.
- `codex-acp` and `claude-agent-acp` executables, arguments, versions, Node/runtime needs, capabilities, `loadSession`/`session/list`.
- Claude stream-json control/permission shapes, multi-turn stdin, interrupt, and whether `--restricted` exists on `2.1.328` (the adapter passes it, `harnesses.rs:182`).
- OpenCode ACP cancel/question; `serve` auth/port. ACP crate API/version negotiation/cancel method; Gemini/Cursor/Antigravity ACP commands; Pi store schema.
- JSONL schemas/project-path recovery; cwd remapping; per-agent config directories.
- Whether 256/8 GiB suffices; the legal reading of Anthropic's policy; T3's UI beyond the brief; setup login commands; the Phase 5 status row. The 50 MiB/200-message limits are proposals, not measured requirements.
