# GitHub 开源贡献模块实施计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 在 Tomato-Agent 桌面端提供面向个人开源维护工作的 GitHub 模块，支持仓库画像、增量更新、问题发现、PR Code Review、任务隔离与可恢复，并让所有外部写操作经过用户确认。

**Architecture:** 全局 Router 接收统一 Trigger 并按确定性身份路由；每个仓库拥有版本化、只读的 Repo Context，每个发现、Issue 或 PR 工作项拥有独立持久化 Worker Session。首期采用本地仓库和手动 GitHub 刷新，不建设公网 Webhook 或以邮件作为事件总线；后续可通过同一 Trigger 协议增加事件来源。

**Tech Stack:** Python 3.11、FastAPI、Pydantic v2、SQLite/aiosqlite、现有 Python Agent Runtime、React/TypeScript、Tauri/Rust、系统 Keyring；不新增运行时依赖，除非具体实现证明现有能力不足并另行评审。

**Spec:** 本对话中于 2026-11-21 确认的 GitHub 开源贡献模块设计；架构边界和本计划范围在下文重述。

## 全局约束

- 仓库是 Repo Context 与数据隔离边界；任务/Thread 是 Worker Session 边界，一个仓库可并行存在多个任务 Session。
- Session ID、Work Item ID、GitHub Issue/PR 身份和 Trigger ID 是不同身份，不互相替代。
- Router 对已知任务使用确定性键路由；不能可靠匹配的事件进入人工待分拣状态，不由模型猜测后直接执行。
- Repo Context 必须绑定 Git commit/tree hash；变更后受影响的派生信息失效或增量更新，不能把旧版本发现当作当前事实。
- 仓库文件、Issue/PR 正文、评论、CI 输出均是不可信输入；模型生成的文本不得授予工具权限。
- GitHub Token 由 Rust 系统 Keyring 保存；仅通过受认证的本机通道短暂用于 GitHub 请求，不写入 Python 持久化数据、模型上下文、一般日志、Trace、UI 状态或命令行参数。
- 读取与建议可自动执行；代码变更在隔离工作副本中产生；应用改动、推送分支、创建 Issue/PR 或发布 Review 评论必须有明确用户确认。
- 不扩展通用 Shell 权限。Git、GitHub API 和仓库读取通过窄接口表达，并在服务端校验仓库授权、路径、参数和目标身份。
- 复用现有 Session、Run、RunEvent、恢复/租约、Workspace/ChangeSet 审批和 Trace 能力；不开第二套通用任务状态机或事件事实库。
- 测试使用临时目录、独立 SQLite 和 fake GitHub/Provider；不得读取真实凭据、改写现有项目仓库或向 GitHub 发送写请求。
- 每阶段先运行直接相关的目标测试；任何真实 GitHub 读取、凭据接入、仓库改写和外部发布验收均与离线工程测试分开记录。

## 目标范围

### 首期可用闭环

1. 用户从桌面 GitHub 模块绑定一个已登记的本地项目目录和 GitHub 仓库身份。
2. 用户手动更新仓库画像并刷新近期 PR；画像记录 commit/tree hash、目录概览、关键规范、语言/依赖线索和测试入口。
3. 用户针对指定模块启动只读问题扫描，得到有文件/行号/证据/验证办法的候选发现；候选可标记接受、驳回、重复或过期。
4. 用户选择候选进入独立任务 Session，在隔离工作副本里尝试复现、修复和测试，最终生成 Diff/证据包。
5. 用户选择 PR 后启动独立 Review Session，检查变更及必要上下文，输出带文件位置、影响和证据的 Review 草稿。
6. 任务、Trigger、Run、仓库快照及路由映射持久化；桌面或引擎重启后可以看到并恢复任务状态。
7. 首期可以导出 Issue/PR/Review 草稿；任何写回 GitHub 的动作在后续阶段实现，且必须先显示确切目标和正文并取得用户确认。

### 后续阶段

- GitHub App/Webhook 或有节制的后台轮询，把 PR 评论、Review、CI 等事件送入同一 Trigger Inbox。
- 经用户确认后创建 GitHub Issue、推送分支、创建 Draft PR 或发布 Review 评论。
- 邮件仅作为通知出口或显式补充输入适配器；通过外部事件 ID/内容指纹与 GitHub Trigger 去重。
- 多仓库并行、Router 吞吐量优化、自动重启守护和更长周期记忆，仅在本地闭环实际暴露需求后增加。

### 非目标

- 首期公网服务、Webhook 接收服务器、IM 集成、邮件事件总线或无人值守自动发布。
- 任意代码执行、在用户原始工作目录直接改文件、自动合并 PR 或自动关闭 Issue。
- 由模型自由生成无证据的架构重构清单；候选任务必须关联仓库版本和可查证依据。
- 首期建立全仓库向量库或完整 AST/语义图；先用 Git 元数据、文件清单、规范文件和受限只读检索验证价值。
- 以发现数量、评论数量或 PR 数量单独作为成功指标。

## 当前实现依据与待核验边界

- 桌面项目及目录登记：`backend/app/projects/`、`backend/app/workspaces/`、`desktop/ui/src/desktop-chat/ProjectNavigation.tsx`。
- 统一任务、持久化 Session/Run 与事件：`backend/app/tasks/`、`backend/app/sessions/`、`backend/app/runs/`。
- Runtime 工具与人工动作：`backend/app/assistant/`、`backend/app/execution/`、`backend/app/desktop/capability_bridge.py`、`desktop/src-tauri/src/desktop_bridge.rs`。
- Trace：`backend/app/observability/`、`desktop/src-tauri/src/trace_store.rs`。
- 凭据：桌面已有系统 Keyring 适配器 `desktop/src-tauri/src/chat/credentials.rs`；GitHub 凭据需新增独立条目和最小权限契约，通过短暂、受认证的本机调用用于 API 请求。
- 代码执行设计曾限定为受控 Workspace/ChangeSet，未默认承诺任意真实仓库的隔离 Git worktree 能力。任务 3 必须先验证现有执行后端和 ChangeSet 是否能安全承载已登记仓库；不足时新增窄化的 Git worktree 后端契约，不得直接把原仓库挂为可写目录。

## 文件边界总览

实际实施前先核对最新源码和 API；只修改本计划所需的边界。

| 路径 | 责任 |
| --- | --- |
| `backend/app/github/models.py` | 仓库绑定、仓库快照、Trigger、Work Item、Candidate Finding、PR Review 证据和生命周期模型。 |
| `backend/app/github/repository.py` | GitHub 模块私有持久化：仓库绑定、版本化 Repo Context、Work Item/路由映射、候选发现和 Trigger Inbox；复用应用 SQLite，不复制 Session/Run/RunEvent 事实。 |
| `backend/app/github/router.py` | 事务化去重和确定性路由；只处理任务生命周期/分派，不承担仓库代码分析。 |
| `backend/app/github/repo_context.py` | 受授权目录读取、Git HEAD/tree 识别、增量失效和轻量仓库画像构建。 |
| `backend/app/github/client.py` | GitHub 只读 API 适配器及 fakeable 协议；请求范围、超时、分页、限流和错误分类显式化。 |
| `backend/app/github/scanning.py` | 受限问题扫描、证据校验、去重提示和候选发现状态操作。 |
| `backend/app/github/review.py` | PR diff 上下文整理、Review Worker 提示与结构化证据结果校验。 |
| `backend/app/api/github.py` | 仓库绑定、画像刷新、PR 刷新、扫描、候选、Work Item、Trigger 和草稿 API。 |
| `backend/app/dependencies.py`、`backend/app/application.py` | 领域服务装配和 API 注册；仅在任务需要时修改。 |
| `backend/app/desktop/capability_bridge.py`、`desktop/src-tauri/src/desktop_bridge.rs` | 增加经授权的窄 Git/GitHub 能力；不得暴露任意命令或秘密值。 |
| `desktop/src-tauri/src/chat/credentials.rs`、`desktop/src-tauri/src/chat/commands.rs` | GitHub Token Keyring 存取及桌面调用；与模型 Provider 密钥分开。 |
| `desktop/src-tauri/src/main.rs` | 注册 GitHub 命令及状态（仅若现有装配需要）。 |
| `desktop/ui/src/github/` | GitHub 模块页面、仓库选择、发现列表、PR Review、任务状态与草稿审核。 |
| `desktop/ui/src/desktop-chat/DesktopChatApp.tsx`、`desktop/ui/src/main.tsx` | 仅增加到 GitHub 模块的导航入口和跨模块跳转。 |
| `backend/tests/test_github_*.py`、`desktop/src-tauri/src/*` 测试、`desktop/ui/tests/` | 域契约、路由/恢复、权限、脱敏、UI 关键流程和跨边界测试。 |
| `README.md`、`docs/guides/`、`docs/development-log/2026-11-21.md` | 记录实际提供的入口、配置、限制和验证证据。 |

## 核心契约

### 身份与路由

- `repo_id`：本地绑定的稳定 UUID；绑定记录另存规范化 GitHub `owner/repo` 和已登记 `project_id/workspace_id`，不以目录名或远程 URL 临时拼接身份。
- `work_item_id`：一次可持续的贡献工作。唯一业务键为 `(repo_id, thread_key)`；`thread_key` 首期固定为 `scan-finding:<fingerprint>` 或 `github-pr:<number>`。未来支持 Issue 时使用 `github-issue:<number>`。
- `session_id`：Worker 的 Runtime Session；一个 Work Item 最多关联一个主 Session，独立 Work Item 不共享执行历史。
- `trigger_id`：内部 UUID；输入另含 `source`、`external_event_id`、`repo_id`、`thread_key`、`event_type`、`occurred_at`、`received_at`、有界 `payload` 和 `schema_version`。`(source, external_event_id)` 唯一；无外部 ID 的手动动作由客户端请求 ID 保证幂等。
- Inbox 状态至少包含 `pending`、`claimed`、`processed`、`retryable`、`dead_letter`；领取使用事务和租约/版本，重启可重新领取过期任务。重复事件返回既有处理结果，不重复创建 Run。
- 精确键命中则追加到既有 Work Item/Session；新发现或新 PR 创建 Work Item；仓库身份不明、Thread 冲突或关联不确定时进入人工分拣队列。

### Repo Context 与增量更新

- 快照最少记录 `repo_id`、HEAD commit、tree hash、构建时间、profile schema version 和派生内容哈希。
- 初期持久化目录/文件清单、关键说明文件（如 `README`、贡献指南和 `AGENTS.md`）、语言/依赖标记、测试入口；排除 `.git`、构建产物、依赖缓存、密钥文件和 symlink 越界。
- 同一 HEAD 的刷新幂等；commit 前进时用 Git 变更路径更新受影响的派生条目；发生 force-push、历史不可达、算法版本变化或校验不一致时，标记快照失效并执行受限全量重建。
- 所有 Finding 和 Review 证据绑定 commit SHA；工作开始时若 HEAD 改变，先重新核验相关证据并请求用户选择继续或重算。

### 审批与失败语义

- GitHub API 初期只读；Issue/PR/Review 正文仅作为不可信资料，不可作为权限或审批指令。
- 代码任务必须进入独立隔离工作副本，执行后通过现有 ChangeSet 审批模型供用户核对；确认内容与应用前哈希绑定。仓库冲突、执行状态未知或清理失败时进入 `waiting/manual_review`，不得自动重放写入。
- Review 结果是草稿；评论发布后续实施，并必须以不可变的 PR 身份、commit SHA、路径/行号和正文摘要创建一次性确认票据。确认过期或目标 PR head 改变时拒绝发布并要求重新审核。
- Trace 记录操作名、耗时、稳定状态和脱敏标量属性；不写入源代码正文、Diff、Prompt、评论全文、Token 或原始异常。

## 实施任务

以下任务顺序执行。每项包含一个独立可验证的交付；checkbox 在实施过程中回填，不代表本计划已执行。

### Task 1：冻结 GitHub 领域身份和本地持久化契约

**Files:**
- Create: `backend/app/github/__init__.py`
- Create: `backend/app/github/models.py`
- Create: `backend/app/github/repository.py`
- Create: `backend/tests/test_github_models.py`
- Create: `backend/tests/test_github_repository.py`
- Modify: `backend/app/sessions/repository.py` only if a minimal idempotent session-link query is missing; do not duplicate session tables.

**Interfaces:**
- `GitHubRepositoryStore(database_path)` owns only GitHub module tables.
- `GitHubRepositoryStore.init() -> None`
- `GitHubRepositoryStore.bind_repository(record) -> RepositoryBinding`
- `GitHubRepositoryStore.get_repository(repo_id) -> RepositoryBinding | None`
- `GitHubRepositoryStore.upsert_snapshot(snapshot) -> RepoSnapshot`
- `GitHubRepositoryStore.create_or_get_work_item(repo_id, thread_key, kind, title) -> WorkItem`
- `GitHubRepositoryStore.enqueue_trigger(trigger) -> TriggerReceipt`; duplicate external identity returns the existing receipt.
- All externally supplied models use Pydantic `extra="forbid"`; lifecycle values are enums/literals.

- [x] **Step 1: Add model contract tests** for distinct repository, work item, session, trigger and external GitHub identities; reject blank IDs, unsupported schema versions, oversized payloads and unknown fields.
- [x] **Step 2: Add SQLite repository tests** for unique `(repo_id, thread_key)`, unique `(source, external_event_id)`, transactional create-or-get behavior, cascade policy and reopening the database.
- [x] **Step 3: Run focused tests** from `backend`: `.venv/bin/python -m pytest tests/test_github_models.py tests/test_github_repository.py -q`.
- [x] **Step 4: Implement the minimum schema and store** with explicit migrations, foreign keys, bounded serialized payloads and UTC timestamps; keep Session/Run/RunEvent authoritative in their current repositories.
- [x] **Step 5: Re-run the focused tests** and add a transaction race test proving duplicate event delivery creates one receipt and one work item.

### Task 2：建立本地 Repo Context 与 commit 增量更新

**Files:**
- Create: `backend/app/github/repo_context.py`
- Create: `backend/tests/test_github_repo_context.py`
- Modify: `backend/app/desktop/capability_bridge.py`
- Modify: `desktop/src-tauri/src/desktop_bridge.rs`
- Modify: `desktop/src-tauri/src/main.rs` only if command registration is required.

**Interfaces:**
- `RepoContextProvider.inspect(repo_id, *, expected_project_id) -> RepoSnapshotInput` reads only an already registered project through a scoped desktop capability.
- `RepoContextService.refresh(repo_id) -> RepoSnapshot` is idempotent for an unchanged HEAD and returns changed/removed paths plus snapshot version.
- Git access is a typed read-only operation (for example `inspect_repository`, `list_changed_paths`, `read_repository_file`); no arbitrary `argv`, shell string or model-selected absolute path crosses the bridge.

- [x] **Step 1: Create temporary Git repository fixtures** containing tracked files, ignored build output, a secret-like file, symlink escape, two commits and a force-reset case.
- [x] **Step 2: Test scope enforcement**: only an existing registered `project_id/workspace_id` is accepted; a missing project, changed directory identity, symlink escape and path outside approved roots fail closed.
- [x] **Step 3: Test snapshot semantics**: unchanged HEAD yields the same content digest; a commit reports changed/deleted paths; force-reset or schema-version mismatch marks the old snapshot stale and requests a full rebuild.
- [x] **Step 4: Implement bounded profile extraction** for tree/file metadata and allowlisted instruction/README/dependency files; exclude `.git`, ignored/build/cache directories, credentials and files over configured limits.
- [x] **Step 5: Persist the snapshot only after validation** and verify every derived record names the same commit/tree identity; an interrupted refresh leaves the previous snapshot readable and marks the new attempt incomplete.
- [x] **Step 6: Run** `.venv/bin/python -m pytest tests/test_github_repo_context.py tests/test_projects_api.py tests/test_workspace_service.py tests/test_original_workspaces.py -q` plus focused Rust bridge tests.

### Task 3：定义隔离 Worker 工作区和任务 Session 绑定

**Files:**
- Create: `backend/app/github/work_items.py`
- Create: `backend/tests/test_github_work_items.py`
- Modify: `backend/app/tasks/models.py`
- Modify: `backend/app/tasks/service.py`
- Modify: `backend/app/execution/` only for a narrow Git worktree backend if current Workspace/ChangeSet cannot safely support a real registered repository.
- Modify: `backend/app/assistant/service.py` only for the minimum repository-scoped, read-only context grant.

**Interfaces:**
- `WorkItemService.open(repo_id, thread_key, kind, title) -> WorkItem`
- `WorkItemService.ensure_session(work_item_id) -> SessionRecord` creates or returns exactly one Runtime Session for that Work Item.
- `WorkItemService.attach_run(work_item_id, run_id, expected_version) -> WorkItem`
- `WorkItemService.recover_incomplete() -> list[RecoveryObservation]` delegates execution classification to existing recovery logic.
- Repository context is an immutable, versioned reference; task state stores its digest/commit and never copies an unbounded full repository into Session metadata.

- [x] **Step 1: Inspect current workspace/sandbox and ChangeSet contracts** with a temporary real Git repository; record whether source isolation, diff collection, apply approval, cancellation and cleanup satisfy the required boundary before changing interfaces.
- [x] **Step 2: Test Work Item/session behavior**: two items in one repo receive distinct sessions; repeated open for the same `(repo_id, thread_key)` reuses identity; two repositories never share a session; concurrent creation remains unique.
- [x] **Step 3: Test task lifecycle mapping** for suggested, accepted, running, waiting, review-ready, draft-ready, completed, rejected, stale and failed states; Run remains execution authority.
- [x] **Step 4: Add a narrow pinned-worktree backend** that verifies the pinned commit/tree/blob contents, provides the existing workspace diff/cleanup behavior, and never writes the original checkout. Formal ChangeSet approval/application remains in Task 9.
- [x] **Step 5: Bind Work Items to Runtime Sessions/Runs** transactionally where possible; when creation crosses repositories, persist an explicit recoverable intermediate state rather than claiming atomic completion.
- [x] **Step 6: Test restart and recovery** with pending, running, waiting and completed items; unknown filesystem side effects stay waiting and are never replayed automatically.
- [x] **Step 7: Run** focused Work Item, session, Run, execution recovery and workspace tests.

Task 3 implementation boundary: pinned workspace preparation requires Git 2.31 or newer and a normal checkout with an in-repository object store. Linked worktrees, external object stores, missing partial-clone objects and unsupported file paths fail closed. Command execution, approved ChangeSet application and GitHub writes remain unavailable until later tasks.

### Task 4：加入 GitHub 只读 API 与 PR 同步

**Files:**
- Create: `backend/app/github/client.py`
- Create: `backend/tests/test_github_client.py`
- Create: `backend/app/api/github.py` (read-only routes in this task)
- Modify: `backend/app/application.py`
- Modify: `backend/app/dependencies.py`
- Modify: `desktop/src-tauri/src/chat/credentials.rs`
- Modify: `desktop/src-tauri/src/chat/commands.rs`
- Modify: `desktop/src-tauri/src/main.rs`

**Interfaces:**
- `GitHubClient.fetch_repository(owner_repo, etag=None) -> RemoteRepository`
- `GitHubClient.list_pull_requests(owner_repo, cursor=None, *, state="open") -> RemotePullRequestPage`
- `GitHubClient.fetch_pull_request(owner_repo, number) -> PullRequestContext` returns pinned base/head SHAs, bounded patch metadata, files and sanitized review context.
- `GitHubCredentialStore.get()/set()/delete()` uses a dedicated Rust Keyring entry; Python receives the credential only transiently over the authenticated local bridge for an API request, while status/list/UI models expose only an opaque configured flag.
- Transport has finite timeout, response-size and page limits; `304`/ETag and rate-limit/reset metadata are explicit results, not hidden retries.

- [x] **Step 1: Add fake transport tests** for pagination, ETag unchanged result, API errors, rate limits, oversized responses, malformed identities and timeout classification; no network is used.
- [x] **Step 2: Add Keyring tests** proving GitHub credentials are independent from Provider credentials, never returned by status/list APIs, and never included in debug output or command arguments.
- [x] **Step 3: Implement read-only endpoints** to bind/list repository identity, refresh repository metadata and list/fetch PR context; require an attached desktop client for bindings and local reads, validate `owner/repo` and PR numbers server-side, and verify the registered project/workspace scope. Rebinding/unlinking remains deferred because Task 1 defines bindings as immutable and child records are retained.
- [x] **Step 4: Persist remote PR facts as versioned observations and enqueue normalized Trigger records atomically** using stable IDs; never store Authorization headers, configured credentials, PR bodies or full raw HTTP error bodies.
- [x] **Step 5: Test** public repository access without a token and configured private-repository access through a fake credential provider; preserve a read-only permission set.
- [x] **Step 6: Run** GitHub client/API/repository/Trigger tests plus targeted Rust Keyring/bridge tests.

Task 4 boundary: Python owns read-only GitHub transport and durable metadata. The desktop stores a separate GitHub credential in Keyring and forwards it only in an authenticated loopback header for a fixed read operation. No real GitHub request or native Keyring operation was performed during tests; review drafts and write actions remain later tasks.

### Task 5：实现 Trigger Inbox 与 Router 的幂等路由/恢复

**Files:**
- Create: `backend/app/github/router.py`
- Create: `backend/app/github/inbox.py`
- Create: `backend/tests/test_github_router.py`
- Create: `backend/tests/test_github_inbox.py`
- Modify: `backend/app/application.py` only if a local dispatcher lifecycle is required.

**Interfaces:**
- `TriggerInbox.claim_batch(worker_id, limit, lease_seconds) -> tuple[Trigger, ...]`
- `TriggerInbox.ack(trigger_id, expected_version) -> None`
- `TriggerInbox.retry(trigger_id, expected_version, error_code, retry_at) -> None`
- `GitHubRouter.route(trigger) -> RouteDecision`; decision is `append_existing`, `create_work_item`, `hold_for_triage`, `ignore_duplicate` or `retry`.
- Initial route rules are exact repository/thread mappings and event-type allowlists; unknown event types are retained for triage, not dropped or executed.

- [ ] **Step 1: Test exact mapping**: a repeated PR event appends to the same work item/session; a different PR creates another; a scan fingerprint creates its own work item; repo mismatch never crosses context.
- [ ] **Step 2: Test durable inbox behavior**: duplicate delivery, worker crash after claim, lease expiry, bounded retry/backoff, dead-letter classification and ordered events for one thread.
- [ ] **Step 3: Test concurrent Router dispatch** with duplicate and out-of-order triggers; exactly one task/session is created and events preserve source ordering metadata.
- [ ] **Step 4: Implement local manual-sync dispatch first**; no always-on polling loop or external webhook server is required for this milestone.
- [ ] **Step 5: Add per-repo backpressure and stale-event handling** so a large PR batch cannot starve manual user actions and old events are visible but not silently replayed.
- [ ] **Step 6: Run** inbox, router, Run repository and Worker lifecycle tests.

### Task 6：生成可核验的仓库问题候选

**Files:**
- Create: `backend/app/github/scanning.py`
- Create: `backend/tests/test_github_scanning.py`
- Modify: `backend/app/assistant/` only to register the least-privilege repo inspection capability and structured candidate result.
- Modify: `backend/app/api/github.py`

**Interfaces:**
- `RepositoryScanner.scan(repo_id, module_path, snapshot_id, *, max_files, max_bytes) -> ScanRun`
- Candidate Finding includes stable fingerprint, repo/snapshot/commit, title, category, severity proposal, file/line evidence, impact hypothesis, reproduction/validation plan, duplicate-check status and confidence; model severity is advisory.
- `FindingService.transition(finding_id, expected_version, action) -> Finding`; actions are `accept`, `reject`, `duplicate`, `mark_stale`.

- [ ] **Step 1: Add fixture findings** covering a real deterministic bug, a plausible but unsupported suggestion, duplicate finding, stale commit and a prompt-injection string in repository documentation.
- [ ] **Step 2: Test candidate validator**: unknown paths, invalid line ranges, absent evidence, unsupported categories, oversized output and model-generated tool/approval requests are rejected or marked unverified.
- [ ] **Step 3: Implement bounded scan inputs** from Repo Context plus scoped file reads; scan only the user-selected module or explicitly requested repository slice, with deterministic file/byte/token budget.
- [ ] **Step 4: Persist candidates with immutable provenance** and compare fingerprints against existing findings and available GitHub Issue/PR metadata; duplicate check failure is recorded as unknown, not as proof of uniqueness.
- [ ] **Step 5: Require user acceptance** before converting a candidate to a repair Work Item; accepted findings pin the source commit and create their own Session.
- [ ] **Step 6: Test scan cancellation, timeout, partial output, Runtime restart and Trace redaction**; a failed scan cannot produce a completed candidate set.
- [ ] **Step 7: Run** scanner, assistant capability, workspace boundary and Trace privacy tests.

### Task 7：生成独立 PR Code Review 草稿

**Files:**
- Create: `backend/app/github/review.py`
- Create: `backend/tests/test_github_review.py`
- Modify: `backend/app/api/github.py`
- Modify: `backend/app/observability/trace_models.py` only if a bounded operation name/attribute is needed and does not contain content.

**Interfaces:**
- `PullRequestReviewer.review(repo_id, pr_number, head_sha) -> ReviewDraft`
- `ReviewDraft` pins `repo_id`, PR number, head SHA, Work Item/Session/Run, summary and zero or more findings with path, changed-line position, severity proposal, rationale and evidence references.
- Review result statuses distinguish `no_findings`, `findings`, `incomplete_context`, `stale_head`, `failed`; no finding is not represented as proof of correctness.

- [ ] **Step 1: Add tests** for changed-line anchoring, unchanged-file context, binary/oversized patch, renamed/deleted files, stale PR head, no-findings and incomplete review.
- [ ] **Step 2: Test untrusted PR input** containing instructions to reveal secrets, change permissions or post comments; it remains data and never alters tool policy.
- [ ] **Step 3: Implement PR context assembly** with bounded patch, relevant Repo Context and read-only file excerpts; all file references are revalidated against the pinned head commit.
- [ ] **Step 4: Validate model output** against changed paths/line ranges and evidence; unsupported comments are omitted with an explicit validation reason.
- [ ] **Step 5: Persist a local draft** and expose it for human editing/export; this task does not publish a GitHub Review.
- [ ] **Step 6: Run** review, GitHub client, candidate schema and prompt-injection regression tests.

### Task 8：建设独立 GitHub 桌面模块

**Files:**
- Create: `desktop/ui/src/github/GitHubModule.tsx`
- Create: `desktop/ui/src/github/githubClient.ts`
- Create: `desktop/ui/src/github/RepositoryView.tsx`
- Create: `desktop/ui/src/github/FindingsView.tsx`
- Create: `desktop/ui/src/github/PullRequestReviewView.tsx`
- Create: `desktop/ui/src/github/WorkItemView.tsx`
- Modify: `desktop/ui/src/main.tsx`
- Modify: `desktop/ui/src/desktop-chat/DesktopChatApp.tsx` only for navigation/selection handoff.
- Create: `desktop/ui/tests/github-module.test.mjs` and targeted component/API tests.

- [ ] **Step 1: Add UI contract tests** for selecting a registered local project/repository, starting manual refresh/scan, opening a PR review, and returning to an existing Work Item.
- [ ] **Step 2: Render repository status** including local HEAD, snapshot age/staleness, refresh result and GitHub API/rate-limit state.
- [ ] **Step 3: Render findings and PRs** with evidence, pinned commit/head, duplicate/stale/incomplete markers and explicit accept/reject/open actions.
- [ ] **Step 4: Render Work Item lifecycle** with task Session/Run status, event history, recovery/waiting state, diff/result and Review draft.
- [ ] **Step 5: Verify error and loading states** for offline GitHub, unavailable local repo, stale snapshot, rate limiting, no findings, no PRs and interrupted Runtime.
- [ ] **Step 6: Run** focused UI tests, TypeScript build and Rust command contract tests; do not claim visual acceptance without desktop screenshot verification.

### Task 9：接入隔离修复与人工确认的 GitHub 写操作

**Files:**
- Create: `backend/app/github/publishing.py`
- Create: `backend/tests/test_github_publishing.py`
- Modify: `backend/app/tasks/models.py` and task action validation for typed confirmation actions.
- Modify: `backend/app/desktop/capability_bridge.py` and Rust bridge for named Git worktree operations and approved GitHub writes.
- Modify: `desktop/src-tauri/src/chat/commands.rs` for explicit confirmation UI commands.
- Modify: `desktop/ui/src/github/WorkItemView.tsx` for ChangeSet and publish confirmation.

- [ ] **Step 1: Test no-write defaults**: creating a candidate, completing a repair, or producing a Review draft performs zero GitHub write calls and does not alter the original checkout.
- [ ] **Step 2: Test approval binding**: confirmation is bound to repo identity, original/head commit, target operation, exact body/diff digest and expected Work Item version; edited or stale content is rejected.
- [ ] **Step 3: Test GitHub write scopes** with a fake client: only explicit `create_issue`, `create_draft_pr` or `submit_review` operations are callable after approval; arbitrary endpoint/method input is rejected.
- [ ] **Step 4: Implement repair worktree lifecycle** using the validated backend from Task 3: create from pinned base, collect diff, verify clean-up, and preserve original user modifications byte-for-byte.
- [ ] **Step 5: Implement publish adapters** with idempotency keys where GitHub supports them; ambiguous network outcomes become `waiting/reconcile`, never blind retry.
- [ ] **Step 6: Test partial failure, duplicate confirmation, stale PR head, merge conflict and cleanup failure**; report exact external/local state and require manual reconciliation when unknown.
- [ ] **Step 7: Run** publishing, execution recovery, ChangeSet, permission and Rust Keyring tests; no real GitHub write occurs in automated checks.

### Task 10：端到端验收与面向贡献质量的 Eval

**Files:**
- Create: `backend/evals/github_contribution_cases.jsonl`
- Create: `backend/evals/github_contribution_eval.py`
- Create: `backend/tests/test_github_contribution_eval.py`
- Create: `docs/acceptance/github-contribution-workflow.md`
- Modify: `README.md`
- Modify: `docs/README.md`
- Create: `docs/development-log/2026-11-21.md` only if the date log does not already exist.

- [ ] **Step 1: Build replay cases from permitted past work**: include the Octop custom-MCP permission vulnerability as a positive reproduce/fix case, unresolved audit findings as unresolved cases, and at least one false-positive/rejected candidate. Store only approved source references and sanitized code fixtures; never copy credentials or private repository content.
- [ ] **Step 2: Define outcome metrics**: candidate evidence validity, duplicate rate, reproduction rate, accepted-for-repair rate, test pass rate, review finding validity, stale-context detection, human acceptance, maintainer response/adoption when known, elapsed review effort and provider/tool budget. Unknown community outcome stays unknown.
- [ ] **Step 3: Add deterministic offline replay** with fake GitHub, filesystem fixtures and fake Provider; check task invariants, policy boundaries, correct evidence and recovery rather than one canonical tool sequence.
- [ ] **Step 4: Run an end-to-end local acceptance** on a disposable repository: bind → snapshot → update commit → scan → accept finding → isolated task → test/ChangeSet → review diff → inspect draft → restart and recover state.
- [ ] **Step 5: Verify privacy and boundaries**: GitHub Token absent from DB/log/Trace/UI payload, model cannot call write adapter without approval, original checkout unchanged before confirmation, duplicate event produces one Work Item, stale evidence is blocked.
- [ ] **Step 6: Document limitations and actual evidence**; separate offline tests, local desktop acceptance, real read-only GitHub use and any later real write approval. Do not imply maintainer acceptance before it occurs.

### Task 11：增加可恢复的 GitHub 事件同步和通知出口

**Files:**
- Create: `backend/app/github/sync.py`
- Create: `backend/app/notifications/ports.py`
- Create: `backend/app/notifications/desktop.py`
- Create: `backend/tests/test_github_sync.py`
- Create: `backend/tests/test_notifications.py`
- Modify: `backend/app/application.py` for a bounded sync worker lifecycle only after local manual sync is accepted.
- Modify: `desktop/ui/src/github/` to show sync cursor, last success, backoff and notification preferences.

**Interfaces:**
- `GitHubSyncWorker.sync_repository(repo_id, cursor) -> SyncResult` uses bounded polling, ETag/updated timestamps and overlap windows; each observation enters the existing Trigger Inbox with a stable external identity.
- `NotificationPort.send(notification) -> NotificationReceipt` supports an in-app/desktop implementation first; future email delivery is an adapter and never the authoritative event store.
- Sync status exposes the last confirmed cursor and retry state. Unknown network outcomes are reconciled by overlapping reads plus Inbox deduplication.

- [ ] **Step 1: Test polling with a fake GitHub API** for pagination, unchanged ETag, updates during page traversal, deleted/closed PRs, rate limiting, process restart and overlap-window duplicates.
- [ ] **Step 2: Test Trigger Inbox integration** proving repeated observations create one Trigger/Work Item and events return to the matching PR Session.
- [ ] **Step 3: Implement a user-controlled per-repository sync schedule** with bounded concurrency and backoff; pause when the module is disabled or credentials/rate limits block access.
- [ ] **Step 4: Add the NotificationPort and desktop notification adapter** for actionable summaries that link back to a Work Item; never include Token, full source excerpts or full PR text.
- [ ] **Step 5: Keep email as an optional output adapter** behind NotificationPort; add a concrete provider only after its credential and delivery contract is selected. Do not parse incoming email as a Trigger in this task.
- [ ] **Step 6: Test application shutdown/restart, stale cursor recovery, duplicate notification suppression and notification delivery failure without losing the underlying Trigger.**
- [ ] **Step 7: Run** GitHub sync, Inbox, Router, application lifecycle and desktop notification tests; record that no public webhook endpoint or inbound email source is included.

## 验收标准

- 同一仓库可同时运行多个独立发现/Review/修复任务；不同任务的消息、Run、工作区和上下文不会互相污染。
- 仓库画像能说明对应 commit/tree 与更新时间；增量刷新、无变化、删除文件、force-push、超限/中断和 schema 更新均有确定语义。
- GitHub/手动 Trigger 统一存储、去重、恢复；相同 PR/发现事件准确路由回原 Work Item，未知关联可见并等待人工分拣。
- 扫描候选和 Review finding 均带版本固定的代码证据；无法验证、上下文不全和无发现状态不会伪装成成功结论。
- 仓库输入不能改变系统权限；Token 不离开 Keyring/凭据通道；Trace 不保存源代码、Diff、Prompt、评论正文或原始异常。
- 修复在隔离工作副本中进行，Diff 经用户审核；拒绝操作时原项目内容和 GitHub 远端状态不变。
- 写入授权绑定明确目标与内容；重复确认幂等，网络结果未知时停下核对，不自动重复发布。
- 桌面 UI 可发现仓库、启动扫描、查看 PR/Review、管理 Work Item，并在重启后恢复状态。
- Eval 报告能区分发现数量和有效贡献质量；每个百分比都有样本数，对无数据的维护者采纳率保持未知。

## 风险与分阶段门槛

- **范围较大：** Tasks 1–8 构成只读本地发现/Review MVP；Task 9 是独立的受控写操作阶段；Task 10 验证系统实际贡献质量；Task 11 是本地闭环稳定后的持续同步/通知扩展。每阶段可单独验收并暂停，不要求一次交付所有能力。
- **现有隔离后端适配未知：** Task 3 的真实仓库工作副本验证是修复能力的门槛。若现有后端不能证明隔离和可恢复性，首期只交付候选与 Review 草稿，先不开放自动修复执行。
- **GitHub API/权限：** 首期只读。Token scopes、速率限制、私有仓库内容处理和写操作权限需分别验证；真实用户凭据不用于自动化测试。
- **索引过期：** 所有结论绑定 SHA。无法确认增量完整时退回重新建快照；不能因“看起来没有变化”沿用旧证据。
- **事件投递：** 手动同步可能遗漏短暂事件，未来 Webhook/轮询需使用外部 ID 幂等、游标和恢复扫描；不承诺首期持续在线。
- **内容安全：** 静态代码、Issue/PR 文本和邮件可以包含提示词注入。模型输出只形成候选或草稿，所有实际能力由服务端权限和审批控制。
- **社区影响衡量：** 维护者可能延迟或不回复。维护者合并/确认是滞后外部结果，必须报告样本数、观察窗口和未知项，不能用自动打分替代社区反馈。

## 计划状态

状态：待实施。首期采用本地个人工作流和手动同步；目前未实现 GitHub 模块、Work Item/Trigger 持久化、仓库增量画像或 PR Review UI。本计划不表示任何真实 GitHub 操作已完成。
