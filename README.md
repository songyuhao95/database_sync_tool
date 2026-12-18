# CDC 数据迁移与同步 · 项目交接

**交接基准：2026-12-19（本轮整理时间约 20:43，Asia/Shanghai）。当前主线：PostgreSQL 15 Sink 全类型资格验收 #83（Open，未完成）。** 本页是项目唯一权威交接文档；`CONTEXT.md`、`docs/specs/`、`docs/decisions/`、Issue 和代码分别记录领域语言、精确契约、设计决策、验收约定与可执行行为。新会话先读完本页，再按需读这些资料；不要另建第二份交接文档。

## 项目速览

- **这是什么**：Rust 实现的 CDC 数据迁移与同步工具。从 MySQL binlog / PostgreSQL `pgoutput` 捕获已提交变更，经公共 Change Event 交给版本化 Sink；包含 Web 控制面和按数据库版本、逐声明验证的 Native Type 资格矩阵。
- **主链路**：Source 捕获已提交事务、源类型声明与表定义指纹 → `cdc.change-event-json.v0.4` → 版本化 Sink 目标目录预检、类型推荐、参数化 SQL 计划与事务应用 → 读回、转换结果摘要、checkpoint/恢复。
- **当前进展（必须如实理解）**：`#83` 仍未通过，**没有任何当前有效的完整 `summary.json` 或逐声明实库验收证据**。本轮只做了一次尝试启动：隧道六路验证通过后启动全新分片运行 `live-pg15-20261219-2040`，但为交接在初始编译/首个分片刚结束时停止并清理，未进入 master、未产出 `summary.json`；唯一完成的 `mysql_8_4.all_types_capture_v04` 是中断运行的局部结果，已删除，**不是验收证据**。本轮未修改任何产品/测试代码。
- **本轮最重要的发现（交接前静态审计，未实跑验证，下一会话先确认）**：当前证据写入与证据门禁存在结构性的字段/轴向不匹配，即使全部 Live 套件 PASS，`type_inventory_complete` 与 `all_types_live_qualified` 也很可能无法为 `true`。详见“交接前静态审计发现（优先处理）”。
- **推荐阅读顺序**：本页 → `CONTEXT.md` → 本页“架构与数据流”“当前票据、验收状态与本轮工作” → 所涉 `docs/specs/`、版本 crate → `docs/testing/type-qualification.md` → GitHub Issue #83。

## 新会话从这里开始

1. 在 `D:\syh_code\CDC\app` 完整读取本页，核对 `git status --short --branch`、`git log --oneline --decorate --all`、`git remote -v`、`git rev-parse HEAD`。基线应只有 `main` / `origin/main` 一个提交、工作区干净，无旧分支/标签/历史提交。
2. 用 `CONTEXT.md` 对齐领域词汇；按任务范围读 `docs/specs/type-conversion-protocol-v04.md`、`docs/decisions/`、`docs/testing/type-qualification.md`。
3. 查看 GitHub Issue #83 正文/最新评论（`gh issue view 83 --comments`，遵循 `docs/agents/issue-tracker.md`），确认仍 OPEN 及最新验收口径；写 Issue 前先读确认。
4. **先处理“交接前静态审计发现（优先处理）”**：用最小的离线/夹具回归确认证据字段与轴向缺口，再决定最小修复；不要先启动十余小时级完整运行，否则很可能在 master 阶段才暴露 `type_inventory_complete=false`。
5. 修完并用定向测试验证后，才启动全新完整运行（串行 `qualify.ps1 -Live` 或 `scripts/qualify-parallel.py`，见下文限制）。运行期间保持会话/后台作业存活并监控 heartbeat。
6. 只有 `summary.json` 全部条件为 true 且逐声明/逐路由/预览/恢复证据都能对应当前轮次，才更新本页验收基线、提交推送、关闭 #83，再考虑 #97。

## 交接前静态审计发现（优先处理）

以下均为对当前基线源码的静态阅读结论，**未通过实库验证**；行号以本轮提交为准。下一会话应先写小回归或生成一个证据样本确认，再修改。不要为了让门禁变绿而降低逐声明/逐路由证据要求。

1. **`web.plan` 证据字段不满足门禁（很可能使所有单独 Web 计划回执被丢弃）**
   - `tests/support/type_qualification_evidence.rs:889-983` 的 `record_web_plan_evidence` 写出 `axis: "web.plan"`，但 `protocol_format` 用的是 `change_event::FORMAT`（`crates/change_event/src/model.rs:6`，即 `cdc.change-event-json.v0.3`），且没有写出 `conversion_contract`、`plan_version`、`source_definition_fingerprint`、`sink_rule_version`。
   - 门禁 `verified_web_plan_evidence`（`tests/qualification_matrix.rs:1000-1039`）要求 `protocol_format == cdc.change-event-json.v0.4`、`conversion_contract == cdc.type-conversion.v1`、`plan_version == cdc.task-plan.v0.4`、64 位十六进制 `source_definition_fingerprint`、非空 `sink_rule_version`、`risk_confirmation_required == false` 且 `risk_confirmation_verified` 为布尔值。
   - `merge_live_type_evidence_from_directory` 在 `tests/qualification_matrix.rs:1736-1739` 把不合格的 `web.plan` 计入 `ignored_synthetic_web_evidence` 并丢弃；`scripts/audit-mysql-type-routes.ps1:43-73`（`Test-V04WebPlanEvidence`）也有相同字段检查。结果是 `per_type_web_status != PASS`、`per_type_web_sink_plan_gaps > 0`、`user_configurable_target_paths_qualified=false`、`all_types_live_qualified=false`。
   - 离线注册表证据 `record_web_registry_plan_evidence`（`tests/support/type_qualification_evidence.rs:986-1077`）同样用 v0.3 `FORMAT` 且 `verification=web_ui.registry_plan_matrix`，不满足 `verified_web_plan_evidence` 的 `web_ui.preview_save_start_gate` 要求。需明确离线计划与实库 Web 计划各自应产出什么格式。
2. **`sink.offline` 只有 PostgreSQL 15 Sink 会写，其余五个 Sink 很可能全部缺证**
   - `record_v04_sink_type_evidence`（`tests/support/type_qualification_evidence.rs:608-885`）只有在 `include_offline_plan=true` 时写出 `axis: "sink.offline"`（`:770-790`、`:838-845`）。只有 `record_v04_catalog_sink_evidence`（`:588-606`）传 `true`；它唯一调用点是 `crates/web_ui/src/runtime_tests.rs:7325-7333`，且只在 `matches!(sink, LiveTypeSink::Postgresql(15))` 分支到达（`runtime_tests.rs:10586-10616`）。
   - 其他 v0.4 Sink 写入路径走 `record_v04_sink_live_type_evidence_with_mapping`（`:565-583`，`include_offline_plan=false`），只写 `sink.live`。但 `per_type_qualification_pass` 要求对六个 Sink 都有 `sink.offline` 与 `sink.live`（`tests/qualification_matrix.rs:2436-2460`、`:2534-2550`），逐声明精确回执 `declaration_has_exact_live_receipts` 也要绑定 offline 记录（`:3466-3495`）。因此普通内建声明很可能全部停留在 `FAMILY_FIXTURE_ONLY`。
   - `scripts/audit-postgresql-type-routes.ps1:227-239,291-300` 对每条 PG 路由的每个目录类型都要求 `sink.offline` 与 `sink.live`；目前只有 PG15 Sink 有 `sink.offline`，PG16/17 与 MySQL Sink 的 15 条路由可能大面积 `missing_sink_receipts`，导致 `postgresql_catalog_type_routes_qualified=false`。
3. **声明行数、别名与精确回执的覆盖缺口**
   - 按 `type_inventory_coverage` 的口径静态计算（`tests/qualification_matrix.rs:3960-4168`），当前名册是 112 个类型、504 条声明行（MySQL 每 Source 64 行 ×3 = 192；PostgreSQL 每 Source 104 行 ×3 = 312；含 `mapping_aliases` 与多例声明）。公开说明里局部出现的 336 是 type×source 对数，不是声明行数。
   - 逐声明 `PER_TYPE_QUALIFIED` 还要求 `declaration_has_exact_live_receipts`（`qualification_matrix.rs:3466-3495`）对每个 Sink 找到 `source_declaration` 精确匹配的 live 回执（仅有 MySQL 5.7 默认整数显示宽度的窄例外 `:3576-3651`）。MySQL 别名（`int1/bool/int2/int4/int8/dec/fixed/geomcollection` 等）与 PG 别名/等价拼写（`bool/int2/int/int4/int8/decimal/float4/float8` 及 `varchar/bpchar/bit/time/timetz/timestamp/timestamptz` 等）是否出现在 live 夹具的 `source_declaration` 中需要逐一核对；若夹具只覆盖规范拼写，别名行将永远无法 `PER_TYPE_QUALIFIED`。需要按规范决定是补夹具/绑定别名身份，还是调整门禁的声明等价规则（不得外推 MySQL 5.7 专用显示宽度规则）。
4. **`type_inventory_complete` 被用户可配置目标路径/同版本 MySQL Web 计划强耦合**
   - `scripts/qualify.ps1:1863-1864` 用 `Test-UserConfigurableTargetPaths`（`scripts/qualification-web-path-gate.ps1:8-21`）要求 `per_type_web_plan_gaps == 0`、`per_type_web_sink_plan_gaps == 0`，且 18 条 MySQL 路由 `web_plan_type_count == source_type_count`。
   - `per_type_web_sink_plan_gaps` 遍历全部 type×source×sink 对（静态 2016 对，`tests/qualification_matrix.rs:4395-4414,5494`）。同版本 MySQL 实库 Web 套件（`mysql_*.web_same_version_all_types`）是可选套件，需要独立目标端变量 `CDC_MYSQL57_SINK_HOST/PORT`、`CDC_MYSQL80_SINK_HOST/PORT`、`CDC_MYSQL84_SINK_HOST/PORT`（`docs/testing/type-qualification.md:48-62`）；当前 `scripts/test.txt` 的键中没有这些变量（只读检查键名，未打印值），这些套件预计 `REQUIRES_LIVE`。按当前门禁，同版本 MySQL 的 per-type Web plan 缺口会一直存在。需核对规格中 `COMPONENTS_COMPOSED_MYSQL_SELF_ROUTE` 的定位与门禁实现是否一致，并决定是配置独立目标端还是修正“用户可配置路径”门禁的计算，同时绝不能把组件组合宣称为 Web 端到端通过。
5. **`per_type_qualification.entries` / `evidence_registry` 与已清空的 `docs/qualification/evidence/`**
   - 基线 `scripts/type-inventory.json` 中 `per_type_qualification.entries` 与 `evidence_registry.entries` 均为空，`docs/qualification/` 不存在。实库运行时证据由 `CDC_TYPE_QUALIFICATION_ARTIFACT_DIR` 指向的 `type-evidence/` 经 `merge_live_type_evidence_from_directory`（`tests/qualification_matrix.rs:1579-1862`）动态合并；而 `docs/testing/type-qualification.md:160-162` 写明持久化回执必须指向 checked-in 的 `docs/qualification/evidence/` 报告。需要明确本项目的 LIVE 运行合并模式与持久化回执模式如何衔接，确保最终证据可审计、可复现，而不是只在 `target/` 中临时存在。
6. **动态目录类型与扩展可用性**
   - PG 动态类型类要求 8 类在全部 18 条 PG 路由上都有实例证据（`scripts/audit-postgresql-type-routes.ps1:42-43,194-203,307-310`、`tests/qualification_matrix.rs:2643-2822`）。`extensions_and_custom_base_types` 依赖 `hstore`/`citext`/`postgis` 可用；实库环境说明这些扩展包可用，但测试会在夹具内安装/删除，启动前应确认没有中断留下的已安装扩展/对象（本轮已检查清理干净）。

> 注意：以上是静态阅读结论，不是“已证明产品 bug”。可能存在设计上另有的证据产出路径或后续测试会生成字段；请先用一个最小证据样本运行门禁函数/检查 `types.json` 验证，再决定修复方案。无论如何，未经实库证据不得把 `type_inventory_complete` 或 `all_types_live_qualified` 标为 true。

## 项目目标与范围

从 MySQL binlog 与 PostgreSQL `pgoutput` 捕获已提交变更，经稳定 Change Event 提供给版本化 Sink，支持全量迁移、持续同步与恢复。当前 v0.4 类型资格范围是六个 Source（MySQL 5.7/8.0/8.4、PostgreSQL 15/16/17）和六个对应 Sink。必须准确区分值等价、值变化、未验证、逻辑载体、源表示载体、阻断、不支持及待实库验收；不能用家族级通过、离线计划或旧摘要代替逐声明实库证据。

**#83 的验收对象是 PostgreSQL 15 Sink**：六个 Source 的适用内建声明与目录发现类型，逐项保留目标推荐、实际目录预检、参数化应用与读回、独立结果分类与精确回执；还必须在实库证明事务摘要与 checkpoint 原子提交，并覆盖回滚、重复投递、重启、CommitUnknown 恢复。它不要求宣称 36 条跨版本实库路线或六版本全部类型都完成，但完整资格运行仍会跑登记的 Live/Recovery 套件，不能提前宣布整轮通过。

范围不包括 DDL 同步、运行中加表、无条件零锁快照、任意数据库版本、Oracle、SQL Server 等；部署还要核对复制配置、权限、日志起点、目标扩展和快照条件。

## 架构与数据流

```text
Source 数据库
  └─ binlog / pgoutput 捕获、版本化 Schema、类型和值解码
       └─ cdc.change-event-json.v0.4：提交事务、源类型声明、定义指纹
            └─ Sink 版本适配器
                 ├─ 目标目录能力探测与类型推荐
                 ├─ 参数化 SQL 计划与事务应用
                 └─ 目标读回、转换结果摘要、checkpoint
                      └─ Web 控制面：连接、映射、字段预览、任务与恢复
```

- **Source**：版本 crate 读日志，按有效位点发布表定义并把行变更绑定到定义指纹；不能证明事件与 Schema 对应时应阻断。
- **Change Event**：公共模型在 `crates/change_event`，线格式 `cdc.change-event-json.v0.4`。SQL NULL、未变化、不可用和实际值不同；公共源事件不得写某 Sink 的 SQL 或转换结果。
- **Sink**：每版本独立探测目标能力、推荐类型、构造计划并按参数绑定执行。版本差异留在版本适配器，共享逻辑只在语义确实一致时复用。MySQL Web 任务的运行期规划走 v0.4 目标探测与推荐（`plan_v04_route`）；Web 兼容性候选计划是另一层目录兼容性规划，二者不要混同。
- **事务与恢复**：计划固定 Source/Sink 映射和指纹；目标写入、转换摘要、checkpoint 按契约原子提交。CommitUnknown 先检查目标持久状态，再决定重试或阻断；实库须覆盖回滚、重复投递、重启。
- **Web**：`crates/web_ui` 提供实例、目录、任务、认证、字段预览；预览 API 为 `POST /api/compatibility/preview`。不能绕开目标版本实际能力，也不要用陈旧测试断言代替运行期真实表示。

## 代码地图

| 区域 | 入口与职责 |
| --- | --- |
| `crates/change_event/` | 公共领域模型、v0.4 协议（`protocol_v04.rs`）、校验、JSONL、能力匹配、规划与兼容性结果。 |
| `crates/mysql_5_7/`、`mysql_8_0/`、`mysql_8_4/` | 各 MySQL 版本类型映射、解码、binlog、快照、SQL、checkpoint。 |
| `crates/mysql_source_contract/`、`mysql_sink_contract/` | MySQL 共享来源/目标契约与 manifest builder。 |
| `crates/postgresql_15/`、`postgresql_16/`、`postgresql_17/` | PostgreSQL 版本适配；PG16/17 复用部分 PG15 运行时，改共享逻辑要查三个版本。 |
| `crates/web_ui/src/api.rs` | HTTP API 入口。 |
| `crates/web_ui/src/registry.rs`、`catalog.rs` | 类型推荐、兼容预览、目标目录能力探测。 |
| `crates/web_ui/src/tasks.rs`、`task_worker.rs`、`runtime.rs` | 固定任务计划、后台执行、状态与恢复。 |
| `crates/web_ui/src/store.rs`、`schema.sql`、`migration_*.sql` | SQLite 控制面持久化。 |
| `crates/web_ui/src/runtime_tests.rs` | Web 实库路由/动态类型/预览/恢复套件；含全类型夹具、逐字段 preview、证据写入调用。 |
| `tests/support/type_qualification_evidence.rs` | v0.4 Source/Sink/Web 证据报告写入函数；本轮静态审计的头号关注点。 |
| `tests/qualification_matrix.rs` | 名册报告、回执导入、证据关联、资格判定与回归；`type_inventory_coverage`、`per_type_qualification_pass`、`verified_web_plan_evidence` 等门禁在此。 |
| `tests/support/postgres_builtin_fixtures.rs`、`mysql_contract.rs` | PG/MySQL 全类型夹具定义，配合核对逐声明覆盖。 |
| `tests/v04_*` | 跨版本 v0.4 实库路由/结果/恢复套件。 |
| `scripts/type-inventory.json` | 版本化 Native Type 名册、声明变体、参数轴与证据配置（当前 `per_type_qualification.entries` 为空）。 |
| `scripts/test-matrix.json`、`qualification-matrix.json` | 测试套件、运行环境与资格路线；当前 204 个套件（其中 Live 186、Recovery 1），108 个 `required_for_live_qualified=true`。 |
| `scripts/test.ps1`、`scripts/qualify.ps1` | 测试执行器与资格报告入口；`scripts/path-helpers.ps1` 提供 PowerShell 5.1 兼容回退。 |
| `scripts/audit-postgresql-type-routes.ps1`、`audit-mysql-type-routes.ps1` | 18 条 PG 目录路由 / 18 条 MySQL 路由的逐类型闭环审计。 |
| `scripts/qualification-web-path-gate.ps1`、`qualification-v04-web-preview.ps1` | 用户可配置目标路径门禁、20 条 Web 预览回执校验。 |
| `scripts/qualify-parallel.py`、`scripts/qualify-master.ps1` | 分片并行资格编排（实例锁、瞬态重试、master 导入）；**尚未完整跑完一轮验收**。 |
| `scripts/tunnel/` | 受管 SSH 隧道看护/检查/版本探测脚本；运行时 pid/log/status/flag 不提交。 |

根目录 `change-events.jsonl` 与 `tests/fixtures/` 内 JSONL/SQL/压缩目标探测是版本化输入，不是测试输出，**不要清理**。`target/`、`data/`、`VM/`、`scripts/test.txt`、本地密钥、数据库运行状态属于忽略项，不应提交；`VM/Linux.txt` 是用户只读测试环境资料，务必遵守下方安全红线。

## 当前 Git 与本机状态

截至 2026-12-19 20:43 交接整理：本地只有一个 `main` 分支，远程 `origin` 指向 `songyuhao95/database_sync_tool`（以 `git remote -v` 为准），`origin` 只有 `main`；本地 `main` 与 `origin/main` 指向同一个唯一提交，工作区干净，旧提交、旧分支、标签与 reflog 已清理。基线提交包含本页、既有源码修复及工作流/测试改进。用 `git rev-parse HEAD` 查看当前提交；不要依赖旧摘要里的提交号。注：GitHub 仍保留已合并 PR #38 的只读元数据引用 `refs/pull/38/head`（历史 PR 记录，不是分支）；`refs/heads` 只有 `main`。

- **清理结果**：本轮已停止后台资格运行、`target/`（约 1.35 GB 编译缓存与中断分片 `live-pg15-20261219-2040`）已删除；`scripts/tunnel/` 的 watchdog 日志等运行文件已删除；无运行中的 `cargo`/`rustc`/资格进程、SSH 隧道或 `CDC*` 计划任务。测试隧道当前未运行，需要时用 `scripts/tunnel/start-tunnel.ps1` 重新启动。
- **测试数据库检查**：本轮只读检查了六个实库：MySQL 5.7/8.0/8.4 的 `CDC`、`CDC_test` 均 0 张表；PostgreSQL 15/16/17 的 `CDC_test` 无业务表（仅连接期 `pg_temp_*` 临时命名空间）、无复制槽、无 publication、仅 `plpgsql` 扩展；没有遗留测试库。本轮唯一完成的 `mysql_8_4.all_types_capture_v04` 已自行清理，被中断的 `mysql_8_4.v04_uuid_primary_key_carrier` 未留下持久对象。若下一轮测试中断，仍应重新检查并清理随机测试库/表/扩展/复制槽。
- **只读与机密**：忽略的 `VM/Linux.txt`（用户消息中也称 Linux_test.txt）是用户提供的测试环境接入信息，**只能只读**；不得修改、移动、重命名、删除、复制，不得把内容、口令、密钥或主机访问凭据写进输出、日志、工单、提交、外部位置或回复。`VM/` 下 SSH 私钥不得复制；`scripts/test.txt` 是忽略的本机连接配置，不要打印或提交。`scripts/tunnel/` 脚本只在内存读取这些文件，不内嵌凭据；不要破坏这个约束。
- **环境**：Windows PowerShell；脚本必须兼容 Windows PowerShell 5.1（不要用仅 .NET Core 的路径 API；使用 `scripts/path-helpers.ps1`）。Rust edition 2024，最低 Rust 1.98；最近实测 cargo/rustc 1.98.1，依赖由 `Cargo.lock` 锁定。内存受限时设 `CARGO_BUILD_JOBS=2`（本机约 15.4 GB 总内存，编译期曾仅约 4 GB 可用）。
- **实库端口**：SSH 转发把 MySQL 5.7/8.0/8.4 映射到本机 `33061/33062/33063`，PostgreSQL 15/16/17 映射到 `54321/54322/54323`。实库连接通过 `scripts/test.ps1 -Live -ConfigFile scripts/test.txt` 和 `test-matrix.json` 声明的环境变量接入；同一数据库实例上的实库套件必须串行，只用专用测试库并清理测试对象。

## 当前票据、验收状态与本轮工作

### #83（Open，未完成）

最近核查（2026-12-19 20:26） #83 仍 OPEN（标题“让 PostgreSQL 15 Sink 推荐并写入全部类型”，标签 `ready-for-agent`，0 条评论）；#91–96 类型实现票与 Source #76–79 已关闭；PG16 #97–102、PG17 #103–108、MySQL #109–126 等后续票仍开放。**未完成 #83 前不要开始后续票，也不要更新本页验收基线。** 使用 `CONTEXT.md` 术语；保留 MySQL 5.7 默认整数显示宽度的专用配对规则且不要外推；不删减事务恢复语义。

### 本轮（2026-12-19 20:26–20:42）实际动作与结果

1. 完整读取 README/CONTEXT/协议规格/ADR/资格文档与 #83；核对 git 为单一 `main` 提交 `6c950cf`、工作区干净、`origin` 一致。
2. 启动受管隧道并用 `scripts/tunnel/verify_versions.py` 验证：MySQL 5.7.30 / 8.0.46 / 8.4.13，PostgreSQL 15.20 / 16.16 / 17.12，六路全部匹配；`watchdog` 正常。
3. 启动全新分片运行（无 `-Resume`）：
   `python -u scripts/qualify-parallel.py --run-id live-pg15-20261219-2040 --shards-dir target/qualification/live-pg15-shards-20261219-2040 --max-parallel 8`
   - 20:28:13 启动 5 个分片：`postgresql_15/16/17.web_all_builtin_types_self_sink`、`mysql_5_7.web_all_native_types_to_mysql_8_0`、`mysql_8_4.all_types_capture_v04`；随后 mysql_5_7/mysql_8_0 被占用，最多同时 5 个。
   - 从启动到首个分片完成约 11 分钟（含 `CARGO_BUILD_JOBS=2` 下的共享 `target/` 编译、调度与测试）；20:39:32 首个且唯一完成的分片 `mysql_8_4.all_types_capture_v04` PASS（678.8 s），随后调度器启动 `mysql_8_4.v04_uuid_primary_key_carrier`。
   - 因用户要求交接，约 20:40 停止编排器与全部分片；未运行 master、无 `summary.json`、无逐声明验收证据。`target/` 与中间证据已全部删除；该 PASS 不能作为任何验收依据。
4. 交接前做了只读静态审计，发现“交接前静态审计发现（优先处理）”所列证据字段/轴向/声明覆盖风险；未修改代码，留待下一会话先验证与修复。
5. 停止隧道与 watchdog，确认无残留进程/端口；只读检查并确认六库无测试残留；删除 `target/` 与隧道运行日志；改写本交接页；重写为单一 `main` 提交并强推 `origin/main`，清理本地 reflog/不可达对象。

### 已纳入基线的历史/既有改动（未在本轮修改）

1. **既有修复（延续上轮基线）**：
   - MySQL 有界 Binary 可匹配 raw-byte `longblob` 能力（`mysql_source_contract` / `mysql_8_0` manifest 与 `change_event::compatibility`，含 `tests/mysql_binary_longblob_compatibility.rs`）。
   - 兼容性规划两个入口保留所有已合格候选，JSON `longtext` 逻辑载体不被默认 `json_text` 规则隐藏（`explain_compatibility` / `explain_field_compatibility_inner`，含 `tests/json_enum_set_compatibility.rs` 回归）。
   - MySQL Web 全原生类型实库测试读回按源 v0.4 INSERT、目标实际存储方式与 v0.4 推荐核对（`runtime_tests.rs`）。
2. **执行效率与可观测性改进**：
   - `crates/web_ui/src/runtime_tests.rs`：PostgreSQL 全类型夹具的 `pg_typeof` 解析从逐列/逐内建类型 roundtrip 改为有界分批 SQL（保持顺序、重复 OID 先到先得、错误回退到原逐项逻辑）；Web preview 批次并发默认 16，可用 `CDC_WEB_PREVIEW_BATCH_SIZE`（1–64）覆盖。逐字段 preview、逐声明断言、回执记录未删减。
   - `crates/postgresql_15/tests/live_capture.rs`：v0.4 读取超时默认 120 秒（`CDC_LIVE_V04_READ_TIMEOUT_SECS`，1–900 可覆盖），超时返回 `TimedOut`；取消后清理等待加 5 秒上限并 abort 兜底。
   - `scripts/test.ps1`、`scripts/qualify.ps1`：套件输出逐行脱敏后流式落盘并 flush；写 `runner-state/heartbeat.json`、`runner-state/suite-results/<id>.json`；不带 `-Resume` 时拒绝复用非空输出目录；新增可选 `-SuiteTimeoutMinutes`（默认 0 不超时）与 Job Object 进程树清理。
   - `scripts/qualify.ps1` 分片入口：`-LiveShard`、`-OnlySuiteIds`、`-ImportLiveShardDirectory`；`-LiveShard` 跳过离线阶段，只跑选定 Live/Recovery 套件，仅 `FAIL`/`TIMEOUT` 视为分片失败（无独立目标端的可选 MySQL 自环套件可返回 `REQUIRES_LIVE`）；master 先跑离线 workspace，再导入分片日志/type-evidence 并重写路径，随后执行校验、审计与 summary。`-Resume` 与新分片模式互斥。
   - `scripts/qualify-parallel.py` + `qualify-master.ps1`：按实例锁调度分片；默认 `--max-parallel 8`；分片根目录与最终 master 输出目录必须全新；使用优化测试 profile（`CARGO_PROFILE_TEST_OPT_LEVEL=2`、`CARGO_PROFILE_TEST_DEBUG=0`）；tunnel watchdog 非 ready 时不启动新分片；对隧道/连接类瞬态失败自动重试（默认最多 4 次，归档到 `target/qualification/_failed-attempts/`）；`lock_databases()` 已对 `mysql_*.all_types_capture`（实际写六个实例）与 `postgresql_15.capture_to_mysql`（读 PG15+三个 MySQL）显式加锁。**尚未完整跑完一轮**。
   - `scripts/tunnel/`：受管 SSH watchdog、启动/停止/检查与版本探测；watchdog 在内存读取只读环境资料，六个独立 `ssh.exe`，3 秒重连，日志仅状态/PID/退出码。
3. **已移除的临时诊断代码**：`CDC_PREVIEW_PROFILE` 阶段计时已恢复，不在基线中。

### 本轮之前实库尝试记录（全部只是过程观察，不是验收证据）

- 旧完整运行 `live-pg15-d` 从约 00:51 跑到 15:31 仍未结束，清理前只有 117 个非空日志（111 文本 ok、0 FAILED、6 binlog 夹具），**没有 `summary.json`**，已作废/清理。
- 定向诊断：`postgresql_15.web_boolean_runtime_assessment` 两次 exit 0；`postgresql_15.web_all_builtin_types_self_sink` 优化后单个 92 字段分区 preview+planning 从约 370–590 秒降到约 70–223 秒，首行约 468–485 秒可被目标应用；诊断在观察到前三段分区推进后主动停止，**没有跑完整个 self-sink 套件**。
- 分片全量尝试（均全新输出、无 `-Resume`，均无有效 summary，已清理）：
  - `live-pg15-par-20261219-1832`：暴露 matrix 实例锁遗漏（`mysql_*.all_types_capture` 与 `postgresql_15.capture_to_mysql` 跨实例读写），编排器已修正锁。
  - `live-pg15-par-20261219-1847`：暴露可选 MySQL 自环套件无独立目标端返回 `REQUIRES_LIVE`；已允许可选跳过（完整门仍要求 108 个 required 套件 PASS）。
  - `live-pg15-par-20261219-1848`：约 19:23:54 六路 SSH 隧道同时断开，4 个在跑套件连接失败；watchdog 约 50 秒恢复；此轮无 summary。
  - `live-pg15-par-20261219-1930`：启用瞬态重试后，在约 20:02 会话终止时停在 28 PASS + 2 可选 REQUIRES_LIVE + 4 分片仍在运行（`mysql_8_0.web_all_native_types_to_mysql_5_7`、PG15/16/17 self-sink），未进入 master/summary；分片目录已清理。19:50:40 观测到约 1 秒 tunnel ready=false，自动恢复未造成失败。
  - `live-pg15-par-20261219-2040`（本轮）：见上，编译后仅 1 个分片 PASS 即因交接停止并清理，无 summary。
- **结论**：从未取得完整新运行 `summary.json`，`all_types_live_qualified` 未被证明为 true，不能声称 #83 或任一后续票完成。累计耗时与失败原因表明：**先修证据门禁/写入不匹配，再跑完整运行**，否则即使套件全 PASS 也会在 master 阶段失败。

## 下一步工作顺序（建议）

1. **先解决静态审计 blocked 点（用最小回归）**：
   - 用现有单测/夹具检查 `record_web_plan_evidence` 写出的记录能否通过 `verified_web_plan_evidence` 与 `Test-V04WebPlanEvidence`；补齐 v0.4 协议字段、`conversion_contract`、`plan_version`、`source_definition_fingerprint`、`sink_rule_version`，并核对 `risk_confirmation_required=false` 的 v0.4 语义。不要通过放宽 validator 去接受 v0.3 或缺失字段。
   - 让全部六个 Sink 的 v0.4 声明级证据都包含独立离线计划（`sink.offline`）与 live 回读（`sink.live`），并让 PG 目录路由审计所需的 `sink.offline`/`sink.live` 覆盖六种 Sink；核对 `record_v04_sink_live_type_evidence_with_mapping` 调用路径是否需传入离线计划或由套件显式生成。保持“离线计划≠实库回读”的独立证据。
   - 逐条核对 504 条声明行的 `source_declaration` 与 live 夹具/别名绑定，补足别名/参数轴证据或按规格修正等价规则；保留 MySQL 5.7 显示宽度专用规则且不外推。
   - 明确 `user_configurable_target_paths_qualified` 与同版本 MySQL Web plan 缺口的处理：要么配置独立目标端（需环境支持，当前 `test.txt` 未配置 `CDC_MYSQL*_SINK_*`），要么按规格实现/修正组件组合路径；不得把 `COMPONENTS_COMPOSED_MYSQL_SELF_ROUTE` 写成 `LIVE_WEB_E2E`。
   - 核对动态 PG 8 类与 18 条路由、`CDC_PG_CATALOG_ROUTE_AUDIT`、`docs/qualification/evidence/` 持久化回执与 live evidence 合并模式。
2. **定向验证**：先跑相关离线/夹具单测和单个证据产出套件，生成少量 `type-evidence`，运行 `type_inventory_live_evidence_report` 或检查 `types.json` 的 gap 计数；确认 `per_type_qualification_pass`/`verified_web_plan_evidence` 能通过后，再考虑全量。日常不要用完整资格运行做调试循环。
3. **环境准备**：`scripts/tunnel/start-tunnel.ps1` → `python scripts/tunnel/verify_versions.py` → `scripts/tunnel/check-tunnel.ps1`；确认无残留扩展/slot/表；保持同一实例串行。
4. **最终验收**：所有修复提交后，选择串行 `qualify.ps1 -Live` 或分片 `qualify-parallel.py`，保证**全新输出目录、无 `-Resume`、同一实例串行、运行期会话/后台作业存活**。分片运行要持续监控 `runner-state/heartbeat.json`、`_scheduler/*.log` 与 `tunnel/status.json`；中断不算证据，重跑必须全新目录。
5. **核验并收尾**：逐项检查 `summary.json`（见下）与 `types.json`/路由审计/预览/恢复回执，确认全部来自本轮日志与 artifact path；全部为 true 后才更新本页验收基线、提交推送、`gh issue close 83`（遵循 `docs/agents/issue-tracker.md`，先重读 issue/评论），再考虑 #97（先读票与规格，不得提前开始）。

### 完成时必须核验的门禁

- `summary.json`：`schema=cdc.qualification.v2`、`success=true`、`offline_success=true`、`type_inventory_complete=true`、`live_qualified=true`、`all_types_live_qualified=true`、`source_qualified=true`、`sink_qualified=true`、`transaction_recovery_qualified=true`、`capability_invalidation_qualified=true`、`route_smoke_qualified=true`、`v04_web_preview_qualified=true`、`required_live_suites_qualified=true`、`postgresql_catalog_type_routes_qualified=true`、`mysql_native_type_routes_qualified=true`、`user_configurable_target_paths_qualified=true`、`password_scan.status=PASS` 且 `matches_redacted=0`、`missing_directions=[]`、`summary_digest` 为 64 位十六进制。
- `types.json.type_inventory`：`status=PASS`；`native_type_count=112`；`source_declaration_count` 按当前名册应为 504（以实际报告与 `type-inventory.json` 一致为准）；`source_mapping_gaps=0`、`types_without_qualification_fixture=0`、`types_with_family_fixture_only=0`；`per_type_live_source_gaps`、`per_type_live_sink_gaps`、`per_type_web_plan_gaps`、`per_type_web_sink_plan_gaps`、`per_type_route_qualification_gaps` 等均为 0；`ignored_synthetic_web_evidence`、`ignored_unqualified_sink_evidence`、`ignored_unqualified_source_evidence` 均为 0；336 个 type×source 对和 2016 个 type×source×sink 对全部合格（以门禁实际口径为准）；每条声明的 `qualification_fixture_status=PER_TYPE_QUALIFIED`，逐声明回执与六 Sink 的 offline/live/representation 证据、目标存储方式及 outcome 均可追溯到本轮 `type-evidence/` 报告。
- `postgresql-catalog-type-routes.json`：`qualified=true`、18 条路由全部 `qualified=true`、8 个动态类在每条路由均有实例、无 `missing_catalog_mapping`/`missing_source_receipts`/`missing_sink_receipts`/`missing_web_plans`/`missing_catalog_classes`/`unknown_catalog_class_types`。
- `mysql-native-type-routes.json`：`qualified=true`、18 条路由全部闭环；同版本路由只能是 `COMPONENTS_COMPOSED_MYSQL_SELF_ROUTE`（除非配置了独立目标端并有真实 Web 回执）；跨版本路由需 `LIVE_WEB_E2E`。
- `v04-web-preview.json`：20 条预览路由全部 PASS，逐字段回执满足 `scripts/qualification-v04-web-preview.ps1`（MySQL 源路由 38 字段/1 回执；PG 源路由按实际 4 回执；`source_definition_fingerprint`、recommendation/actual type/representation 均匹配）。
- `transaction-recovery.json`：12 个组件全部 PASS，包含 `postgresql_15.v04_commit_connection_loss` 的真实驱动 CommitUnknown 证据，以及回滚/重复投递/重启相关套件证据；`transaction_recovery.common`（fake executor）只是补充，不能替代真实 PG15 提交证据。
- `live-source.json` / `live-sink.json`：6+6 组件全部 PASS（PG15 Source：`capture`、`builtins`、`all_types_capture_v04`、`recursive_types`、`postgis_spatial`；PG15 Sink：`apply`、`native_type_apply`、`representation_carriers`、`postgis_native_sink`、`spatial_name_probe`、`builtin_v04_dml_from_postgresql`）；`route-smoke.json` 50 条全 PASS；`live-capability-invalidation.json` PASS。
- 日志/证据：每个 required 套件有本轮日志、exit code 0、非空 `test result: ok`、无 FAIL/TIMEOUT/缺证/旧日志；`password_scan` 通过；所有 artifact 路径在本轮输出目录内且可复算 digest。

## 开发、运行与验收

```powershell
# 从仓库根目录运行；PowerShell 脚本兼容 Windows PowerShell 5.1
cargo fmt --all -- --check
$env:CARGO_BUILD_JOBS = '2'
cargo test --workspace --locked
cargo test --locked --test json_enum_set_compatibility --test mysql_binary_longblob_compatibility

# 隧道（测试环境接入；VM/Linux.txt 与 scripts/tunnel 运行文件不要提交）
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\tunnel\start-tunnel.ps1
python scripts\tunnel\verify_versions.py
scripts\tunnel\check-tunnel.ps1
powershell -NoProfile -ExecutionPolicy Bypass -File scripts\tunnel\stop-tunnel.ps1

# 定向离线/实库测试
./scripts/test.ps1 -List
./scripts/test.ps1 -SuiteId web_ui.v04_all_type_registry_plan_matrix,v04.six_version_offline_real_value_matrix
./scripts/test.ps1 -Live -ConfigFile ./scripts/test.txt -SuiteId postgresql_15.web_sink_parameter_boundaries
./scripts/test.ps1 -Live -ConfigFile ./scripts/test.txt -SuiteId mysql_5_7.web_all_native_types_to_mysql_8_0 -Stage Web

# 仅最终验收：全量新运行（二选一）
./scripts/qualify.ps1 -Live -ConfigFile ./scripts/test.txt -OutputDirectory target/qualification/live-pg15-<新id>
python -u scripts/qualify-parallel.py --run-id live-pg15-<新id> --shards-dir target/qualification/live-pg15-shards-<新id> --max-parallel 8
```

- 可调环境变量：`CDC_WEB_PREVIEW_BATCH_SIZE`（默认 16，1–64）、`CDC_LIVE_V04_READ_TIMEOUT_SECS`（默认 120，1–900）；并行编排器自动设置 `CARGO_PROFILE_TEST_OPT_LEVEL=2`、`CARGO_PROFILE_TEST_DEBUG=0`、`CARGO_BUILD_JOBS=2`。变更这些参数不改变逐声明证据要求。
- 实库套件会创建/删除专用库表、复制槽或夹具；同一数据库实例上的实库测试必须串行。只报告实际运行且确认的结果，不打印密码、密钥或本地配置。
- 权威细节：`CONTEXT.md`、`docs/specs/type-conversion-protocol-v04.md`、`docs/specs/type-conversion-v04-incremental-delivery.md`、`docs/specs/type-conversion-v04-ticket-map.md`、`docs/testing/type-qualification.md`、`docs/decisions/`、`docs/design/`、`docs/agents/issue-tracker.md`、`AGENTS.md`、`scripts/README.md`。

## 重要风险与限制

- **证据门禁先于运行**：见“交接前静态审计发现”；在未修复/未验证前启动完整运行极可能只得到“全部套件 PASS 但 master 门禁 false”的结果，且耗时数小时。
- **耗时来源**：PostgreSQL 全内建类型 Web 路由的每字段 preview 仍会为每列重建源/目的 catalog 连接、加载类型目录并做目标 probe，是每 90 字段分区数分钟到十余分钟的主要成本；任务规划/应用/读回也是逐字段顺序查询。实库全量套件预计数小时级（旧串行运行 14h40 未完成；分片已把单个重型 self-sink 套件降到约 1 小时量级，但仍需预留充足时间与 15 GB 机器内存）。
- **长任务的会话存活**：分片编排器是普通后台进程，工具会话终止/用户中断会停止它（1930 轮停在 28 PASS、本轮 2040 停在 1 PASS 即为例证）。最终验收必须保证运行期间会话/后台作业留存并按 heartbeat/日志监控；中断后不能把部分分片当完整运行。当前编排器没有“从已有分片续跑”的开关，重跑需要全新目录；`-Resume` 严禁作为最终验收证据。
- **实例锁**：`qualify-parallel.py` 的 `lock_databases()` 以 `test-matrix.json` 的 `databases` 为基础，并硬编码修正 `mysql_*.all_types_capture` 与 `postgresql_15.capture_to_mysql` 两类跨实例套件；如果新增隐式跨库连接，必须同步审计并更新锁，宁保守多锁不可少锁。
- **隧道稳定性**：曾观测到约 2 小时 45 分后六路 SSH 同时断开、watchdog 约 50 秒恢复，以及短抖动；编排器只对连接类瞬态错误重试，真正断言/代码失败不会重试掩盖。重试归档在 `target/qualification/_failed-attempts/`；重跑前清理或移走旧归档以免混淆。
- **MySQL 自环可选套件**：未配置 `CDC_MYSQL57_SINK_HOST/PORT` 等独立同版本目标端变量时，`mysql_*.web_same_version_all_types` 预期为 `REQUIRES_LIVE`；报告归为 components composed，不能宣称 Web 端到端自环完成。注意当前门禁仍可能因此保留 per-type Web plan 缺口（见静态审计第 4 点）。
- **可选套件仍会阻塞 master**：编排器当前把任意套件的 `FAIL`/`TIMEOUT` 都视为整轮失败并停止调度，即使该套件 `required_for_live_qualified=false`；33 个未直接进入门禁集合的 Live 套件（如额外 assessment/checkpoint/canonical 套件）仍会被调度并在失败时阻止 master。若要调整其行为，必须明确并记录，不能把失败套件标 PASS。
- **扩展可用性**：三个 PostgreSQL 实例的 `postgis`/`hstore`/`citext` 扩展包可用；测试会在夹具内安装并应在结束时删除。若上次中断留下已安装扩展，`CREATE EXTENSION` 相关测试可能因“已存在”失败；运行前检查清理。
- **PowerShell/环境**：`scripts/test.ps1`/`qualify.ps1` 必须在 Windows PowerShell 5.1 下可解析运行；`qualify-parallel.py` 需要 Python 3（使用标准库；隧道版本探测需要 `psycopg` 与 `cryptography`，当前可用）。分片目录/master 目录须在仓库工作区内以生成可移植的 `artifact_path`。
- **`-Resume` 边界**：只根据旧日志 PASS 文本复用，不能证明对应当前代码/当前 run；只作中间恢复，最终验收必须全新无 `-Resume`。

## 建议工作技能

- 难复现实库/证据关联问题：`diagnosing-bugs`，先建立可复现反馈环。
- 行为缺口：`tdd`，先补公共入口的失败回归再最小实现；术语不清：`domain-modeling`，对齐 `CONTEXT.md`。
- 实现后审查：`code-review`，按 Standards 与 Spec 两轴审查改动。
- 交接/文档：`handoff`，保持本 README 为唯一交接文档；不要另建并行状态页。

## 新会话提示词

```text
开始项目：你在 D:\syh_code\CDC\app 开发数据库迁移同步项目。先完整阅读根目录 README.md，它是项目唯一权威交接文档；再核对 git status --short --branch、git log --oneline --decorate --all、git remote -v、git rev-parse HEAD，按范围阅读 CONTEXT.md、相关协议规格、ADR、docs/testing/type-qualification.md 和 GitHub Issue #83。Issue 操作遵循 docs/agents/issue-tracker.md。

基线：当前基准日期为 2026-12-19（交接整理约 20:43）。主任务仍是 PostgreSQL 15 Sink 全类型资格验收 #83（Open，未完成）。本地/远程仓库只有一个 main 分支和一个共同基线提交，工作区干净；PG15 类型票 #91–96 与 Source 票 #76–79 已关闭，PG16 #97–102 等后续票仍开放，未过 #83 前不要开始后续票或更新 README 验收基线。target/ 产物、历史资格日志/回执、测试数据库残留已清理，无运行中的资格进程或 SSH 隧道；任何旧摘要、诊断日志、部分分片或离线计划都不是验收证据。

当前进度与关键发现：上一会话只为交接启动过一次全新分片运行 live-pg15-20261219-2040（20:28:13 开始，20:39:32 仅 mysql_8_4.all_types_capture_v04 局部 PASS，随后为交接停止并清理），没有 master、没有 summary.json；本轮未改动代码。交接前只读静态审计发现证据门禁与写入很可能存在结构性不匹配（下一会话先写小回归验证再修）：(1) tests/support/type_qualification_evidence.rs:889-983 的 record_web_plan_evidence 用 change_event::FORMAT（v0.3）且缺少 conversion_contract/plan_version/source_definition_fingerprint/sink_rule_version，tests/qualification_matrix.rs:1000-1039 的 verified_web_plan_evidence 会拒绝，scripts/audit-mysql-type-routes.ps1:43-73 同样拒绝，可能导致所有单独 web.plan 回执被丢弃；(2) sink.offline 只在 include_offline_plan=true 时写出，而该路径仅 PG15 Sink 走到（type_qualification_evidence.rs:588-606,770-790,838-845；runtime_tests.rs:7325-7333,10586-10616），其余五个 Sink 可能全部缺 sink.offline，导致 per_type_qualification_pass / declaration_has_exact_live_receipts 与 PG 目录路由审计失败；(3) 当前名册 112 类型、504 声明行（含别名），部分别名/等价拼写可能不在 live 夹具 source_declaration 中，无法精确逐声明绑定；(4) type_inventory_complete 还被 Test-UserConfigurableTargetPaths 强耦合到 2016 个 type×source×sink 的 web plan 与同版本 MySQL Web 套件，而当前 test.txt 未配置 CDC_MYSQL*_SINK_* 独立目标端，这些套件预计 REQUIRES_LIVE；(5) per_type_qualification.entries 与 docs/qualification/evidence 为空，需明确 live evidence 合并与持久化回执模式。详见 README.md“交接前静态审计发现（优先处理）”及既有历史尝试记录（1832/1847/1848/1930 等均无有效 summary）。既有修复与工作流改进已纳入基线：MySQL 有界 Binary 匹配 raw-byte longblob、兼容性规划保留全部合格候选、JSON longtext 逻辑载体可见、MySQL Web 全原生类型读回断言；流式日志/心跳/逐套件 JSON、输出目录防污染、可选超时与进程树清理、PG 夹具 OID 批量解析与 Web preview 并发默认 16、PG v0.4 读取超时默认 120 秒可配置、分片并行编排器 scripts/qualify-parallel.py + scripts/qualify-master.ps1、受管隧道 scripts/tunnel/。绝不能把局部通过、旧摘要或中断分片说成 #83 完成。

架构：Source 日志捕获 → cdc.change-event-json.v0.4 → 版本化 Sink 目标预检、类型推荐、参数化计划与事务应用 → 读回、结果摘要、checkpoint。严守 Source / Change Event / Sink 边界；Web 任务运行期实际按 v0.4 目标探测推荐规划（plan_v04_route），不要假设等同于兼容性预览计划；保护事务摘要与 checkpoint 原子提交以及回滚、重复投递、重启、CommitUnknown 恢复语义。优先用定向测试迭代；最终验收必须是一次不中断、全新、无 -Resume 的完整运行并核验 summary.json 的 type_inventory_complete / live_qualified / all_types_live_qualified 与逐声明回执。

环境：Windows PowerShell，脚本兼容 PowerShell 5.1；Rust edition 2024、最低 Rust 1.98（实测 1.98.1），依赖 Cargo.lock 锁定，内存受限设 CARGO_BUILD_JOBS=2。实库连接配置在忽略的 scripts/test.txt；隧道端口 MySQL 33061/33062/33063、PostgreSQL 54321/54322/54323；当前隧道未运行，用 scripts/tunnel/start-tunnel.ps1 重建并用 verify_versions.py/check-tunnel.ps1 检查。VM/Linux.txt（用户消息也称 Linux_test.txt）与 VM/ 内密钥是只读测试环境资料：绝对不得修改、移动、发送、复制，不得把内容、口令、密钥或连接凭据写进输出、日志、工单、提交或外部位置；不要打印或提交任何密钥和本地配置。scripts/test.ps1 -List 与 scripts/test-matrix.json 管理套件；同一数据库实例上的实库套件必须串行，只用专用测试库/表并及时清理对象/复制槽/扩展。

工作规则：从 CONTEXT.md 使用领域词汇，按需查阅规格和 ADR；只做最小必要修改，针对可观察缺口先写可复现回归再修实现，保留 MySQL 5.7 默认整数显示宽度专用配对规则且不外推。日常只用定向 cargo 测试和 test.ps1 -Live 定向套件；不要把完整资格运行当调试循环（实测十余小时级，单个重型套件可数小时，summary.json 只在结束时产生）。最终验收才跑全新完整运行：可用串行 qualify.ps1 -Live，或使用 scripts/qualify-parallel.py（先读 README 中实例锁、瞬态重试、会话留存、尚未完整跑完一轮的限制）；无论哪种都必须保证全新输出、无 -Resume、同一实例串行、逐声明证据不缺失。实库缺证、无结果、FAILED、TIMEOUT 或旧日志一律不得标 PASS。

最终目标：完成 #83，交付可审计、逐声明且覆盖适用参数边界的 PG15 全类型实库资格证据；准确分类值等价、值变化、未验证、逻辑载体、源表示载体、阻断、不支持及待实库验收结果；证明事务摘要与 checkpoint 原子提交并覆盖回滚、重复投递、重启、CommitUnknown 恢复。核验 summary.json 的 type_inventory_complete / live_qualified / all_types_live_qualified、逐声明回执和 20 条预览/18 条目录路由，全部条件有实库证据后才更新 README 验收基线、关闭 #83 并考虑 #97；不要用家族级通过、离线计划或旧摘要替代。
```
