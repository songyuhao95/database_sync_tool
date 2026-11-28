# 数据库迁移同步程序 · 开发交接

**2026-11-29 接手位置为 PostgreSQL 15 Sink 全类型验收 #83。** 六个 Source 的实现票和 PG15 的六张类型领域票已经关闭。PG15 版本门仍开放，其他五个目标版本及全矩阵验收也待完成。先从一个能复现缺口的字段开始，保留原始定义、值与目标探测，再扩大到整条路线。

这是项目唯一维护的交接文档。代码路径相对于仓库根目录。下文引用的协议规格、决策和测试夹具分别提供精确契约、设计依据和可执行样例；GitHub Issue 记录单票验收要求、依赖和最新状态。新会话可以直接从本页开始，无需恢复旧聊天或 Git 历史。

## 项目要交付什么

通过数据库自身的复制日志捕获已提交的变更，支持全量迁移和增量同步。长期需求还包括按 schema 或表选取数据、多种复制拓扑、DDL 与 DML、无主键表及故障续传。当前类型协议只覆盖 MySQL 5.7、8.0、8.4 与 PostgreSQL 15、16、17。Oracle、SQL Server、AIX、运行中加表及各类 DDL 的完整支持均需各自的实现与验收记录。部署时要分别核实数据库复制配置、权限、可用日志起点和快照条件；不能据此承诺所有部署均可零配置、零锁或强一致。

## 一笔事务如何流过系统

1. **Source 读取数据库日志。** MySQL 从 binlog 捕获，PostgreSQL 从逻辑复制流解码 pgoutput。版本适配器发布当时生效的表定义，将每个行变更绑定到定义指纹，保留事务边界和提交位点。遇到无法证明的历史定义或列类型漂移应阻断。
2. **Change Event 供多个目标重放。** v0.4 线格式为 `cdc.change-event-json.v0.4`。事件携带源声明、逻辑值或有完整性信息的源表示；SQL NULL、未变化和不可用有独立语义。目标类型、目标 SQL 以及其他五个版本的预转换值均不写入源日志。
3. **每个版本的 Sink 拥有转换规则。** `cdc.type-conversion.v1` 根据声明、已证明的值域和操作要求推荐目标表示。首选有依据的原生类型，其次是可逆的逻辑值载体，未解码数据使用源表示封装。Sink 探测实际目标列、扩展、输入函数和会话能力；不满足要求时返回阻断原因，保留用户管理目标 DDL 的权责。
4. **Web 和执行器使用真实目标能力。** 字段预览入口是 `POST /api/compatibility/preview`，需核对推荐声明、实际列、表示类别和资格结果。任务固定映射及指纹，工作线程按事务生成参数化 SQL。写入、转换结果及 checkpoint 同事务提交；提交结果未知时先用目标持久状态判定，再决定重试或停止。旧任务迁移和全面切换仍由 #86、#87 跟踪。

原生读回区分等价、变化及未验证；逻辑载体和源表示封装分别验证完整性。载体无法提供可靠的键比较或目标索引语义时应阻断。保留这些分类是判断迁移质量和恢复安全的前提。[协议规格](docs/specs/type-conversion-protocol-v04.md) · [逐版本交付规则](docs/specs/type-conversion-v04-incremental-delivery.md)

## 从哪里读代码

| 要做的工作 | 从这里开始 |
| --- | --- |
| 改事件格式、定义指纹或 JSONL 重放 | `crates/change_event/src/protocol_v04.rs` 及同 crate 的验证和读写代码。根目录的 `change-events.jsonl` 是编译进测试的兼容夹具。 |
| 改 MySQL 日志采集、快照或写入 | `crates/mysql_5_7`、`mysql_8_0`、`mysql_8_4` 各自提供版本行为；共享边界在 `crates/mysql_source_contract` 和 `crates/mysql_sink_contract`。 |
| 改 PostgreSQL 采集、探测、SQL 或 checkpoint | `crates/postgresql_15/src/{capture,schema,sql,checkpoint}.rs`。16/17 复用部分 PG 运行时，分别从各自的 `src/lib.rs` 注入版本规则；共享代码的改动须验证受影响的版本。 |
| 改 Web、任务或恢复 | `crates/web_ui/src/api.rs`、`registry.rs`、`catalog.rs`、`tasks.rs`、`task_worker.rs`。SQLite 控制面和迁移也在这个 crate。 |
| 运行独立采集或写入 | `src/main.rs`（MySQL 采集 CLI）、`src/bin/cdc-mysql-sink.rs`、PostgreSQL 适配器和 `examples/`。普通 SQL 与日志协议连接是不同边界；沿用适配器已有驱动与 SQLx 参数绑定方式。 |
| 改验收逻辑 | `tests/fixtures/`、`tests/v04_six_version_offline_matrix.rs`、`tests/qualification_matrix.rs`、`tests/support/type_qualification_evidence.rs`。类型名册与套件分别由 `scripts/type-inventory.json`、`scripts/test-matrix.json`、`scripts/qualification-matrix.json` 管理。 |

## #83 接手清单

2026-11-29 核实了 #83 仍开放。11 月 24 日的证据已归档到清理机器的系统临时目录，文件名为 `cdc-qualification-evidence-8ccbc8ed5fad4963b245cdc8d3ab1838.zip`。最有用的入口是归档中的 `target/qualification/issue-83-six-source-*/types.json` 和 `target/test-results/` 下的套件摘要。证据导入会校验工作区相对路径。需要核对单条历史回执时，按 ZIP 中记录的原路径恢复所需文件。系统临时目录可被清理，正式验收应重新产出回执。历史资料中的 `data/qualification-archive/` 是本机保留的证据库。

截至 11 月 24 日最后一批已核实的实库运行，MySQL 三个来源已有写入 PG15 的 DML 证据；PG15、16、17 三个来源到 PG15 的全目录实库路线均通过。三条 PG 路线分别覆盖 673、635、639 个目录类型身份。六来源报告中，PG15 的 411 条声明有值保留记录，90 条有源表示载体记录。各分母不同，不要将这些数字加总为一次完整资格。PG15 已实测 COMMIT 请求丢失和响应丢失。28 字段断线恢复套件最近一次通过耗时约 169 秒。

这次基线保留了此前在工作树中的功能与测试，包括重映射目标表后的载体读回、跨版本全目录写入、CommitUnknown 注入、证据导入和预览。旧的 36 方向总报告仍有 1,206 个 Sink 组合缺口（共 2,016），全类型资格尚未成立。清理后重新运行脚本生成证据；这些计数只对应归档中的实测范围。

1. 用下方 28 字段套件验证当前代码。对照 `crates/web_ui/src/runtime_tests.rs` 中的 `assert_pg15_offline_catalog_plan` 和 `record_pg15_catalog_insert_evidence`。旧全目录审计三条路线均缺少逐目录类型的 `sink.offline` 记录。当前代码已加入保存探测后的重放、SQL/参数比对及同一批表的预览；需在三个完整来源上重新取证。独立预览与实库使用不同目录快照时，每个 PG 版本曾有 22 个自定义类型的摘要不匹配。
2. 核对历史证据所绑定的源版本、精确列、声明/定义摘要、目标版本与探测摘要。逐项核实长度、精度、scale、时区等适用参数轴是否真的经过推荐、预检、参数写入和读回；缺哪项就在对应版本补一条能失败的纵向用例。单个类型 ID 或一个成功的 INSERT 不覆盖全部参数轴。
3. 验收 PG15 的回滚、重复投递、重启和提交不确定性，入口是 `tests/v04_pg15_commit_recovery_live.rs` 和 `crates/postgresql_15/tests/live_builtin_capture.rs`。核对业务行、持久化转换结果、checkpoint 是否一致。
4. 在新报告中列出六来源逐声明与动态目录的实测结果、阻断理由和剩余缺口。所有 #83 条件满足后才关闭该票并推进 #97。暂时没有各 MySQL 版本的第二个独立实例；同版本路线按已批准规则报告组件组合，独立实库 Web 路线标为待验证。

## 票据顺序

| 目标 | 类型领域票 | 版本资格票 |
| --- | --- | --- |
| PostgreSQL 15 | #91–96，已关闭 | #83，当前 |
| PostgreSQL 16 | #97–102 | #84 |
| PostgreSQL 17 | #103–108 | #85 |
| MySQL 5.7 | #109–114 | #80 |
| MySQL 8.0 | #115–120 | #81 |
| MySQL 8.4 | #121–126 | #82 |

贯通样例 #75 和 Source 票 #76–79 已关闭。六个版本门之后是 Web 固定和旧任务迁移 #86、生产切换 #87、36 方向离线矩阵 #88，以及最终实库验收 #89。查当前依赖用 [票据图](docs/specs/type-conversion-v04-ticket-map.md) 和 [GitHub Issues](https://github.com/songyuhao95/database_sync_tool/issues)。GitHub 遇网络波动，可隔 3 秒重试；重试写操作前先核对上次是否已经生效。

## 启动与验证

2026-11-29 基线验证通过了 `cargo fmt --all -- --check` 和 `cargo test --workspace --locked --quiet`。工作区测试通过 496 项，失败 0 项，跳过 243 项。实库资格需要另运行相应套件。

从仓库根目录执行。Cargo workspace 使用 Rust 2024 edition，最低版本见 `Cargo.toml` 的 `rust-version`，依赖版本以 `Cargo.lock` 为准。Web 默认监听 `127.0.0.1:8080`。本机控制面数据库默认为 `data/web-ui.sqlite`，密钥默认同名 `.key`，备份和恢复要配套。

```powershell
cargo run --locked -p web_ui --bin cdc-web
cargo run --locked --bin cdc-binlog-tail -- --help
```

在独立的 PowerShell 窗口执行以下命令。实库测试会创建和清理表、库、复制槽等夹具，只指向测试实例；登录参数来自本机忽略的 `scripts/test.txt` 或进程环境，变量名可在对应套件的 `required_env` 查到。套件输出位于 `target/test-results/<run-id>/`。

```powershell
cargo fmt --all -- --check
cargo test --workspace --locked
./scripts/test.ps1 -List
./scripts/test.ps1 -Live -ConfigFile ./scripts/test.txt -SuiteId postgresql_15.web_28_field_source_recovery_assessment
./scripts/test.ps1 -Live -ConfigFile ./scripts/test.txt -SuiteId postgresql_15.web_all_builtin_types_self_sink,postgresql_16.web_all_builtin_types_to_postgresql_15,postgresql_17.web_all_builtin_types_to_postgresql_15
./scripts/qualify.ps1 -Live -ConfigFile ./scripts/test.txt
```

最后一条会运行整套资格验收。查看 `target/qualification/<run-id>/summary.json` 中的 `type_inventory_complete`、`live_qualified`、`all_types_live_qualified`，再对照 `types.json`、目录路线审计、预览回执和失败套件日志。离线 6×6 矩阵、Web 预览、实库读回、恢复验证各有独立证据。

## 开发习惯与建议技能（Suggested skills）

- 用 `ask-matt` 从已批准票据进入 `implement`。按 `tdd` 在已约定的公共入口重现一个失败，完成最小改动，运行定向验证。涉及多个版本时，再补受影响的矩阵或实库路线。
- 沿 Source → Change Event → Sink 的职责边界修改。保持一个版本一个适配器；只有语义和版本约束一致时才提取共用代码。SQL 值用参数，标识符按目标方规则校验和引用。错误需带够定位的信息并隐去凭据。
- 在票据上写清样例、预期、实测、适用范围。完成后用 `code-review` 对固定基准并行做 Standards 和 Spec 两轴审查，单票提交并登记证据。处理间歇失败或慢测试用 `diagnosing-bugs`；记录下一次交接时用 `handoff` 更新本页。
- 运行生成的 `target/`、资格报告、本机连接配置、Web 状态与密钥不入 Git。`tests/fixtures/`、锁文件、迁移 SQL、类型与测试矩阵是版本化输入，应随相关代码评审。
