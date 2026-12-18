# Issue #69：六版本目标端类型转换事实

范围：MySQL 5.7、8.0、8.4 与 PostgreSQL 15、16、17；依据官方文档及当前 Sink SQL 代码。本文记录事实与协议缺口，不宣称任意两种原生类型可以互转，也不包含 live 执行证据。MySQL 5.7 的 `dev.mysql.com/refman/5.7` 已重定向到较新版本，以下使用 [Oracle 保存的 5.7 手册](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/index.html)。

## 目标端实际接受什么

| 目标版本 | 列赋值与显式转换的边界 |
| --- | --- |
| MySQL 5.7 | `INSERT/UPDATE` 按目标列定义解释输入；`CAST(expr AS type)` 仅接受文档列出的目标类别，并非任意列声明。例如可转 `DECIMAL`、`DATE`、`JSON`，不能据此推出 `CAST(? AS 任意自定义类型)`。[5.7 CAST](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/cast-functions.html)、[5.7 严格模式](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/sql-mode.html)。 |
| MySQL 8.0 / 8.4 | 同样要区分目标列赋值和有限的 `CAST` 目标列表；8.4 的空间类型 CAST 有指定的源/目标组合及版本差异，不是通用转换器。[8.0 CAST](https://dev.mysql.com/doc/refman/8.0/en/cast-functions.html)、[8.4 CAST](https://dev.mysql.com/doc/refman/8.4/en/cast-functions.html)。 |
| PostgreSQL 15 / 16 / 17 | 列赋值先看同型、再看 `pg_cast` 中允许赋值的 cast 或 `unknown` 字面量的目标类型输入函数，最后应用目标类型的长度/精度约束；显式 `CAST($n AS target)` 可调用仅允许显式使用的 cast，但已定型参数并不等于 `unknown` 字面量。字符串类型到其他类型通常有显式 I/O cast，实际输入仍须符合目标类型语法。[15 列赋值](https://www.postgresql.org/docs/15/typeconv-query.html)、[16 列赋值](https://www.postgresql.org/docs/16/typeconv-query.html)、[17 列赋值](https://www.postgresql.org/docs/17/typeconv-query.html)、[15 CREATE CAST](https://www.postgresql.org/docs/15/sql-createcast.html)、[16 CREATE CAST](https://www.postgresql.org/docs/16/sql-createcast.html)、[17 CREATE CAST](https://www.postgresql.org/docs/17/sql-createcast.html)。 |

参数化 SQL 传的是**值**，不是任意可移植的类型系统：PostgreSQL 扩展协议的 Parse/Bind 可指定参数类型 OID 与 text/binary 格式；某类型的 text 格式由其输入函数决定，复杂类型的 binary 格式可能随服务器版本变化。[PG15 协议](https://www.postgresql.org/docs/15/protocol-overview.html)、[PG15 参数消息](https://www.postgresql.org/docs/15/protocol-flow.html)。MySQL 预处理语句也以占位符传数据值，类型名、列名与函数名仍须由 Sink 构造、校验。[MySQL 5.7 安全客户端指导](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/secure-client-programming.html)。

## 三种表示必须分开

1. **目标原生语义值**：Sink 按目标类型可解析的文本、二进制参数或专用构造函数写入原生列。例如 MySQL `JSON` 列解析并验证 JSON 文本；MySQL 空间列可由 `ST_GeomFromWKB(WKB, SRID)` 构造；PG 数组、复合类型、范围有各自文本输入语法，扩展/UDT 依赖目标已安装的类型及输入函数。`bytea` 中存 WKB 仍只是字节，并非 PostGIS `geometry`。[MySQL 5.7 JSON](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/json.html)、[MySQL 8.4 WKB](https://dev.mysql.com/doc/refman/8.4/en/gis-wkb-functions.html)、[PG16 数组](https://www.postgresql.org/docs/16/arrays.html)、[PG17 复合类型](https://www.postgresql.org/docs/17/rowtypes.html)、[PG17 范围](https://www.postgresql.org/docs/17/rangetypes.html)、[PG17 UDT](https://www.postgresql.org/docs/17/xtypes.html)、[PG17 扩展](https://www.postgresql.org/docs/17/sql-createextension.html)。
2. **可逆 LogicalValue 载体**：在目标 `text`/`json`/`bytea` 等列中存带类型标记的公共值，回读后可恢复公共值；目标数据库并不因此具有原生数组、复合、空间或扩展类型的操作语义。当前 MySQL/PG Sink 的 `logical_value_json`/`recursive` 路径及回读检查即属此类。[MySQL Sink](../../crates/mysql_5_7/src/sql.rs)、[PG Sink](../../crates/postgresql_15/src/sql.rs)。
3. **仅源表示载体**：保存 `SourceRepresentationEnvelope` 的原始字节和来源证据，可回放或回收原始表示；未经目标类型解码器证明，不能把这些字节当作目标原生类型。PG 协议也明确复杂类型二进制格式的跨版本可移植性有限。[PG15 协议格式](https://www.postgresql.org/docs/15/protocol-overview.html)、[当前 PG Sink](../../crates/postgresql_15/src/sql.rs)。

PG 扩展类型尤其不能仅凭类型名成功写入：目标数据库必须装有对应扩展对象；`pg_type` 记录文本/二进制输入函数，扩展的服务端文件也必须可用。[PG17 扩展安装](https://www.postgresql.org/docs/17/sql-createextension.html)、[PG17 `pg_type`](https://www.postgresql.org/docs/17/catalog-pg-type.html)。

## 成功写入不等于值未变

- MySQL 5.7/8.0/8.4 向整数或 `DECIMAL` 列赋小数可能成功并舍入；严格模式下小数部分舍入仍不一定报错，但通常给 note/warning。[5.7 舍入](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/precision-math-rounding.html)、[8.0 舍入](https://dev.mysql.com/doc/refman/8.0/en/precision-math-rounding.html)、[8.4 舍入](https://dev.mysql.com/doc/refman/8.4/en/precision-math-rounding.html)。时间小数秒缩窄则可能**无 warning** 地舍入；8.0/8.4 的 `TIME_TRUNCATE_FRACTIONAL` 模式会改为截断。5.7 文档明确说这种舍入不受 `sql_mode` 影响。[5.7 小数秒](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/fractional-seconds.html)、[8.0 小数秒](https://dev.mysql.com/doc/refman/8.0/en/fractional-seconds.html)、[8.4 小数秒](https://dev.mysql.com/doc/refman/8.4/en/fractional-seconds.html)。
- PostgreSQL `numeric(p,s)` 会按 scale 舍入，超出允许整数位才报错；`jsonb` 会丢弃输入文本的空白、键顺序和重复键（保留最后一个），`json` 的表现不同。成功 CAST/INSERT 因而不能证明原文或数值逐字节不变。[PG15 numeric](https://www.postgresql.org/docs/15/datatype-numeric.html)、[PG15 JSON](https://www.postgresql.org/docs/15/datatype-json.html)。
- MySQL `SHOW WARNINGS`/warning count 属于当前会话、最近语句的诊断；若要依据 warning 决定回滚，须在每条 DML 后立即检查。InnoDB 与 PostgreSQL 的显式事务可以把 DML 和 checkpoint 放进同一提交；MySQL 某些错误只自动撤销当前语句，因此应用侧仍需回滚整个事务。[MySQL 8.4 warning](https://dev.mysql.com/doc/refman/8.4/en/show-warnings.html)、[MySQL 5.7 InnoDB 错误](https://docs.oracle.com/cd/E17952_01/mysql-5.7-en/innodb-error-handling.html)、[PG17 事务](https://www.postgresql.org/docs/17/tutorial-transactions.html)。

## 当前 Sink 代码对照与协议缺口

- [MySQL 5.7 Sink](../../crates/mysql_5_7/src/sql.rs)、[8.0 Sink](../../crates/mysql_8_0/src/sql.rs)、[8.4 Sink](../../crates/mysql_8_4/src/sql.rs) 均用参数化 DML/目标列赋值，连接设 UTC 和 `STRICT_ALL_TABLES`；每条 DML 后**已检查** `tx.warnings() != 0` 并返回错误。它们检查 InnoDB 表与 trigger，载体字段做回读；普通原生列没有逐值回读。5.7 空间写入构造 `SRID + WKB` 字节，8.0/8.4 使用 `ST_GeomFromWKB`；这些路径不能混称为通用原生字节写入。
- [PG15 Sink](../../crates/postgresql_15/src/sql.rs) 的代码还服务于 [PG16](../../crates/postgresql_16/src/lib.rs)/[PG17](../../crates/postgresql_17/src/lib.rs)。它绑定参数，部分值用 `CAST($n AS 经校验的目标类型)`，PostGIS 使用专用函数；对两种载体执行回读校验。当前 `Parameter::Structured` 通过 SQLx 的 `String` 绑定，`CustomBinary` 通过字节绑定；**必须以目标实际 cast/输入函数和驱动参数类型验证每种 UDT/扩展路径**，不能从 SQL 文本存在 `CAST` 推出必定成功。普通原生列的精度舍入、JSON 规范化等不由载体回读检查覆盖。
- [checkpoint 写入](../../crates/mysql_5_7/src/checkpoint.rs)、[PG checkpoint](../../crates/postgresql_15/src/checkpoint.rs) 将 DML 与 `cdc.log_info` 放入同一事务提交；执行失败在提交前退出。协议仍需为每个字段声明 `native`、`logical_value_carrier` 或 `source_representation_carrier`，指定目标输入表达式、目标版本/扩展/会话前提、可观察的值变化，以及成功、warning、失败时的事务结果。**仅依赖目标数据库自动转换，无法保证“所有类型原生兼容”或“成功即无损”。**
