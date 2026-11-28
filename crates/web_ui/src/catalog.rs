//! Read-only database discovery for configuring a Replication Route.
use crate::{
    Store,
    auth::admin,
    error::{Error, Result},
    model::Metadata,
    registry::{SinkRegistry, SourceRegistry},
    secrets,
};
use mysql_driver::{Conn, OptsBuilder, prelude::Queryable};
use rusqlite::OptionalExtension;
use serde::{Deserialize, Serialize};
use sqlx::{
    Connection as _, PgConnection, Row as _,
    postgres::{PgConnectOptions, PgSslMode},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    time::Duration,
};

fn postgres_block_on<F>(runtime: &tokio::runtime::Runtime, future: F) -> F::Output
where
    F: std::future::Future + Send,
    F::Output: Send,
{
    if tokio::runtime::Handle::try_current().is_ok() {
        std::thread::scope(|scope| {
            scope
                .spawn(|| runtime.block_on(future))
                .join()
                .expect("PostgreSQL catalog worker panicked")
        })
    } else {
        runtime.block_on(future)
    }
}

#[derive(Clone, Copy, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub(crate) enum EndpointRole {
    Source,
    Sink,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct CatalogQuery {
    pub role: EndpointRole,
    pub schema: Option<String>,
    pub database: Option<String>,
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct CatalogColumn {
    pub name: String,
    pub column_type: String,
    pub nullable: bool,
    pub extra: String,
    pub collation: Option<String>,
    pub default_value: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct CatalogTable {
    pub schema: String,
    pub name: String,
    pub engine: String,
    pub columns: Vec<CatalogColumn>,
    pub primary_key: Vec<String>,
    #[serde(skip)]
    pub unique_index_key_columns: BTreeSet<String>,
    #[serde(skip)]
    pub has_unique_expression_index: bool,
    #[serde(skip)]
    pub unique_singleton_full_value_columns: BTreeSet<String>,
}

impl CatalogTable {
    pub fn unavailable_reason(&self) -> Option<&'static str> {
        if !self.engine.eq_ignore_ascii_case("InnoDB")
            && !self.engine.eq_ignore_ascii_case("PostgreSQL")
        {
            return Some("仅支持 InnoDB 或 PostgreSQL 普通表");
        }
        if self.primary_key.is_empty() {
            return Some("需要主键");
        }
        if self.columns.is_empty() {
            return Some("无法读取列定义");
        }
        None
    }
}

struct MysqlUniqueIndexMetadata {
    key_columns: Vec<(String, String)>,
    tables_with_expression_indexes: BTreeSet<String>,
}

fn mysql_unique_index_metadata(
    rows: impl IntoIterator<Item = (String, Option<String>)>,
) -> MysqlUniqueIndexMetadata {
    let mut metadata = MysqlUniqueIndexMetadata {
        key_columns: Vec::new(),
        tables_with_expression_indexes: BTreeSet::new(),
    };
    for (table_name, column_name) in rows {
        if let Some(column_name) = column_name {
            metadata.key_columns.push((table_name, column_name));
        } else {
            metadata.tables_with_expression_indexes.insert(table_name);
        }
    }
    metadata
}

#[derive(Serialize)]
pub(crate) struct Catalog {
    pub revision: i64,
    pub server_uuid: String,
    pub database: Option<String>,
    pub metadata: Metadata,
    pub schemas: Vec<String>,
    pub tables: Vec<CatalogTable>,
}

pub(crate) struct CatalogConnection {
    pub revision: i64,
    pub server_uuid: String,
    pub source_identity: Option<change_event::Source>,
    pub database: Option<String>,
    pub metadata: Metadata,
    pub source_type_catalog: Option<postgresql_15::SourceTypeCatalog>,
    kind: String,
    version: String,
    conn: CatalogBackend,
}

enum CatalogBackend {
    Mysql(Conn),
    Postgresql {
        runtime: Option<tokio::runtime::Runtime>,
        conn: PgConnection,
    },
}
impl Drop for CatalogBackend {
    fn drop(&mut self) {
        if let CatalogBackend::Postgresql { runtime, .. } = self
            && let Some(runtime) = runtime.take()
            && tokio::runtime::Handle::try_current().is_ok()
        {
            let _ = std::thread::spawn(move || drop(runtime)).join();
        }
    }
}

impl Store {
    #[cfg(test)]
    pub(crate) fn catalog_connection(
        &self,
        actor: i64,
        id: &str,
        role: EndpointRole,
    ) -> Result<CatalogConnection> {
        self.catalog_connection_for_database(actor, id, role, None)
    }

    pub(crate) fn catalog_connection_for_database(
        &self,
        actor: i64,
        id: &str,
        role: EndpointRole,
        requested_database: Option<&str>,
    ) -> Result<CatalogConnection> {
        // Release the SQLite lock before doing network I/O.
        let (kind, host, port, version, database, username, password, revision) = {
            let conn = self.db()?;
            admin(&conn, actor)?;
            let kind: String = conn
                .query_row("SELECT kind FROM instances WHERE id=?1", [id], |r| r.get(0))
                .optional()?
                .ok_or(Error::NotFound)?;
            let field = if role == EndpointRole::Source {
                "reader"
            } else {
                "writer"
            };
            let (host, port, version, default_database, databases_json, username, sealed, revision): (String, u16, String, String, String, String, Option<Vec<u8>>, i64) = conn.query_row(
                &format!("SELECT host,port,version,database_name,database_names_json,{field}_username,{field}_secret,revision FROM instances WHERE id=?1"), [id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?, r.get(5)?, r.get(6)?, r.get(7)?)),
            ).optional()?.ok_or(Error::NotFound)?;
            let configured_databases: Vec<String> = serde_json::from_str(&databases_json)
                .unwrap_or_else(|_| {
                    if default_database.is_empty() {
                        Vec::new()
                    } else {
                        vec![default_database.clone()]
                    }
                });
            let database = if kind == "postgresql" {
                let selected = requested_database
                    .map(str::to_owned)
                    .or_else(|| configured_databases.first().cloned())
                    .ok_or(Error::Invalid("PostgreSQL 实例尚未配置连接数据库"))?;
                if !configured_databases.iter().any(|value| value == &selected) {
                    return Err(Error::Invalid("所选 PostgreSQL 连接数据库未在实例配置中"));
                }
                selected
            } else {
                String::new()
            };
            let sealed = sealed.ok_or(Error::Invalid(
                "请先为源实例配置读取账号，为目的实例配置写入账号",
            ))?;
            let password = secrets::unseal(&self.cipher, &sealed, &format!("{id}:{field}"))?;
            (
                kind, host, port, version, database, username, password, revision,
            )
        };
        let registered = match role {
            EndpointRole::Source => SourceRegistry.find(&kind, &version),
            EndpointRole::Sink => SinkRegistry.find(&kind, &version),
        }
        .ok_or(Error::Invalid("Web 未注册该数据库连接器"))?;
        if kind == "postgresql" {
            let probe_kind = kind.clone();
            let probe_version = version.clone();
            let database_for_connection = database.clone();
            let source_role = role == EndpointRole::Source;
            let (runtime, conn, metadata, source_type_catalog, source_identity) =
                std::thread::spawn(move || {
                    let runtime = tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()
                        .map_err(|_| Error::Internal)?;
                    let metadata = match version.as_str() {
                        "15" => runtime.block_on(postgresql_15::metadata(
                            &host,
                            port,
                            &database_for_connection,
                            &username,
                            &password,
                        )),
                        "16" => runtime.block_on(postgresql_16::metadata(
                            &host,
                            port,
                            &database_for_connection,
                            &username,
                            &password,
                        )),
                        "17" => runtime.block_on(postgresql_17::metadata(
                            &host,
                            port,
                            &database_for_connection,
                            &username,
                            &password,
                        )),
                        _ => return Err(Error::Invalid("未注册的 PostgreSQL SourceAdapter")),
                    }
                    .map_err(|_| Error::Invalid("读取 PostgreSQL 配置失败，请检查账号权限"))?;
                    let source_identity = if source_role {
                        let config = postgresql_15::Config::new(
                            &host,
                            port,
                            &database_for_connection,
                            &username,
                            &password,
                            "",
                            "",
                        );
                        Some(
                            runtime
                                .block_on(postgresql_15::identify_source_for_version(
                                    &config,
                                    version.parse().map_err(|_| Error::Internal)?,
                                ))
                                .map_err(|_| {
                                    Error::Invalid(
                                        "读取 PostgreSQL Source 身份失败，请检查复制账号权限",
                                    )
                                })?,
                        )
                    } else {
                        None
                    };
                    let options = PgConnectOptions::new()
                        .host(&host)
                        .port(port)
                        .database(&database_for_connection)
                        .username(&username)
                        .password(&password)
                        .ssl_mode(PgSslMode::Prefer);
                    let conn = runtime
                        .block_on(PgConnection::connect_with(&options))
                        .map_err(|_| {
                            Error::Invalid("数据库连接失败，请检查实例地址和对应账号权限")
                        })?;
                    let mut conn = conn;
                    let source_type_catalog = if source_role {
                        Some(
                            runtime
                                .block_on(postgresql_15::source_type_catalog(&mut conn))
                                .map_err(|_| {
                                    Error::Invalid("读取 PostgreSQL 类型目录失败，请检查账号权限")
                                })?,
                        )
                    } else {
                        None
                    };
                    Ok::<_, Error>((
                        runtime,
                        conn,
                        metadata,
                        source_type_catalog,
                        source_identity,
                    ))
                })
                .join()
                .map_err(|_| Error::Internal)??;
            return Ok(CatalogConnection {
                revision,
                server_uuid: format!("postgresql:{id}"),
                source_identity,
                database: Some(database),
                metadata: Metadata::Postgresql(metadata),
                source_type_catalog,
                kind: probe_kind,
                version: probe_version,
                conn: CatalogBackend::Postgresql {
                    runtime: Some(runtime),
                    conn,
                },
            });
        }
        if registered.identity.kind != "mysql" {
            return Err(Error::Invalid("Web 同步任务不支持该数据库类型"));
        }
        let mut conn = Conn::new(
            OptsBuilder::new()
                .ip_or_hostname(Some(host.clone()))
                .tcp_port(port)
                .user(Some(username.clone()))
                .pass(Some(password.clone()))
                .tcp_connect_timeout(Some(Duration::from_secs(3)))
                .read_timeout(Some(Duration::from_secs(5)))
                .write_timeout(Some(Duration::from_secs(5))),
        )
        .map_err(|_| Error::Invalid("数据库连接失败，请检查实例地址和对应账号权限"))?;
        let (actual_version, log_bin, format, row_image, gtid, server_uuid): (String,u8,String,String,String,String) = conn.query_first(
            "SELECT @@version,@@GLOBAL.log_bin,@@GLOBAL.binlog_format,@@GLOBAL.binlog_row_image,@@GLOBAL.gtid_mode,@@server_uuid")
            .map_err(|_| Error::Invalid("读取数据库配置失败，请检查账号权限"))?.ok_or(Error::Invalid("未获得数据库配置"))?;
        if !actual_version.starts_with(&format!("{version}.")) {
            return Err(Error::Invalid("实际 MySQL 版本与实例配置不符"));
        }
        if role == EndpointRole::Sink {
            conn.query_drop("SET SESSION time_zone = '+00:00'")
                .map_err(|_| Error::Invalid("设置目的端会话时区失败"))?;
            conn.query_drop(
                "SET SESSION sql_mode = 'STRICT_ALL_TABLES,NO_ENGINE_SUBSTITUTION,NO_AUTO_VALUE_ON_ZERO'",
            )
            .map_err(|_| Error::Invalid("设置目的端会话 SQL 模式失败"))?;
        }
        Ok(CatalogConnection {
            revision,
            server_uuid,
            source_identity: None,
            database: None,
            metadata: Metadata::Mysql {
                server_version: actual_version,
                log_bin: log_bin != 0,
                binlog_format: format,
                binlog_row_image: row_image,
                gtid_mode: gtid,
            },
            source_type_catalog: None,
            kind,
            version,
            conn: CatalogBackend::Mysql(conn),
        })
    }

    pub(crate) fn catalog(&self, actor: i64, id: &str, query: CatalogQuery) -> Result<Catalog> {
        let mut db =
            self.catalog_connection_for_database(actor, id, query.role, query.database.as_deref())?;
        let schemas = db.schemas()?;
        let tables = if let Some(schema) = query.schema {
            if !schemas.contains(&schema) {
                return Err(Error::Invalid("数据库不存在或当前账号无权访问"));
            }
            db.tables(&schema)?
        } else {
            Vec::new()
        };
        Ok(Catalog {
            revision: db.revision,
            server_uuid: db.server_uuid,
            database: db.database,
            metadata: db.metadata,
            schemas,
            tables,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mysql_unique_index_expression_rows_keep_membership_unknown() {
        let rows = vec![
            ("items".to_owned(), Some("id".to_owned())),
            ("items".to_owned(), None),
        ];
        let metadata = mysql_unique_index_metadata(rows);
        assert_eq!(
            metadata.key_columns,
            vec![("items".to_owned(), "id".to_owned())]
        );
        assert!(metadata.tables_with_expression_indexes.contains("items"));
    }
}

impl CatalogConnection {
    pub(crate) fn probe_target(
        &mut self,
        schema: &str,
        table: &str,
        column: &str,
    ) -> Result<change_event::TargetCapabilityProbe> {
        let column = column.to_owned();
        self.probe_targets(schema, table, std::slice::from_ref(&column))?
            .remove(&column)
            .ok_or(Error::Internal)
    }

    pub(crate) fn probe_targets(
        &mut self,
        schema: &str,
        table: &str,
        columns: &[String],
    ) -> Result<BTreeMap<String, change_event::TargetCapabilityProbe>> {
        if columns.is_empty() {
            return Ok(BTreeMap::new());
        }
        let probes = match (self.kind.as_str(), self.version.as_str()) {
            ("mysql", "5.7") => match &mut self.conn {
                CatalogBackend::Mysql(conn) => {
                    mysql_5_7::probe_targets_with_connection(conn, schema, table, columns)
                }
                CatalogBackend::Postgresql { .. } => return Err(Error::Internal),
            },
            ("mysql", "8.0") => match &mut self.conn {
                CatalogBackend::Mysql(conn) => {
                    mysql_8_0::probe_targets_with_connection(conn, schema, table, columns)
                }
                CatalogBackend::Postgresql { .. } => return Err(Error::Internal),
            },
            ("mysql", "8.4") => match &mut self.conn {
                CatalogBackend::Mysql(conn) => {
                    mysql_8_4::probe_targets_with_connection(conn, schema, table, columns)
                }
                CatalogBackend::Postgresql { .. } => return Err(Error::Internal),
            },
            ("postgresql", target_version) => {
                let (runtime, conn) = match &mut self.conn {
                    CatalogBackend::Postgresql { runtime, conn } => {
                        (runtime.as_ref().expect("catalog runtime"), conn)
                    }
                    CatalogBackend::Mysql(_) => return Err(Error::Internal),
                };
                postgres_block_on(runtime, async {
                    postgresql_15::probe_targets_on_connection_for_version(
                        conn,
                        schema,
                        table,
                        columns,
                        target_version,
                    )
                    .await
                })
            }
            _ => return Err(Error::Invalid("Web 未注册该数据库连接器")),
        }
        .map_err(|_| Error::Invalid("读取目的端能力与会话配置失败，请检查账号权限"))?;
        Ok(probes)
    }

    pub(crate) fn schemas(&mut self) -> Result<Vec<String>> {
        match &mut self.conn {
            CatalogBackend::Mysql(conn) => conn.query("SELECT SCHEMA_NAME FROM information_schema.SCHEMATA WHERE LOWER(SCHEMA_NAME) NOT IN ('information_schema','performance_schema','mysql','sys','cdc') ORDER BY SCHEMA_NAME")
                .map_err(|_| Error::Invalid("读取数据库列表失败，请检查账号权限")),
            CatalogBackend::Postgresql { runtime, conn } => postgres_block_on(
                runtime.as_ref().expect("catalog runtime"),
                async {
                    sqlx::query_scalar::<_, String>(
                        "SELECT schema_name FROM information_schema.schemata
                         WHERE schema_name NOT IN ('information_schema','pg_catalog','cdc')
                           AND schema_name NOT LIKE 'pg_toast%' AND schema_name NOT LIKE 'pg_temp_%'
                         ORDER BY schema_name",
                    )
                    .fetch_all(conn)
                    .await
                },
            )
                .map_err(|_| Error::Invalid("读取 PostgreSQL schema 列表失败，请检查账号权限")),
        }
    }

    pub(crate) fn tables(&mut self, schema: &str) -> Result<Vec<CatalogTable>> {
        self.tables_filtered(schema, None)
    }

    pub(crate) fn table(&mut self, schema: &str, table: &str) -> Result<Option<CatalogTable>> {
        Ok(self
            .tables_filtered(schema, Some(table))?
            .into_iter()
            .next())
    }

    fn tables_filtered(
        &mut self,
        schema: &str,
        table_filter: Option<&str>,
    ) -> Result<Vec<CatalogTable>> {
        let CatalogBackend::Mysql(conn) = &mut self.conn else {
            return self.postgresql_tables(schema, table_filter);
        };
        let rows: Vec<(String,String)> = conn.exec(
            "SELECT TABLE_NAME,COALESCE(ENGINE,'') FROM information_schema.TABLES WHERE TABLE_SCHEMA=? AND TABLE_TYPE='BASE TABLE' AND (? IS NULL OR TABLE_NAME=?) ORDER BY TABLE_NAME", (schema,table_filter,table_filter))
            .map_err(|_| Error::Invalid("读取表列表失败，请检查账号权限"))?;
        let mut tables: BTreeMap<String, CatalogTable> = rows
            .into_iter()
            .map(|(name, engine)| {
                (
                    name.clone(),
                    CatalogTable {
                        schema: schema.into(),
                        name,
                        engine,
                        columns: vec![],
                        primary_key: vec![],
                        unique_index_key_columns: BTreeSet::new(),
                        has_unique_expression_index: false,
                        unique_singleton_full_value_columns: BTreeSet::new(),
                    },
                )
            })
            .collect();
        type ColumnRow = (
            String,
            String,
            String,
            String,
            String,
            Option<String>,
            Option<String>,
        );
        let columns: Vec<ColumnRow> = conn.exec(
            "SELECT TABLE_NAME,COLUMN_NAME,COLUMN_TYPE,IS_NULLABLE,EXTRA,COLLATION_NAME,COLUMN_DEFAULT FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=? AND (? IS NULL OR TABLE_NAME=?) ORDER BY TABLE_NAME,ORDINAL_POSITION", (schema,table_filter,table_filter))
            .map_err(|_| Error::Invalid("读取列定义失败，请检查账号权限"))?;
        for (table, name, column_type, nullable, extra, collation, default_value) in columns {
            if let Some(table) = tables.get_mut(&table) {
                table.columns.push(CatalogColumn {
                    name,
                    column_type,
                    nullable: nullable == "YES",
                    extra,
                    collation,
                    default_value,
                });
            }
        }
        let keys: Vec<(String,String)> = conn.exec(
            "SELECT TABLE_NAME,COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND INDEX_NAME='PRIMARY' AND (? IS NULL OR TABLE_NAME=?) ORDER BY TABLE_NAME,SEQ_IN_INDEX", (schema,table_filter,table_filter))
            .map_err(|_| Error::Invalid("读取主键失败，请检查账号权限"))?;
        for (table, column) in keys {
            if let Some(table) = tables.get_mut(&table) {
                table.primary_key.push(column);
            }
        }
        let unique_columns: Vec<(String, Option<String>)> = conn.exec(
            "SELECT TABLE_NAME,COLUMN_NAME FROM information_schema.STATISTICS WHERE TABLE_SCHEMA=? AND NON_UNIQUE=0 AND (? IS NULL OR TABLE_NAME=?) ORDER BY TABLE_NAME,INDEX_NAME,SEQ_IN_INDEX",
            (schema, table_filter, table_filter),
        )
        .map_err(|_| Error::Invalid("读取唯一索引失败，请检查账号权限"))?;
        let unique_index_metadata = mysql_unique_index_metadata(unique_columns);
        for (table_name, column_name) in unique_index_metadata.key_columns {
            if let Some(table) = tables.get_mut(&table_name) {
                table.unique_index_key_columns.insert(column_name);
            }
        }
        for table_name in unique_index_metadata.tables_with_expression_indexes {
            if let Some(table) = tables.get_mut(&table_name) {
                table.has_unique_expression_index = true;
            }
        }
        Ok(tables.into_values().collect())
    }

    fn postgresql_tables(
        &mut self,
        schema: &str,
        table_filter: Option<&str>,
    ) -> Result<Vec<CatalogTable>> {
        let CatalogBackend::Postgresql { runtime, conn } = &mut self.conn else {
            unreachable!()
        };
        postgres_block_on(runtime.as_ref().expect("catalog runtime"), async {
            let names = sqlx::query_scalar::<_, String>(
                "SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                     WHERE n.nspname=$1 AND c.relkind='r' AND c.relpersistence='p'
                       AND ($2::text IS NULL OR c.relname=$2)
                     ORDER BY c.relname",
            )
            .bind(schema)
            .bind(table_filter)
            .fetch_all(&mut *conn)
            .await
            .map_err(|_| Error::Invalid("读取 PostgreSQL 表列表失败，请检查账号权限"))?;
            let mut tables: BTreeMap<String, CatalogTable> = names
                .into_iter()
                .map(|name| {
                    (
                        name.clone(),
                        CatalogTable {
                            schema: schema.into(),
                            name,
                            engine: "PostgreSQL".into(),
                            columns: vec![],
                            primary_key: vec![],
                            unique_index_key_columns: BTreeSet::new(),
                            has_unique_expression_index: false,
                            unique_singleton_full_value_columns: BTreeSet::new(),
                        },
                    )
                })
                .collect();
            let columns = sqlx::query(
                "SELECT c.table_name,c.column_name,
                            CASE
                              WHEN t.typtype='e' THEN 'enum(' || (
                                SELECT string_agg(
                                  chr(39) || replace(
                                    replace(e.enumlabel, chr(92), chr(92)||chr(92)),
                                    chr(39), chr(39)||chr(39)
                                  ) || chr(39),
                                  ',' ORDER BY e.enumsortorder
                                )
                                  FROM pg_enum e WHERE e.enumtypid=a.atttypid
                              ) || ')'
                              WHEN tn.nspname='pg_catalog' AND t.typtype='c' THEN
                                pg_catalog.quote_ident(tn.nspname)||'.'||pg_catalog.quote_ident(t.typname)
                              WHEN tn.nspname='pg_catalog' THEN pg_catalog.format_type(a.atttypid,a.atttypmod)
                              WHEN t.typtype='b' AND t.typelem<>0 AND t.typcategory='A' THEN
                                pg_catalog.quote_ident(element_ns.nspname)||'.'||pg_catalog.quote_ident(element.typname)||
                                CASE WHEN a.atttypmod<0 THEN '' ELSE
                                  substring(pg_catalog.format_type(element.oid,a.atttypmod) from
                                    char_length(pg_catalog.format_type(element.oid,-1))+1)
                                END||'[]'
                              ELSE pg_catalog.quote_ident(tn.nspname)||'.'||pg_catalog.quote_ident(t.typname)||
                                CASE WHEN a.atttypmod<0 THEN '' ELSE
                                  substring(pg_catalog.format_type(a.atttypid,a.atttypmod) from
                                    char_length(pg_catalog.format_type(a.atttypid,-1))+1)
                                END
                            END AS column_type,
                            c.is_nullable,c.is_generated,c.collation_name,c.column_default
                     FROM information_schema.columns c
                     JOIN pg_namespace n ON n.nspname=c.table_schema
                     JOIN pg_class cl ON cl.relnamespace=n.oid AND cl.relname=c.table_name
                     JOIN pg_attribute a ON a.attrelid=cl.oid AND a.attname=c.column_name
                     JOIN pg_type t ON t.oid=a.atttypid
                     JOIN pg_namespace tn ON tn.oid=t.typnamespace
                     LEFT JOIN pg_type element ON element.oid=t.typelem
                     LEFT JOIN pg_namespace element_ns ON element_ns.oid=element.typnamespace
                     WHERE c.table_schema=$1 AND ($2::text IS NULL OR c.table_name=$2)
                     ORDER BY c.table_name,c.ordinal_position",
            )
            .bind(schema)
            .bind(table_filter)
            .fetch_all(&mut *conn)
            .await
            .map_err(|_| Error::Invalid("读取 PostgreSQL 字段失败，请检查账号权限"))?;
            for row in columns {
                let table_name: String = row.try_get("table_name").map_err(|_| Error::Internal)?;
                if let Some(table) = tables.get_mut(&table_name) {
                    let generated: String =
                        row.try_get("is_generated").map_err(|_| Error::Internal)?;
                    table.columns.push(CatalogColumn {
                        name: row.try_get("column_name").map_err(|_| Error::Internal)?,
                        column_type: row.try_get("column_type").map_err(|_| Error::Internal)?,
                        nullable: row
                            .try_get::<String, _>("is_nullable")
                            .map_err(|_| Error::Internal)?
                            == "YES",
                        extra: if generated == "ALWAYS" {
                            "generated".into()
                        } else {
                            String::new()
                        },
                        collation: row.try_get("collation_name").map_err(|_| Error::Internal)?,
                        default_value: row
                            .try_get("column_default")
                            .map_err(|_| Error::Internal)?,
                    });
                }
            }
            let keys = sqlx::query(
                "SELECT c.relname AS table_name,a.attname AS column_name
                     FROM pg_constraint p JOIN pg_class c ON c.oid=p.conrelid
                     JOIN pg_namespace n ON n.oid=c.relnamespace
                     CROSS JOIN LATERAL unnest(p.conkey) WITH ORDINALITY AS k(attnum,ord)
                     JOIN pg_attribute a ON a.attrelid=c.oid AND a.attnum=k.attnum
                     WHERE p.contype='p' AND n.nspname=$1
                       AND ($2::text IS NULL OR c.relname=$2)
                     ORDER BY c.relname,k.ord",
            )
            .bind(schema)
            .bind(table_filter)
            .fetch_all(&mut *conn)
            .await
            .map_err(|_| Error::Invalid("读取 PostgreSQL 主键失败，请检查账号权限"))?;
            for row in keys {
                let table_name: String = row.try_get("table_name").map_err(|_| Error::Internal)?;
                if let Some(table) = tables.get_mut(&table_name) {
                    table
                        .primary_key
                        .push(row.try_get("column_name").map_err(|_| Error::Internal)?);
                }
            }
            let unique_indexes = sqlx::query(
                "SELECT c.relname AS table_name,a.attname AS column_name,
                        k.attnum=0 AS expression_key,
                        COALESCE(k.attnum>0 AND i.indimmediate AND i.indnkeyatts=1 AND k.ord=1
                          AND i.indpred IS NULL AND i.indexprs IS NULL
                          AND access_method.amname='btree' AND a.attnotnull, FALSE)
                          AS singleton_full_value
                     FROM pg_catalog.pg_index i
                     JOIN pg_catalog.pg_class c ON c.oid=i.indrelid
                     JOIN pg_catalog.pg_class index_class ON index_class.oid=i.indexrelid
                     JOIN pg_catalog.pg_am access_method ON access_method.oid=index_class.relam
                     JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
                     CROSS JOIN LATERAL unnest(i.indkey::smallint[]) WITH ORDINALITY AS k(attnum,ord)
                     LEFT JOIN pg_catalog.pg_attribute a
                       ON a.attrelid=c.oid AND a.attnum=k.attnum AND k.attnum>0
                     WHERE i.indisunique AND i.indisvalid AND i.indisready AND i.indislive
                       AND k.ord<=i.indnkeyatts AND n.nspname=$1
                       AND ($2::text IS NULL OR c.relname=$2)
                     ORDER BY c.relname,k.ord",
            )
            .bind(schema)
            .bind(table_filter)
            .fetch_all(&mut *conn)
            .await
                .map_err(|_| Error::Invalid("读取 PostgreSQL 唯一索引失败，请检查账号权限"))?;
            for row in unique_indexes {
                let table_name: String = row.try_get("table_name").map_err(|_| Error::Internal)?;
                if let Some(table) = tables.get_mut(&table_name) {
                    let expression_key: bool =
                        row.try_get("expression_key").map_err(|_| Error::Internal)?;
                    let singleton_full_value: bool = row
                        .try_get("singleton_full_value")
                        .map_err(|_| Error::Internal)?;
                    if expression_key {
                        table.has_unique_expression_index = true;
                    } else if let Some(column_name) = row
                        .try_get::<Option<String>, _>("column_name")
                        .map_err(|_| Error::Internal)?
                    {
                        if singleton_full_value {
                            table
                                .unique_singleton_full_value_columns
                                .insert(column_name.clone());
                        }
                        table.unique_index_key_columns.insert(column_name);
                    }
                }
            }
            Ok(tables.into_values().collect())
        })
    }
}
