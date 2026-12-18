pub(crate) mod decoder {
    use crate::{Result, catalog::Table, cursor, invalid, types, validate_change_event};
    use change_event::{
        ChangeTransaction, ColumnDatum, ConnectorIdentity, Datum, Operation, RowChange,
        ServerBuildIdentity, Source, SourceCursor, SourceRepresentationContext,
        SourceRepresentationEnvelope, SourceRepresentationFormat, V04ColumnDefinition,
        V04TableDefinition, V04Transaction, ValidatedTransaction, stable_digest,
    };
    use pg_walstream::{LogicalReplicationMessage as M, TupleData};
    use std::collections::{BTreeMap, HashMap, HashSet};
    struct Pending {
        xid: u32,
        final_lsn: u64,
        timestamp: i64,
        bytes: usize,
        rows: Vec<RowChange>,
    }
    pub(crate) struct Decoder {
        pub source: Source,
        server_build: ServerBuildIdentity,
        lc_monetary: String,
        database: String,
        tables: HashMap<u32, Table>,
        type_names: HashMap<u32, (String, String)>,
        type_catalog: crate::SourceTypeCatalog,
        definition_cursor: SourceCursor,
        seen: HashSet<u32>,
        pending: Option<Pending>,
        previous_end: u64,
        max_bytes: usize,
    }

    pub(crate) struct DecoderConfig {
        pub source: Source,
        pub server_build: ServerBuildIdentity,
        pub lc_monetary: String,
        pub database: String,
        pub tables: HashMap<u32, Table>,
        pub type_names: HashMap<u32, (String, String)>,
        pub type_catalog: crate::SourceTypeCatalog,
        pub definition_cursor: SourceCursor,
        pub max_bytes: usize,
    }

    struct ImageContext<'a> {
        source: &'a Source,
        server_build: &'a ServerBuildIdentity,
        lc_monetary: &'a str,
        type_catalog: &'a crate::SourceTypeCatalog,
        source_cursor: &'a change_event::SourceCursor,
    }

    impl Decoder {
        pub fn new(config: DecoderConfig) -> Self {
            Self {
                source: config.source,
                server_build: config.server_build,
                lc_monetary: config.lc_monetary,
                database: config.database,
                tables: config.tables,
                type_names: config.type_names,
                type_catalog: config.type_catalog,
                definition_cursor: config.definition_cursor,
                seen: HashSet::new(),
                pending: None,
                previous_end: 0,
                max_bytes: config.max_bytes,
            }
        }

        pub(crate) fn v04_transaction(
            &self,
            transaction: ValidatedTransaction,
        ) -> Result<V04Transaction> {
            let mut definitions = Vec::new();
            let mut references = Vec::new();
            let version = self.source.version.split('.').next().unwrap_or("15");
            for row in &transaction.transaction().changes {
                let mut matching = self
                    .tables
                    .values()
                    .filter(|table| table.schema == row.schema && table.name == row.table);
                let table = matching
                    .next()
                    .ok_or_else(|| invalid("v0.4 source table definition is missing"))?;
                if matching.next().is_some() {
                    return Err(invalid("v0.4 source table definition is ambiguous"));
                }
                let columns = table
                    .columns
                    .iter()
                    .enumerate()
                    .map(|(ordinal, column)| {
                        let mapping =
                            crate::type_mapping::source_type_mapping_with_catalog_for_version(
                                version,
                                &column.native_type,
                                &self.type_catalog,
                            )
                            .map_err(|error| {
                                invalid(format!(
                                    "v0.4 source definition for {}.{}.{}: {error}",
                                    table.schema, table.name, column.name
                                ))
                            })?;
                        Ok(V04ColumnDefinition {
                            ordinal,
                            name: column.name.clone(),
                            native_type: column.native_type.clone(),
                            value_domain: match &mapping.logical_type {
                                change_event::LogicalType::Json { .. } if column.oid == 3802 => {
                                    Some(change_event::V04ValueDomain::JsonDecimalNumbers)
                                }
                                change_event::LogicalType::Date => Some(
                                    change_event::V04ValueDomain::DateYearsMinus4713To5874897OrInfinity,
                                ),
                                change_event::LogicalType::LocalDatetime { .. } => Some(
                                    change_event::V04ValueDomain::LocalDatetimeYearsMinus4713To294276OrInfinity,
                                ),
                                change_event::LogicalType::Instant { .. } => Some(
                                    change_event::V04ValueDomain::InstantYearsMinus4713To294276OrInfinity,
                                ),
                                change_event::LogicalType::CalendarInterval { .. }
                                    if matches!(version, "15" | "16") =>
                                {
                                    Some(change_event::V04ValueDomain::CalendarIntervalFinite)
                                }
                                _ => None,
                            },
                            source_type_identity: Some(format!(
                                "postgresql.pg_type.v1:{}:{}.{}:{}",
                                column.oid,
                                column.type_schema,
                                column.type_name,
                                column.type_definition_digest
                            )),
                            logical_type: Some(mapping.logical_type),
                            primary_key_ordinal: column.key,
                            unique_constraint_member: column.unique_key_member,
                            unique_singleton_full_value: column.unique_singleton_full_value,
                            nullable: column.nullable,
                            generated: false,
                            collation: None,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let definition = V04TableDefinition {
                    source: transaction.transaction().source.clone(),
                    database: row.database.clone(),
                    schema: row.schema.clone(),
                    table: row.table.clone(),
                    effective_cursor: self.definition_cursor.clone(),
                    codec_version: crate::type_mapping::mapping_version(version),
                    server_build: self.server_build.version.clone(),
                    environment_digest: stable_digest(&(
                        &self.server_build,
                        &self.lc_monetary,
                        &table.source_type_catalog_digest,
                        "pgoutput-v1/text/UTF8/ISO,YMD/iso_8601/UTC/hex/3/pg_catalog",
                    )),
                    columns,
                    fingerprint: String::new(),
                }
                .seal();
                references.push(definition.fingerprint.clone());
                if !definitions.iter().any(|existing: &V04TableDefinition| {
                    existing.fingerprint == definition.fingerprint
                }) {
                    definitions.push(definition);
                }
            }
            Ok(V04Transaction::new(transaction, definitions, references)?)
        }

        pub(crate) fn mutable_v04_type_definitions(
            &self,
            transaction: &ValidatedTransaction,
        ) -> BTreeMap<u32, &crate::catalog::Column> {
            let relations: HashSet<_> = transaction
                .transaction()
                .changes
                .iter()
                .map(|row| (row.schema.as_str(), row.table.as_str()))
                .collect();
            self.tables
                .values()
                .filter(|table| relations.contains(&(table.schema.as_str(), table.name.as_str())))
                .flat_map(|table| &table.columns)
                .filter(|column| column.type_schema != "pg_catalog")
                .map(|column| (column.oid, column))
                .collect()
        }

        pub fn push(&mut self, message: M, bytes: usize) -> Result<Option<ValidatedTransaction>> {
            if let Some(p) = self.pending.as_mut() {
                p.bytes = p
                    .bytes
                    .checked_add(bytes)
                    .ok_or_else(|| invalid("transaction size overflow"))?;
                if p.bytes > self.max_bytes {
                    return Err(invalid(
                        "transaction exceeds capture wire-size limit; checkpoint has not advanced",
                    ));
                }
            }
            match message {
                M::Begin {
                    final_lsn,
                    timestamp,
                    xid,
                } => {
                    if self.pending.is_some()
                        || xid == 0
                        || final_lsn == 0
                        || final_lsn <= self.previous_end
                    {
                        return Err(invalid("invalid/nested BEGIN or out-of-order transaction"));
                    }
                    self.pending = Some(Pending {
                        xid,
                        final_lsn,
                        timestamp,
                        bytes,
                        rows: Vec::new(),
                    });
                }
                M::Commit {
                    flags,
                    commit_lsn,
                    end_lsn,
                    timestamp,
                } => {
                    let p = self
                        .pending
                        .take()
                        .ok_or_else(|| invalid("COMMIT without BEGIN"))?;
                    if flags != 0
                        || commit_lsn != p.final_lsn
                        || end_lsn <= commit_lsn
                        || timestamp != p.timestamp
                        || end_lsn <= self.previous_end
                    {
                        return Err(invalid("inconsistent PostgreSQL COMMIT boundary"));
                    }
                    self.previous_end = end_lsn;
                    let mut rows = p.rows;
                    for row in &mut rows {
                        row.source_cursor = cursor(end_lsn);
                        for column in row.before.iter_mut().chain(row.after.iter_mut()).flatten() {
                            if let Datum::SourceRepresentationEnvelope(envelope) = &mut column.datum
                            {
                                envelope.context.source_cursor = cursor(end_lsn);
                            }
                        }
                    }
                    if rows.is_empty() {
                        return Ok(None);
                    }
                    let validated = validate_change_event(ChangeTransaction {
                        source: self.source.clone(),
                        id: format!("pg:{}:{}", p.xid, pg_walstream::format_lsn(end_lsn)),
                        begin_cursor: cursor(commit_lsn),
                        commit_cursor: cursor(end_lsn),
                        changes: rows,
                    })?;
                    return Ok(Some(validated));
                }
                M::Relation {
                    relation_id,
                    namespace,
                    relation_name,
                    replica_identity,
                    columns,
                } => {
                    let table=self.tables.get(&relation_id).ok_or_else(||invalid("new publication relation: restart with a checked schema; DDL capture is not supported"))?;
                    if table.schema != namespace.as_ref()
                        || table.name != relation_name.as_ref()
                        || table.identity != replica_identity
                        || table.columns.len() != columns.len()
                        || !table.columns.iter().zip(&columns).all(|(a, b)| {
                            a.name == b.name.as_ref()
                                && a.oid == b.type_id
                                && a.modifier == b.type_modifier
                                && (replica_identity == b'f' || a.key.is_some() == b.is_key())
                        })
                    {
                        return Err(invalid(
                            "pgoutput relation disagrees with checked catalog; schema changed",
                        ));
                    }
                    self.seen.insert(relation_id);
                }
                M::Insert { relation_id, tuple } => {
                    let t = self.table(relation_id)?;
                    let source_cursor = self.current_cursor()?;
                    let context = self.image_context(&source_cursor);
                    let after = image(t, &tuple, false, &context)?;
                    self.row(relation_id, Operation::Insert, None, Some(after))?;
                }
                M::Update {
                    relation_id,
                    old_tuple,
                    new_tuple,
                    key_type,
                } => {
                    let t = self.table(relation_id)?;
                    let source_cursor = self.current_cursor()?;
                    let context = self.image_context(&source_cursor);
                    let after = image(t, &new_tuple, false, &context)?;
                    let before = match (key_type, old_tuple) {
                        (Some('K'), Some(old)) => image(t, &old, true, &context)?,
                        (Some('O'), Some(old)) if t.identity == b'f' => {
                            image(t, &old, false, &context)?
                        }
                        (None, None) if t.identity == b'd' => after
                            .iter()
                            .map(|c| {
                                let mut c = c.clone();
                                if c.primary_key_ordinal.is_none() {
                                    c.datum = Datum::Unavailable;
                                }
                                c
                            })
                            .collect(),
                        _ => return Err(invalid("invalid UPDATE old tuple/replica identity")),
                    };
                    self.row(relation_id, Operation::Update, Some(before), Some(after))?;
                }
                M::Delete {
                    relation_id,
                    old_tuple,
                    key_type,
                } => {
                    let t = self.table(relation_id)?;
                    let source_cursor = self.current_cursor()?;
                    let key_only = match key_type {
                        'K' if t.identity == b'd' => true,
                        'O' if t.identity == b'f' => false,
                        _ => return Err(invalid("invalid DELETE identity")),
                    };
                    let before =
                        image(t, &old_tuple, key_only, &self.image_context(&source_cursor))?;
                    self.row(relation_id, Operation::Delete, Some(before), None)?;
                }
                M::Truncate { .. } => {
                    return Err(invalid(
                        "TRUNCATE is not supported; capture stopped without acknowledging it",
                    ));
                }
                M::Type {
                    type_id,
                    namespace,
                    type_name,
                } => {
                    let Some((expected_schema, expected_name)) = self.type_names.get(&type_id)
                    else {
                        return Err(invalid(format!(
                            "pgoutput TYPE references OID {type_id} absent from the checked PostgreSQL type catalog"
                        )));
                    };
                    if !protocol_type_identity_matches(
                        &self.type_catalog,
                        type_id,
                        &namespace,
                        &type_name,
                        &mut HashSet::new(),
                    ) {
                        return Err(invalid(format!(
                            "pgoutput TYPE identity for OID {type_id} is {namespace}.{type_name}, checked catalog expects {expected_schema}.{expected_name}"
                        )));
                    }
                }
                M::Origin { .. } => {
                    return Err(invalid("replicated origins are not supported yet"));
                }
                _ => return Err(invalid("unexpected protocol message for pgoutput v1")),
            }
            Ok(None)
        }
        fn table(&self, oid: u32) -> Result<&Table> {
            if !self.seen.contains(&oid) {
                return Err(invalid("row arrived before its Relation message"));
            }
            self.tables
                .get(&oid)
                .ok_or_else(|| invalid("unknown relation"))
        }
        fn current_cursor(&self) -> Result<change_event::SourceCursor> {
            self.pending
                .as_ref()
                .map(|pending| cursor(pending.final_lsn))
                .ok_or_else(|| invalid("row outside a transaction"))
        }
        fn row(
            &mut self,
            oid: u32,
            operation: Operation,
            before: Option<Vec<ColumnDatum>>,
            after: Option<Vec<ColumnDatum>>,
        ) -> Result<()> {
            let t = self
                .tables
                .get(&oid)
                .ok_or_else(|| invalid("unknown table"))?;
            let p = self
                .pending
                .as_mut()
                .ok_or_else(|| invalid("row outside a transaction"))?;
            if p.rows.len() >= 100_000 {
                return Err(invalid("transaction exceeds 100000 row capture limit"));
            }
            let seconds = p
                .timestamp
                .div_euclid(1_000_000)
                .checked_add(946_684_800)
                .ok_or_else(|| invalid("timestamp overflow"))?;
            p.rows.push(RowChange {
                database: Some(self.database.clone()),
                schema: t.schema.clone(),
                table: t.name.clone(),
                operation,
                source_cursor: cursor(p.final_lsn),
                source_timestamp: u32::try_from(seconds)?,
                schema_basis: format!(
                    "pgoutput+catalog:{}:{}",
                    t.oid, t.source_type_catalog_digest
                ),
                before,
                after,
            });
            Ok(())
        }

        fn image_context<'a>(
            &'a self,
            source_cursor: &'a change_event::SourceCursor,
        ) -> ImageContext<'a> {
            ImageContext {
                source: &self.source,
                server_build: &self.server_build,
                lc_monetary: &self.lc_monetary,
                type_catalog: &self.type_catalog,
                source_cursor,
            }
        }
    }

    fn protocol_type_identity_matches(
        catalog: &crate::SourceTypeCatalog,
        oid: u32,
        namespace: &str,
        name: &str,
        seen: &mut HashSet<u32>,
    ) -> bool {
        if !seen.insert(oid) || seen.len() > 64 {
            return false;
        }
        let Some(definition) = catalog
            .types
            .iter()
            .find(|definition| definition.oid == oid)
        else {
            return false;
        };
        if definition.name == name
            && (definition.schema == namespace
                || (namespace.is_empty() && definition.schema == "pg_catalog"))
        {
            return true;
        }
        match definition.kind {
            crate::type_mapping::SourceTypeDefinitionKind::Domain { base_oid, .. } => {
                let base = catalog
                    .types
                    .iter()
                    .find(|candidate| candidate.oid == base_oid);
                base.is_some_and(|base| {
                    (base.schema == namespace && base.name == name)
                        || (namespace.is_empty()
                            && base.schema == "pg_catalog"
                            && base.name == name)
                        || protocol_type_identity_matches(catalog, base_oid, namespace, name, seen)
                })
            }
            _ => false,
        }
    }
    fn image(
        table: &Table,
        tuple: &TupleData,
        key_only: bool,
        context: &ImageContext<'_>,
    ) -> Result<Vec<ColumnDatum>> {
        if tuple.columns.len() != table.columns.len() {
            return Err(invalid("tuple column count differs from Relation"));
        }
        table
        .columns
        .iter()
        .zip(&tuple.columns)
        .enumerate()
        .map(|(ordinal, (meta, data))| {
            let datum = if key_only && meta.key.is_none() {
                Datum::Unavailable
            } else {
                match data.data_type {
                    b'n' => Datum::Null,
                    b'u' => Datum::Unchanged,
                    b't' if meta.representation_only && meta.representation_capture_allowed => {
                        let type_metadata = BTreeMap::from([
                            ("relation_oid".into(), table.oid.to_string()),
                            ("relation_schema".into(), table.schema.clone()),
                            ("relation_name".into(), table.name.clone()),
                            ("column_name".into(), meta.name.clone()),
                            ("column_oid".into(), meta.oid.to_string()),
                            ("type_modifier".into(), meta.modifier.to_string()),
                            ("native_type".into(), meta.native_type.clone()),
                            ("type_schema".into(), meta.type_schema.clone()),
                            ("type_name".into(), meta.type_name.clone()),
                            (
                                "type_definition".into(),
                                meta.type_definition_evidence.clone(),
                            ),
                            (
                                "type_definition_digest".into(),
                                format!("sha256:{}", meta.type_definition_digest),
                            ),
                            (
                                "type_definition_closure".into(),
                                meta.type_definition_closure_evidence.clone(),
                            ),
                            (
                                "type_definition_closure_digest".into(),
                                format!("sha256:{}", meta.type_definition_closure_digest),
                            ),
                            (
                                "source_catalog_digest".into(),
                                table.source_type_catalog_digest.clone(),
                            ),
                            ("text_output_profile".into(), "pgoutput-v1/text/UTF8".into()),
                            ("session.datestyle".into(), "ISO, YMD".into()),
                            ("session.intervalstyle".into(), "iso_8601".into()),
                            ("session.timezone".into(), "UTC".into()),
                            ("session.bytea_output".into(), "hex".into()),
                            ("session.extra_float_digits".into(), "3".into()),
                            ("session.search_path".into(), "pg_catalog".into()),
                            ("environment.lc_monetary".into(), context.lc_monetary.into()),
                        ]);
                        let context = SourceRepresentationContext {
                            connector: ConnectorIdentity::new(
                                "postgresql",
                                context.source.version.split('.').next().unwrap_or("15"),
                            ),
                            server_build: context.server_build.clone(),
                            source_type_identity: format!(
                                "postgresql.pg_type.v1:{}:{}.{}:{}",
                                meta.oid,
                                meta.type_schema,
                                meta.type_name,
                                meta.type_definition_digest
                            ),
                            source_type_definition_digest: format!(
                                "sha256:{}",
                                meta.type_definition_digest
                            ),
                            protocol: "pgoutput.v1".into(),
                            format: SourceRepresentationFormat::Text,
                            type_metadata,
                            source_cursor: context.source_cursor.clone(),
                        };
                        Datum::SourceRepresentationEnvelope(SourceRepresentationEnvelope::new(
                            context,
                            "UTF-8",
                            data.as_bytes(),
                        ))
                    }
                    b't' if !meta.representation_only => {
                        Datum::Value(types::decode_catalog_column_for_version(
                            context.source.version.split('.').next().unwrap_or("15"),
                            context.type_catalog,
                            meta.oid,
                            &meta.native_type,
                            data.as_bytes(),
                        ).map_err(|error| invalid(format!(
                            "PostgreSQL column {} (OID {}, native type {}) could not be decoded: {error}",
                            meta.name, meta.oid, meta.native_type
                        )))?)
                    }
                    _ => {
                        return Err(invalid(
                            "unexpected binary/invalid pgoutput value; text transfer required",
                        ));
                    }
                }
            };
            Ok(ColumnDatum {
                ordinal,
                name: meta.name.clone(),
                native_type: meta.native_type.clone(),
                primary_key_ordinal: meta.key,
                generated: false,
                collation: None,
                datum,
            })
        })
        .collect()
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use crate::catalog;
        use pg_walstream::{ColumnData, ColumnInfo, LogicalReplicationMessage as M, TupleData};

        fn table() -> Table {
            Table {
                oid: 42,
                schema: "public".into(),
                name: "items".into(),
                identity: b'd',
                source_type_catalog_digest: "0".repeat(64),
                columns: vec![
                    catalog::Column {
                        name: "id".into(),
                        oid: 20,
                        modifier: -1,
                        native_type: "bigint".into(),
                        type_schema: "pg_catalog".into(),
                        type_name: "int8".into(),
                        type_definition_digest: "1".repeat(64),
                        type_definition_evidence: format!(
                            "{{\"oid\":20,\"schema\":\"pg_catalog\",\"name\":\"int8\",\"kind\":{{\"Builtin\":{{\"native_type\":\"int8\"}}}},\"collation\":null,\"definition_digest\":\"{}\"}}",
                            "1".repeat(64)
                        ),
                        type_definition_closure_evidence: String::new(),
                        type_definition_closure_digest: String::new(),
                        representation_only: false,
                        representation_capture_allowed: false,
                        nullable: false,
                        key: Some(0),
                        unique_key_member: Some(true),
                        unique_singleton_full_value: None,
                    },
                    catalog::Column {
                        name: "message".into(),
                        oid: 25,
                        modifier: -1,
                        native_type: "text".into(),
                        type_schema: "pg_catalog".into(),
                        type_name: "text".into(),
                        type_definition_digest: "2".repeat(64),
                        type_definition_evidence: format!(
                            "{{\"oid\":25,\"schema\":\"pg_catalog\",\"name\":\"text\",\"kind\":{{\"Builtin\":{{\"native_type\":\"text\"}}}},\"collation\":null,\"definition_digest\":\"{}\"}}",
                            "2".repeat(64)
                        ),
                        type_definition_closure_evidence: String::new(),
                        type_definition_closure_digest: String::new(),
                        representation_only: false,
                        representation_capture_allowed: false,
                        nullable: true,
                        key: None,
                        unique_key_member: Some(false),
                        unique_singleton_full_value: None,
                    },
                ],
            }
        }

        fn relation() -> M {
            M::Relation {
                relation_id: 42,
                namespace: "public".into(),
                relation_name: "items".into(),
                replica_identity: b'd',
                columns: vec![
                    ColumnInfo::new(1, "id".into(), 20, -1),
                    ColumnInfo::new(0, "message".into(), 25, -1),
                ],
            }
        }

        fn tuple(id: &str, message: &str) -> TupleData {
            TupleData::new(vec![
                ColumnData::text(id.as_bytes().to_vec()),
                ColumnData::text(message.as_bytes().to_vec()),
            ])
        }

        fn test_type_catalog() -> crate::SourceTypeCatalog {
            crate::SourceTypeCatalog::new([
                crate::SourceTypeDefinition::builtin(20, "pg_catalog", "int8"),
                crate::SourceTypeDefinition::builtin(25, "pg_catalog", "text"),
                crate::SourceTypeDefinition::builtin(790, "pg_catalog", "money"),
            ])
        }

        fn test_type_closure(oid: u32) -> (String, String) {
            let closure = test_type_catalog().definition_closure(oid).unwrap();
            (serde_json::to_string(&closure).unwrap(), closure.digest())
        }

        #[test]
        fn accepts_pgoutput_omitted_namespace_only_for_catalog_types() {
            let catalog = crate::SourceTypeCatalog::new([
                crate::SourceTypeDefinition::builtin(790, "pg_catalog", "money"),
                crate::SourceTypeDefinition::enum_type(9_001, "app", "mood", ["calm"]),
            ]);
            assert!(protocol_type_identity_matches(
                &catalog,
                790,
                "",
                "money",
                &mut HashSet::new(),
            ));
            assert!(protocol_type_identity_matches(
                &catalog,
                9_001,
                "app",
                "mood",
                &mut HashSet::new(),
            ));
            assert!(!protocol_type_identity_matches(
                &catalog,
                9_001,
                "",
                "mood",
                &mut HashSet::new(),
            ));
        }

        fn decoder() -> Decoder {
            Decoder::new(DecoderConfig {
                source: Source {
                    kind: "postgresql".into(),
                    version: "15.19".into(),
                    id: "postgresql:123456:1:16384:Q0RDX3Rlc3Q".into(),
                },
                server_build: ServerBuildIdentity::new(
                    "postgresql",
                    "community",
                    "15.19",
                    "PostgreSQL 15.19",
                ),
                lc_monetary: "C".into(),
                database: "CDC_test".into(),
                tables: [(42, table())].into_iter().collect(),
                type_names: [
                    (20, ("pg_catalog".into(), "int8".into())),
                    (25, ("pg_catalog".into(), "text".into())),
                ]
                .into_iter()
                .collect(),
                type_catalog: test_type_catalog(),
                definition_cursor: cursor(1),
                max_bytes: 1024 * 1024,
            })
        }

        #[test]
        fn v04_capture_preserves_catalog_singleton_unique_proof() {
            let mut decoder = decoder();
            let column = &mut decoder.tables.get_mut(&42).unwrap().columns[1];
            column.unique_key_member = Some(true);
            column.unique_singleton_full_value = Some(true);
            column.nullable = false;
            let timestamp = 1_700_000_000_i64 * 1_000_000;
            decoder
                .push(
                    M::Begin {
                        final_lsn: 16,
                        timestamp,
                        xid: 44,
                    },
                    1,
                )
                .unwrap();
            decoder.push(relation(), 1).unwrap();
            decoder
                .push(
                    M::Insert {
                        relation_id: 42,
                        tuple: tuple("7", "unique"),
                    },
                    1,
                )
                .unwrap();
            let transaction = decoder
                .push(
                    M::Commit {
                        flags: 0,
                        commit_lsn: 16,
                        end_lsn: 32,
                        timestamp,
                    },
                    1,
                )
                .unwrap()
                .unwrap();
            let batch = decoder.v04_transaction(transaction).unwrap();
            assert_eq!(
                batch.definitions()[0].columns[1].unique_singleton_full_value,
                Some(true)
            );
            let replay = change_event::V04JsonReader::new(std::io::Cursor::new(
                change_event::json_v04(&batch).unwrap(),
            ))
            .next_transaction()
            .unwrap()
            .unwrap();
            assert_eq!(
                replay.definitions()[0].columns[1].unique_singleton_full_value,
                Some(true)
            );
        }

        #[test]
        fn rejects_relation_schema_change_against_checked_definition() {
            let mut decoder = decoder();
            let changed_relation = match relation() {
                M::Relation {
                    relation_id,
                    namespace,
                    relation_name,
                    replica_identity,
                    mut columns,
                } => {
                    columns[1] = ColumnInfo::new(0, "message".into(), 1043, -1);
                    M::Relation {
                        relation_id,
                        namespace,
                        relation_name,
                        replica_identity,
                        columns,
                    }
                }
                _ => unreachable!("relation fixture builds a Relation message"),
            };

            let error = decoder.push(changed_relation, 1).unwrap_err();
            assert!(error.to_string().contains("schema changed"));
        }

        #[test]
        fn decodes_transaction_boundaries_and_all_row_operations() {
            let mut decoder = decoder();
            let timestamp = 1_700_000_000_i64 * 1_000_000;
            assert!(
                decoder
                    .push(
                        M::Begin {
                            final_lsn: 16,
                            timestamp,
                            xid: 42,
                        },
                        1,
                    )
                    .unwrap()
                    .is_none()
            );
            decoder.push(relation(), 1).unwrap();
            decoder
                .push(
                    M::Insert {
                        relation_id: 42,
                        tuple: tuple("7", "inserted"),
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Update {
                        relation_id: 42,
                        old_tuple: Some(tuple("7", "old")),
                        new_tuple: tuple("8", "updated"),
                        key_type: Some('K'),
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Delete {
                        relation_id: 42,
                        old_tuple: tuple("8", "updated"),
                        key_type: 'K',
                    },
                    1,
                )
                .unwrap();
            let validated = decoder
                .push(
                    M::Commit {
                        flags: 0,
                        commit_lsn: 16,
                        end_lsn: 32,
                        timestamp,
                    },
                    1,
                )
                .unwrap()
                .expect("commit with rows should be emitted");
            let tx = validated.transaction();
            assert_eq!(tx.changes.len(), 3);
            assert!(matches!(tx.changes[0].operation, Operation::Insert));
            assert!(matches!(tx.changes[1].operation, Operation::Update));
            assert!(matches!(tx.changes[2].operation, Operation::Delete));
            assert_eq!(tx.begin_cursor.value, "0/10");
            assert_eq!(tx.commit_cursor.value, "0/20");
            assert!(
                tx.changes
                    .iter()
                    .all(|change| change.source_cursor.value == "0/20")
            );
            assert!(matches!(
                &tx.changes[2].before.as_ref().unwrap()[1].datum,
                Datum::Unavailable
            ));
            assert_eq!(tx.changes[0].source_timestamp, 2_646_684_800);
        }

        #[test]
        fn captures_unmapped_builtin_text_with_catalog_evidence_and_json_replay() {
            let money = crate::SourceTypeDefinition::builtin(790, "pg_catalog", "money");
            let (closure_evidence, closure_digest) = test_type_closure(money.oid);
            let money_column = catalog::Column {
                name: "amount".into(),
                oid: money.oid,
                modifier: -1,
                native_type: "money".into(),
                type_schema: money.schema.clone(),
                type_name: money.name.clone(),
                type_definition_digest: money.definition_digest.clone(),
                type_definition_evidence: serde_json::to_string(&money).unwrap(),
                type_definition_closure_evidence: closure_evidence,
                type_definition_closure_digest: closure_digest,
                representation_only: true,
                representation_capture_allowed: true,
                nullable: true,
                key: None,
                unique_key_member: Some(false),
                unique_singleton_full_value: None,
            };
            let table = Table {
                oid: 43,
                schema: "public".into(),
                name: "money_values".into(),
                identity: b'd',
                source_type_catalog_digest: "a".repeat(64),
                columns: vec![
                    catalog::Column {
                        name: "id".into(),
                        oid: 20,
                        modifier: -1,
                        native_type: "bigint".into(),
                        type_schema: "pg_catalog".into(),
                        type_name: "int8".into(),
                        type_definition_digest: "1".repeat(64),
                        type_definition_evidence: "{}".into(),
                        type_definition_closure_evidence: String::new(),
                        type_definition_closure_digest: String::new(),
                        representation_only: false,
                        representation_capture_allowed: false,
                        nullable: false,
                        key: Some(0),
                        unique_key_member: Some(true),
                        unique_singleton_full_value: None,
                    },
                    money_column,
                ],
            };
            let mut decoder = Decoder::new(DecoderConfig {
                source: Source {
                    kind: "postgresql".into(),
                    version: "15.19".into(),
                    id: "postgresql:123456:1:16384:Q0RDX3Rlc3Q".into(),
                },
                server_build: ServerBuildIdentity::new(
                    "postgresql",
                    "community",
                    "15.19",
                    "PostgreSQL 15.19",
                ),
                lc_monetary: "C".into(),
                database: "CDC_test".into(),
                tables: [(43, table)].into_iter().collect(),
                type_names: [
                    (20, ("pg_catalog".into(), "int8".into())),
                    (790, ("pg_catalog".into(), "money".into())),
                ]
                .into_iter()
                .collect(),
                type_catalog: test_type_catalog(),
                definition_cursor: cursor(1),
                max_bytes: 1024 * 1024,
            });
            let timestamp = 1_700_000_000_i64 * 1_000_000;
            decoder
                .push(
                    M::Begin {
                        final_lsn: 16,
                        timestamp,
                        xid: 44,
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Type {
                        type_id: 790,
                        namespace: "pg_catalog".into(),
                        type_name: "money".into(),
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Relation {
                        relation_id: 43,
                        namespace: "public".into(),
                        relation_name: "money_values".into(),
                        replica_identity: b'd',
                        columns: vec![
                            ColumnInfo::new(1, "id".into(), 20, -1),
                            ColumnInfo::new(0, "amount".into(), 790, -1),
                        ],
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Insert {
                        relation_id: 43,
                        tuple: TupleData::new(vec![
                            ColumnData::text(b"7".to_vec()),
                            ColumnData::text(b"$1.00".to_vec()),
                        ]),
                    },
                    1,
                )
                .unwrap();
            let transaction = decoder
                .push(
                    M::Commit {
                        flags: 0,
                        commit_lsn: 16,
                        end_lsn: 32,
                        timestamp,
                    },
                    1,
                )
                .unwrap()
                .unwrap();
            let row = &transaction.transaction().changes[0];
            let envelope = match &row.after.as_ref().unwrap()[1].datum {
                Datum::SourceRepresentationEnvelope(envelope) => envelope,
                datum => panic!("expected source representation, got {datum:?}"),
            };
            assert_eq!(envelope.raw_bytes().unwrap(), b"$1.00");
            assert_eq!(envelope.context.type_metadata["column_oid"], "790");
            assert_eq!(envelope.context.type_metadata["type_name"], "money");
            assert_eq!(envelope.context.source_cursor, row.source_cursor);

            let v04 = decoder
                .v04_transaction(change_event::validate(transaction.transaction().clone()).unwrap())
                .unwrap();
            assert_eq!(
                v04.definitions()[0].codec_version,
                crate::type_mapping::MAPPING_VERSION
            );
            assert!(matches!(
                &v04.definitions()[0].columns[1].logical_type,
                Some(change_event::LogicalType::Raw { .. })
            ));
            let replay = change_event::V04JsonReader::new(std::io::Cursor::new(
                change_event::json_v04(&v04).unwrap(),
            ))
            .next_transaction()
            .unwrap()
            .unwrap();
            assert_eq!(replay.row_definitions(), v04.row_definitions());

            decoder.type_catalog = crate::SourceTypeCatalog::default();
            let missing_definition = decoder
                .v04_transaction(change_event::validate(transaction.transaction().clone()).unwrap())
                .unwrap_err();
            assert!(
                missing_definition
                    .to_string()
                    .contains("v0.4 source definition")
            );

            let json = change_event::json(&transaction).unwrap();
            let mut reader = change_event::JsonReader::new(std::io::Cursor::new(json));
            let replay = reader.next_transaction().unwrap().unwrap();
            assert_eq!(
                change_event::json(&replay).unwrap(),
                change_event::json(&transaction).unwrap()
            );
            reader.finish().unwrap();

            let mut tampered = transaction.transaction().clone();
            let Datum::SourceRepresentationEnvelope(envelope) =
                &mut tampered.changes[0].after.as_mut().unwrap()[1].datum
            else {
                unreachable!();
            };
            let mut definition: serde_json::Value =
                serde_json::from_str(&envelope.context.type_metadata["type_definition"]).unwrap();
            definition["name"] = serde_json::Value::String("text".into());
            envelope.context.type_metadata.insert(
                "type_definition".into(),
                serde_json::to_string(&definition).unwrap(),
            );
            let error = crate::validate_change_event(tampered).unwrap_err();
            assert!(error.to_string().contains("source representation context"));
        }

        #[test]
        fn captures_installed_but_unavailable_extension_as_representation_only() {
            use crate::type_mapping::{SourceExtension, SourceTypeDefinition};

            let extension_type = SourceTypeDefinition::extension(
                9_001,
                "app",
                "custom_type",
                "custom_extension",
                "custom-extension.text.v1",
                "UTF-8",
                Some(change_event::LogicalType::text("UTF8", None)),
            );
            let catalog = crate::SourceTypeCatalog::with_extensions(
                [
                    SourceTypeDefinition::builtin(20, "pg_catalog", "int8"),
                    extension_type.clone(),
                ],
                [SourceExtension {
                    name: "custom_extension".into(),
                    version: "2.1".into(),
                    schema: "app".into(),
                    installed: true,
                    available: false,
                    target_compatible: None,
                }],
            );
            let mapping = crate::source_type_mapping_with_catalog_for_version(
                "15",
                "app.custom_type",
                &catalog,
            )
            .unwrap();
            assert!(matches!(
                mapping.logical_type,
                change_event::LogicalType::Raw { ref codec_identity, .. }
                    if codec_identity == "postgresql.pgoutput.text-envelope.v1"
            ));
            let closure = catalog.definition_closure(extension_type.oid).unwrap();
            let closure_evidence = serde_json::to_string(&closure).unwrap();
            let column = catalog::Column {
                name: "payload".into(),
                oid: extension_type.oid,
                modifier: -1,
                native_type: "app.custom_type".into(),
                type_schema: extension_type.schema.clone(),
                type_name: extension_type.name.clone(),
                type_definition_digest: extension_type.definition_digest.clone(),
                type_definition_evidence: serde_json::to_string(&extension_type).unwrap(),
                type_definition_closure_evidence: closure_evidence,
                type_definition_closure_digest: closure.digest(),
                representation_only: true,
                representation_capture_allowed: true,
                nullable: true,
                key: None,
                unique_key_member: Some(false),
                unique_singleton_full_value: None,
            };
            let catalog_digest = catalog.evidence_digest();
            let table = Table {
                oid: 43,
                schema: "public".into(),
                name: "extension_values".into(),
                identity: b'd',
                source_type_catalog_digest: catalog_digest,
                columns: vec![
                    catalog::Column {
                        name: "id".into(),
                        oid: 20,
                        modifier: -1,
                        native_type: "bigint".into(),
                        type_schema: "pg_catalog".into(),
                        type_name: "int8".into(),
                        type_definition_digest: "1".repeat(64),
                        type_definition_evidence: "{}".into(),
                        type_definition_closure_evidence: String::new(),
                        type_definition_closure_digest: String::new(),
                        representation_only: false,
                        representation_capture_allowed: false,
                        nullable: false,
                        key: Some(0),
                        unique_key_member: Some(true),
                        unique_singleton_full_value: None,
                    },
                    column,
                ],
            };
            let mut decoder = Decoder::new(DecoderConfig {
                source: Source {
                    kind: "postgresql".into(),
                    version: "15.19".into(),
                    id: "postgresql:123456:1:16384:Q0RDX3Rlc3Q".into(),
                },
                server_build: ServerBuildIdentity::new(
                    "postgresql",
                    "community",
                    "15.19",
                    "PostgreSQL 15.19",
                ),
                lc_monetary: "C".into(),
                database: "CDC_test".into(),
                tables: [(43, table)].into_iter().collect(),
                type_names: [
                    (20, ("pg_catalog".into(), "int8".into())),
                    (9_001, ("app".into(), "custom_type".into())),
                ]
                .into_iter()
                .collect(),
                type_catalog: catalog,
                definition_cursor: cursor(1),
                max_bytes: 1024 * 1024,
            });
            let timestamp = 1_700_000_000_i64 * 1_000_000;
            decoder
                .push(
                    M::Begin {
                        final_lsn: 16,
                        timestamp,
                        xid: 99,
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Relation {
                        relation_id: 43,
                        namespace: "public".into(),
                        relation_name: "extension_values".into(),
                        replica_identity: b'd',
                        columns: vec![
                            ColumnInfo::new(1, "id".into(), 20, -1),
                            ColumnInfo::new(0, "payload".into(), 9_001, -1),
                        ],
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Insert {
                        relation_id: 43,
                        tuple: TupleData::new(vec![
                            ColumnData::text(b"7".to_vec()),
                            ColumnData::text(b"extension-output".to_vec()),
                        ]),
                    },
                    1,
                )
                .unwrap();
            let transaction = decoder
                .push(
                    M::Commit {
                        flags: 0,
                        commit_lsn: 16,
                        end_lsn: 32,
                        timestamp,
                    },
                    1,
                )
                .unwrap()
                .unwrap();
            let Datum::SourceRepresentationEnvelope(envelope) =
                &transaction.transaction().changes[0].after.as_ref().unwrap()[1].datum
            else {
                panic!("extension value must be kept as a representation envelope")
            };
            assert_eq!(envelope.raw_bytes().unwrap(), b"extension-output");
            assert_eq!(
                envelope.context.type_metadata["type_definition_closure_digest"],
                format!("sha256:{}", closure.digest())
            );
        }

        #[test]
        fn rejects_non_monotonic_begin_lsn() {
            let mut decoder = decoder();
            let timestamp = 1_700_000_000_i64 * 1_000_000;
            decoder
                .push(
                    M::Begin {
                        final_lsn: 16,
                        timestamp,
                        xid: 42,
                    },
                    1,
                )
                .unwrap();
            decoder
                .push(
                    M::Commit {
                        flags: 0,
                        commit_lsn: 16,
                        end_lsn: 32,
                        timestamp,
                    },
                    1,
                )
                .unwrap();
            assert!(
                decoder
                    .push(
                        M::Begin {
                            final_lsn: 32,
                            timestamp,
                            xid: 43,
                        },
                        1,
                    )
                    .is_err()
            );
        }
    }
}

pub(crate) mod replication {
    use crate::{
        Result, catalog,
        decoder::{Decoder, DecoderConfig},
        invalid,
    };
    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use change_event::{ServerBuildIdentity, Source, V04Transaction, ValidatedTransaction};
    use pg_walstream::{
        CancellationToken, LogicalReplicationParser, PgReplicationConnection,
        ReplicationSlotOptions, SlotType,
    };
    use sqlx::{
        Connection, PgConnection, Row,
        postgres::{PgConnectOptions, PgSslMode},
    };
    use std::{
        io,
        time::{Duration, Instant},
    };

    /// Password is deliberately excluded from Debug/logging.
    #[derive(Clone)]
    pub struct Config {
        pub host: String,
        pub port: u16,
        pub database: String,
        pub username: String,
        pub password: String,
        pub publication: String,
        pub slot: String,
        /// Explicit first initialization. Existing slots are never replaced.
        pub create_slot: bool,
        /// Existing slot: defaults to confirmed_flush_lsn. Never jumps to current WAL.
        pub start_lsn: Option<String>,
        /// Check the source identity printed by a previous run when resuming elsewhere.
        pub expected_source_id: Option<String>,
        pub max_transaction_bytes: usize,
    }
    impl Config {
        pub fn new(
            host: impl Into<String>,
            port: u16,
            database: impl Into<String>,
            username: impl Into<String>,
            password: impl Into<String>,
            publication: impl Into<String>,
            slot: impl Into<String>,
        ) -> Self {
            Self {
                host: host.into(),
                port,
                database: database.into(),
                username: username.into(),
                password: password.into(),
                publication: publication.into(),
                slot: slot.into(),
                create_slot: false,
                start_lsn: None,
                expected_source_id: None,
                max_transaction_bytes: 32 * 1024 * 1024,
            }
        }
    }
    pub struct Replication {
        connection: PgReplicationConnection,
        catalog_options: PgConnectOptions,
        catalog_connection: Option<PgConnection>,
        parser: LogicalReplicationParser,
        decoder: Decoder,
        start: u64,
        acknowledged: u64,
        delivered: Option<change_event::SourceCursor>,
        feedback_at: Instant,
        failed: bool,
    }

    /// Identify the logical source without inspecting or creating a slot.
    /// The Web worker uses this identity to open the target checkpoint first,
    /// then decides whether a source slot is needed or where to resume.
    pub async fn identify_source_for_version(
        config: &Config,
        expected_major: u16,
    ) -> Result<Source> {
        if !matches!(expected_major, 15..=17)
            || [
                &config.host,
                &config.database,
                &config.username,
                &config.password,
            ]
            .iter()
            .any(|value| value.contains('\0'))
        {
            return Err(invalid("invalid PostgreSQL source identity configuration"));
        }
        let options = PgConnectOptions::new()
            .host(&config.host)
            .port(config.port)
            .username(&config.username)
            .password(&config.password)
            .database(&config.database)
            .ssl_mode(PgSslMode::Prefer)
            .statement_cache_capacity(0);
        let mut sql = PgConnection::connect_with(&options).await?;
        let settings = sqlx::query(
            "SELECT current_setting('server_version_num')::integer AS version,
                    (SELECT oid::bigint FROM pg_database WHERE datname=current_database()) AS database_oid",
        )
        .fetch_one(&mut sql)
        .await?;
        let version: i32 = settings.try_get("version")?;
        if version / 10_000 != i32::from(expected_major) {
            return Err(invalid(
                "configured PostgreSQL major version does not match server",
            ));
        }
        let database_oid: i64 = settings.try_get("database_oid")?;
        let info = format!(
            "host={} port={} dbname={} user={} password={} replication=database sslmode=prefer connect_timeout=10",
            conn_value(&config.host),
            config.port,
            conn_value(&config.database),
            conn_value(&config.username),
            conn_value(&config.password)
        );
        let mut replication = PgReplicationConnection::connect(&info)?;
        let identified = replication.identify_system()?;
        if identified.get_value(0, 3).as_deref() != Some(config.database.as_str())
            || replication.server_version() != version
        {
            return Err(invalid(
                "SQL and replication connections identify different sources",
            ));
        }
        let system = identified
            .get_value(0, 0)
            .ok_or_else(|| invalid("IDENTIFY_SYSTEM missing system id"))?;
        let timeline = identified
            .get_value(0, 1)
            .ok_or_else(|| invalid("IDENTIFY_SYSTEM missing timeline"))?;
        Ok(Source {
            kind: "postgresql".into(),
            version: format!("{expected_major}.{}", version % 10_000),
            id: format!(
                "postgresql:{system}:{timeline}:{database_oid}:{}",
                URL_SAFE_NO_PAD.encode(config.database.as_bytes())
            ),
        })
    }

    /// Opens an existing slot, or explicitly creates a new one. No automatic reconnect/slot recreation.
    pub async fn replication(config: Config) -> Result<Replication> {
        replication_for_version(config, 15).await
    }

    /// Open a PostgreSQL logical replication source for one supported server
    /// major. The protocol and recovery contract are shared by 15/16/17, while
    /// the server major remains part of Source identity and catalog evidence.
    pub async fn replication_for_version(
        config: Config,
        expected_major: u16,
    ) -> Result<Replication> {
        if !matches!(expected_major, 15..=17) {
            return Err(invalid(
                "PostgreSQL SourceAdapter supports versions 15, 16, and 17",
            ));
        }
        if config.slot.is_empty()
            || config.slot.len() > 63
            || !config
                .slot
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            || config.publication.is_empty()
            || config.max_transaction_bytes == 0
            || [
                &config.host,
                &config.database,
                &config.username,
                &config.password,
                &config.publication,
            ]
            .iter()
            .any(|s| s.contains('\0'))
        {
            return Err(invalid("invalid replication configuration"));
        }
        if config.create_slot && config.start_lsn.is_some() {
            return Err(invalid(
                "cannot specify historical LSN while creating a new slot",
            ));
        }
        let options = PgConnectOptions::new()
            .host(&config.host)
            .port(config.port)
            .username(&config.username)
            .password(&config.password)
            .database(&config.database)
            .ssl_mode(PgSslMode::Prefer);
        let mut sql = tokio::time::timeout(
            Duration::from_secs(10),
            PgConnection::connect_with(&options),
        )
        .await??;
        sqlx::query("SET statement_timeout = '10s'")
            .execute(&mut sql)
            .await?;
        let settings=sqlx::query("SELECT current_setting('server_version_num')::integer AS version,current_setting('server_version') AS version_text,version() AS build,current_setting('wal_level') AS wal_level,current_setting('server_encoding') AS encoding,current_setting('lc_monetary') AS lc_monetary,(SELECT oid::bigint FROM pg_database WHERE datname=current_database()) AS database_oid")
        .fetch_one(&mut sql).await?;
        let version: i32 = settings.try_get("version")?;
        if version / 10000 != i32::from(expected_major)
            || settings.try_get::<String, _>("wal_level")? != "logical"
            || settings.try_get::<String, _>("encoding")? != "UTF8"
        {
            return Err(invalid(
                "requires PostgreSQL 15, 16, or 17, wal_level=logical and UTF8 database encoding",
            ));
        }
        let loaded_catalog = catalog::load(&mut sql, &config.publication, expected_major).await?;
        let slot=sqlx::query("SELECT database,plugin,slot_type,active,temporary,wal_status,confirmed_flush_lsn::text AS confirmed FROM pg_replication_slots WHERE slot_name=$1")
        .bind(&config.slot).fetch_optional(&mut sql).await?;
        if config.create_slot && slot.is_some() {
            return Err(invalid("slot already exists; omit --create-slot to resume"));
        }
        if !config.create_slot && slot.is_none() {
            return Err(invalid(
                "slot is missing; refusing to recreate it during resume (use --create-slot only for first initialization)",
            ));
        }
        let confirmed = if let Some(slot) = slot {
            if slot.try_get::<Option<String>, _>("database")?.as_deref() != Some(&config.database)
                || slot.try_get::<Option<String>, _>("plugin")?.as_deref() != Some("pgoutput")
                || slot.try_get::<String, _>("slot_type")? != "logical"
                || slot.try_get::<bool, _>("active")?
                || slot.try_get::<bool, _>("temporary")?
                || !matches!(
                    slot.try_get::<Option<String>, _>("wal_status")?.as_deref(),
                    Some("reserved" | "extended")
                )
            {
                return Err(invalid(
                    "slot is active, invalid, temporary, or bound to another database/plugin",
                ));
            }
            pg_walstream::parse_lsn(
                &slot
                    .try_get::<Option<String>, _>("confirmed")?
                    .ok_or_else(|| invalid("slot has no confirmed position"))?,
            )?
        } else {
            0
        };
        let info = format!(
            "host={} port={} dbname={} user={} password={} replication=database sslmode=prefer connect_timeout=10",
            conn_value(&config.host),
            config.port,
            conn_value(&config.database),
            conn_value(&config.username),
            conn_value(&config.password)
        );
        let mut connection = PgReplicationConnection::connect(&info)?;
        let identified = connection.identify_system()?;
        let system = identified
            .get_value(0, 0)
            .ok_or_else(|| invalid("IDENTIFY_SYSTEM missing system id"))?;
        let timeline = identified
            .get_value(0, 1)
            .ok_or_else(|| invalid("IDENTIFY_SYSTEM missing timeline"))?;
        if identified.get_value(0, 3).as_deref() != Some(config.database.as_str())
            || connection.server_version() != version
        {
            return Err(invalid(
                "SQL and replication connections identify different sources",
            ));
        }
        let source = Source {
            kind: "postgresql".into(),
            version: format!("{expected_major}.{}", version % 10000),
            id: format!(
                "postgresql:{system}:{timeline}:{}:{}",
                settings.try_get::<i64, _>("database_oid")?,
                URL_SAFE_NO_PAD.encode(config.database.as_bytes())
            ),
        };
        let server_build = ServerBuildIdentity::new(
            "postgresql",
            "community",
            settings.try_get::<String, _>("version_text")?,
            settings.try_get::<String, _>("build")?,
        );
        if let Some(expected) = &config.expected_source_id
            && expected != &source.id
        {
            return Err(invalid("source identity changed; refusing cursor reuse"));
        }
        // These session settings must run on the replication connection itself.
        for setting in [
            "SET client_encoding='UTF8'",
            "SET DateStyle='ISO, YMD'",
            "SET IntervalStyle='iso_8601'",
            "SET TimeZone='UTC'",
            "SET bytea_output='hex'",
            "SET extra_float_digits=3",
            "SET search_path='pg_catalog'",
            "SET row_security=off",
        ] {
            connection.exec(setting)?;
        }
        let start = if config.create_slot {
            let result = connection.create_replication_slot_with_options(
                &config.slot,
                SlotType::Logical,
                Some("pgoutput"),
                &ReplicationSlotOptions {
                    snapshot: Some("nothing".into()),
                    ..Default::default()
                },
            )?;
            pg_walstream::parse_lsn(
                &result
                    .get_value(0, 1)
                    .ok_or_else(|| invalid("CREATE_REPLICATION_SLOT missing consistent point"))?,
            )?
        } else if let Some(lsn) = &config.start_lsn {
            let requested = pg_walstream::parse_lsn(lsn)?;
            if requested < confirmed {
                return Err(invalid(
                    "requested LSN predates confirmed_flush_lsn; the slot can no longer guarantee replay from that position",
                ));
            }
            requested
        } else {
            confirmed
        };
        if start == 0 {
            return Err(invalid("a nonzero starting LSN is required"));
        }
        let publication = format!("\"{}\"", config.publication.replace('"', "\"\""));
        connection.start_replication(
            &config.slot,
            start,
            &[
                ("proto_version", "1"),
                ("publication_names", &publication),
                ("binary", "false"),
                ("messages", "false"),
            ],
        )?;
        sql.close().await?;
        Ok(Replication {
            connection,
            catalog_options: options,
            catalog_connection: None,
            parser: LogicalReplicationParser::with_protocol_version(1),
            decoder: Decoder::new(DecoderConfig {
                source,
                server_build,
                lc_monetary: settings.try_get::<String, _>("lc_monetary")?,
                database: config.database,
                tables: loaded_catalog.tables,
                type_names: loaded_catalog.type_names,
                type_catalog: loaded_catalog.type_catalog,
                definition_cursor: crate::cursor(start),
                max_bytes: config.max_transaction_bytes,
            }),
            start,
            acknowledged: 0,
            delivered: None,
            feedback_at: Instant::now(),
            failed: false,
        })
    }
    impl Replication {
        pub fn source(&self) -> &Source {
            &self.decoder.source
        }
        pub fn start_lsn(&self) -> String {
            pg_walstream::format_lsn(self.start)
        }
        /// Returns only complete validated transactions. Cancellation or any failure poisons this stream.
        pub async fn next_transaction(
            &mut self,
            cancel: &CancellationToken,
        ) -> Result<ValidatedTransaction> {
            if self.failed {
                return Err(invalid(
                    "capture stopped after an earlier error/cancellation; reopen the existing slot",
                ));
            }
            let result = self.read_transaction(cancel).await;
            if result.is_err() {
                self.failed = true;
            }
            result
        }
        /// Publishes the captured transaction with the checked source catalog
        /// definition that was effective at this stream's schema anchor.
        pub async fn next_v04_transaction(
            &mut self,
            cancel: &CancellationToken,
        ) -> Result<V04Transaction> {
            let transaction = self.next_transaction(cancel).await?;
            let result = async {
                self.verify_v04_type_definitions(&transaction, cancel)
                    .await?;
                self.decoder.v04_transaction(transaction)
            }
            .await;
            if result.is_err() {
                self.failed = true;
                self.catalog_connection = None;
            }
            result
        }

        async fn verify_v04_type_definitions(
            &mut self,
            transaction: &ValidatedTransaction,
            cancel: &CancellationToken,
        ) -> Result<()> {
            let definitions = self.decoder.mutable_v04_type_definitions(transaction);
            if definitions.is_empty() {
                return Ok(());
            }
            // pgoutput TYPE identifies an OID and name. Enum labels, composite
            // fields, domain constraints, and extension metadata can change
            // while both stay the same.
            let refresh = async {
                if self.catalog_connection.is_none() {
                    self.catalog_connection =
                        Some(PgConnection::connect_with(&self.catalog_options).await?);
                }
                let connection = self
                    .catalog_connection
                    .as_mut()
                    .expect("catalog connection");
                let mut snapshot = connection.begin().await?;
                sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
                    .execute(&mut *snapshot)
                    .await?;
                let current = catalog::source_type_catalog(&mut snapshot).await?;
                snapshot.commit().await?;
                Ok::<_, Box<dyn std::error::Error + Send + Sync>>(current)
            };
            // The catalog refresh walks every type and its dependency closure on a
            // separate connection. Catalog-heavy databases (hundreds of enum,
            // composite, extension and array declarations) can take well over ten
            // seconds, so use a generous bound and let cancellation stop a truly
            // stuck capture.
            const TYPE_DEFINITION_REFRESH_TIMEOUT: Duration = Duration::from_secs(300);
            let current = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(io::Error::new(
                    io::ErrorKind::Interrupted,
                    "capture cancelled while checking PostgreSQL type definitions",
                ).into()),
                result = tokio::time::timeout(TYPE_DEFINITION_REFRESH_TIMEOUT, refresh) => result
                    .map_err(|_| io::Error::new(
                        io::ErrorKind::TimedOut,
                        "timed out while checking PostgreSQL type definitions",
                    ))??,
            };
            for (oid, column) in definitions {
                let unchanged = current
                    .definition_closure(oid)
                    .is_ok_and(|closure| closure.digest() == column.type_definition_closure_digest);
                if !unchanged {
                    return Err(invalid(format!(
                        "PostgreSQL type definition changed for {}.{} (OID {oid}); capture stopped before delivering the transaction",
                        column.type_schema, column.type_name
                    )));
                }
            }
            Ok(())
        }

        async fn read_transaction(
            &mut self,
            cancel: &CancellationToken,
        ) -> Result<ValidatedTransaction> {
            loop {
                // The library requires cancellation through this token, not dropping the read future.
                let data = self.connection.get_copy_data_async(cancel).await?;
                if data.is_empty() {
                    return Err(invalid("replication stream ended"));
                }
                if data.len() > 64 * 1024 * 1024 {
                    return Err(invalid("replication message exceeds 64 MiB"));
                }
                if data[0] == b'k' {
                    let keepalive = pg_walstream::parse_keepalive_message(&data)?;
                    if keepalive.reply_requested
                        || self.feedback_at.elapsed() >= Duration::from_secs(5)
                    {
                        self.feedback().await?;
                    }
                    continue;
                }
                if data[0] != b'w' || data.len() < 26 {
                    return Err(invalid("invalid XLogData frame"));
                }
                let message = self.parser.parse_wal_message_bytes(data.slice(25..))?;
                if self.feedback_at.elapsed() >= Duration::from_secs(5) {
                    self.feedback().await?;
                }
                if let Some(tx) = self.decoder.push(message.message, data.len())? {
                    self.delivered = Some(tx.transaction().commit_cursor.clone());
                    return Ok(tx);
                }
            }
        }
        /// Call ONLY after durably persisting this complete transaction and its checkpoint.
        /// JSON/console tailing deliberately never calls this.
        pub async fn acknowledge(&mut self, transaction: &ValidatedTransaction) -> Result<()> {
            let tx = transaction.transaction();
            if self.failed
                || tx.source != self.decoder.source
                || self.delivered.as_ref() != Some(&tx.commit_cursor)
            {
                return Err(invalid(
                    "can only acknowledge this stream's most recently delivered complete transaction",
                ));
            }
            let lsn = pg_walstream::parse_lsn(&tx.commit_cursor.value)?;
            if lsn < self.acknowledged {
                return Err(invalid("acknowledgement moved backwards"));
            }
            self.acknowledged = lsn;
            self.feedback().await
        }
        async fn feedback(&mut self) -> Result<()> {
            // Never use server wal_end as a durable-consumer checkpoint.
            self.connection
                .send_standby_status_update(
                    self.acknowledged,
                    self.acknowledged,
                    self.acknowledged,
                    false,
                )
                .await?;
            self.feedback_at = Instant::now();
            Ok(())
        }
    }

    /// Synchronous SourceAdapter bridge for workers that use the database-neutral
    /// blocking boundary. PostgreSQL's protocol reader remains async internally;
    /// each boundary call drives it on a helper thread.
    impl change_event::SourceAdapter for Replication {
        type Error = Box<dyn std::error::Error + Send + Sync>;

        fn next_transaction(
            &mut self,
        ) -> std::result::Result<Option<ValidatedTransaction>, Self::Error> {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|error| Box::new(error) as Self::Error)?;
                        let cancel = CancellationToken::new();
                        runtime
                            .block_on(Replication::next_transaction(self, &cancel))
                            .map(Some)
                    })
                    .join()
                    .map_err(|_| invalid("PostgreSQL SourceAdapter worker panicked"))?
            })
        }
    }
    impl change_event::V04SourceAdapter for Replication {
        fn next_v04_transaction(
            &mut self,
        ) -> std::result::Result<Option<V04Transaction>, Self::Error> {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        let runtime = tokio::runtime::Builder::new_current_thread()
                            .enable_all()
                            .build()
                            .map_err(|error| Box::new(error) as Self::Error)?;
                        let cancel = CancellationToken::new();
                        runtime.block_on(async {
                            // The cached SQLx socket belongs to the runtime that
                            // opened it. This bridge uses a runtime per call.
                            self.catalog_connection = None;
                            let result = Replication::next_v04_transaction(self, &cancel).await;
                            self.catalog_connection = None;
                            result.map(Some)
                        })
                    })
                    .join()
                    .map_err(|_| invalid("PostgreSQL V04SourceAdapter worker panicked"))?
            })
        }
    }
    fn conn_value(value: &str) -> String {
        format!("'{}'", value.replace('\\', "\\\\").replace('\'', "\\'"))
    }
}
