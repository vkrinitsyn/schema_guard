// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
use std::collections::{BTreeMap, HashMap, HashSet};
use crate::error::{DeployError, DeployStep};
use std::fmt::Write;

use serde::Serialize;
use yaml_rust2::Yaml;
use yaml_rust2::yaml::Array;

use crate::column::{Column, Trig};
use crate::changes::{sql_only, Changes, DryRun};
use crate::loader::{FKTable, InfoSchemaType, PgTable};
use crate::MigrationOptions;
#[cfg(feature = "slog")]
use crate::log_debug;
use crate::schema::Schema;
use crate::table::CreateST::{SchemaAndTable, TableOnly};
use crate::utils::{Named, OrderedHashMap};

#[derive(Debug, Clone, Serialize)]
pub struct Table {
    #[serde(rename = "tableName")]
    pub table_name: String,
    /// comments
    #[serde(skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// transaction: -- single (default) OR table OR column OR retry (wrap to psql)
    #[serde(skip_serializing_if = "String::is_empty")]
    pub transaction: String,
    /// suffix on table create
    #[serde(skip_serializing_if = "String::is_empty")]
    pub sql: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub constraint: String,
    #[serde(with = "ycolumns")]
    pub columns: OrderedHashMap<Column>,
    #[serde(skip_serializing_if = "OrderedHashMap::is_empty")]
    pub triggers: OrderedHashMap<Trig>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_file: Option<String>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub data: Vec<Vec<String>>,

    #[serde(skip_serializing_if = "String::is_empty")]
    pub owner: String,

    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub grant: Vec<YGrant>,

    /// Template configuration:
    /// - None: regular table, no template inheritance
    /// - Some(true): this table IS a template (won't be created in DB)
    /// - Some(false): regular table (same as None)
    #[serde(skip_serializing_if = "Option::is_none")]
    pub is_template: Option<bool>,

    /// List of template names to inherit from (format: "schema.table" or just "table" for same schema)
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub use_templates: Vec<String>,

    /// [security] row access by the resource ids of a column or a path (the key
    /// was `labac` before): see [`crate::security`]
    #[serde(skip_serializing_if = "Option::is_none")]
    pub security: Option<crate::security::Security>,

    /// [colenc] the role that alone updates the row's labels - the security declaration's label
    /// columns, the first column of each of its paths (yt-cluster secrets.md R1): every other grantee's
    /// UPDATE is granted on the other columns only
    #[serde(rename = "labelAdmin", skip_serializing_if = "String::is_empty")]
    pub label_admin: String,
}


/// grant data
#[derive(Debug, Clone, Serialize)]
pub struct YGrant {
    #[serde(skip_serializing_if = "String::is_empty")]
    pub all: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub select: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub insert: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub update: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub delete: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub truncate: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub references: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub trigger: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub create: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub connect: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub temporary: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub execute: String,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub usage: String,
    pub with_grant_option: bool,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub by: String,
}

/// wrapper for table to get a format as on lb
#[derive(Serialize)]
struct YtVO<'a> {
    /// createTable
    table: &'a Table,
}

/// wrapper for columns to get a format as on lb
#[derive(Serialize)]
struct YcVO<'a> {
    column: &'a Column,
}

mod ycolumns {
    use serde::{Deserializer, Serializer};
    use serde::ser::SerializeSeq;

    use crate::column::Column;
    use crate::table::YcVO;
    use crate::utils::OrderedHashMap;

    pub fn serialize<S>(columns: &OrderedHashMap<Column>, serializer: S) -> Result<<S as Serializer>::Ok, <S as Serializer>::Error> where
        S: Serializer
    {
        let mut seq = serializer.serialize_seq(Some(columns.len()))?;
        for c in &columns.list {
            let ref vo = YcVO { column: c };
            seq.serialize_element(vo)?;
        }
        seq.end()
    }

    #[allow(dead_code)]
    pub fn deserialize<'de, D>(_deserializer: D) -> Result<OrderedHashMap<Column>, D::Error> where D: Deserializer<'de> { unimplemented!() }
}

pub(crate) mod ytables {
    use serde::{Deserializer, Serializer};
    use serde::ser::SerializeSeq;

    use crate::column::Column;
    use crate::table::{Table, YtVO};
    use crate::utils::OrderedHashMap;

    pub fn serialize<S>(tables: &OrderedHashMap<Table>, serializer: S) -> Result<<S as Serializer>::Ok, <S as Serializer>::Error> where
        S: Serializer
    {
        let mut seq = serializer.serialize_seq(Some(tables.len()))?;
        for t in &tables.list {
            let ref vo = YtVO { table: t };
            seq.serialize_element(vo)?;
        }
        seq.end()
    }

    #[allow(dead_code)]
    pub fn deserialize<'de, D>(_deserializer: D) -> Result<OrderedHashMap<Column>, D::Error> where D: Deserializer<'de> { unimplemented!() }
}

impl Named for Table {
    fn get_name(&self) -> String {
        self.table_name.clone()
    }
}

impl Default for Table {
    fn default() -> Self {
        Table {
            table_name: "".to_string(),
            description: "".to_string(),
            transaction: "".to_string(),
            sql: "".to_string(),
            constraint: "".to_string(),
            columns: OrderedHashMap::new(),
            triggers: OrderedHashMap::new(),
            data_file: None,
            data: vec![],
            owner: "".to_string(),
            grant: vec![],
            is_template: None,
            use_templates: vec![],
            security: None,
            label_admin: "".to_string(),
        }
    }
}

/// [colenc] an identifier as a statement writes it: quoted where it must be
fn colenc_ident(s: &str) -> String {
    if !s.is_empty() && s.chars().all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_') && !s.starts_with(|c: char| c.is_ascii_digit()) {
        s.to_string()
    } else {
        format!("\"{}\"", s.replace('"', "\"\""))
    }
}

impl Table {
    /// [colenc] the label columns: the first column of each path of its security declaration
    pub fn label_columns(&self) -> Vec<String> {
        let mut out: Vec<String> = Vec::new();
        if let Some(sec) = &self.security {
            for p in sec.schema_path.values() {
                if let Some(first) = p.first() {
                    let c = first.rsplit('.').next().unwrap_or(first).trim().to_string();
                    if !c.is_empty() && !out.contains(&c) {
                        out.push(c);
                    }
                }
            }
        }
        out
    }

    /// [colenc] the grantees whose UPDATE is granted by column - every one but the label admin -
    /// when a label admin is named and the table has labels
    pub fn label_guarded(&self) -> std::collections::HashSet<String> {
        if self.label_admin.is_empty() || self.label_columns().is_empty() {
            return Default::default();
        }
        self.grant.iter().flat_map(|g| [g.update.clone(), g.all.clone()]).filter(|g| !g.is_empty() && *g != self.label_admin).collect()
    }

    /// [colenc] what an encrypted column and the label admin need, each run (each statement makes or
    /// grants only what is not there): a CHECK that a value is an envelope, made when missing - NOT
    /// VALID, so a column of plain values to encrypt in place takes it before its apply job, which
    /// validates it at its end; the
    /// other grantees' UPDATE on the columns but the labels; the label admin's UPDATE on the labels
    pub fn encryption_sql(&self, schema: &str) -> String {
        self.encryption_sql_except(schema, &std::collections::HashSet::new())
    }

    /// [colenc] the envelope CHECK's name of an encrypted column
    fn envelope_name(&self, column: &str) -> String {
        format!("{}_{}_envelope", self.table_name, column).chars().take(63).collect()
    }

    /// [colenc] encryption_sql less the envelope CHECKs the table has already (`existing`, their
    /// names): one already there is no change to make, and none to count
    pub fn encryption_sql_except(&self, schema: &str, existing: &std::collections::HashSet<String>) -> String {
        let mut out = String::new();
        let t = format!("{}.{}", colenc_ident(schema), colenc_ident(&self.table_name));
        // review 2026-11-26: the table's name inside the regclass literal with its quotes doubled
        let t_lit = t.replace('\'', "''");
        for c in self.columns.list.iter().filter(|c| c.encrypted.is_some()) {
            let name = self.envelope_name(&c.name);
            if existing.contains(&name) {
                continue;
            }
            let col = colenc_ident(&c.name);
            // review 2026-11-26: an envelope's whole shape, not its first bytes alone - its key name's
            // length, and room for the nonce and the tag (authenticity is the AEAD's, ytproxy's)
            out.push_str(&format!(
                "DO $sg_colenc$ BEGIN IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_constraint WHERE conrelid = '{t_lit}'::regclass AND conname = '{n}') THEN \
                 ALTER TABLE {t} ADD CONSTRAINT {q} CHECK ({col} IS NULL OR CASE WHEN octet_length({col}) >= 34 AND substring({col} from 1 for 4) = decode('{hex}', 'hex') \
                 THEN get_byte({col}, 4) > 0 AND octet_length({col}) >= 33 + get_byte({col}, 4) ELSE false END) NOT VALID; END IF; END $sg_colenc$;\n",
                n = name.replace('\'', "''"), q = colenc_ident(&name), hex = crate::column::ENVELOPE_HEX));
        }
        let guarded = self.label_guarded();
        if !guarded.is_empty() {
            let labels = self.label_columns();
            let others: Vec<String> = self.columns.list.iter().map(|c| c.name.clone()).filter(|c| !labels.contains(c)).map(|c| colenc_ident(&c)).collect();
            let mut g: Vec<&String> = guarded.iter().collect();
            g.sort();
            for grantee in g {
                // review 2026-11-26 (R1): the table's UPDATE goes each run, whatever the deploy's
                // with_revoke - a grant left on the table would keep the labels writable
                out.push_str(&format!("REVOKE UPDATE ON {t} FROM {};\n", colenc_ident(grantee)));
                if !others.is_empty() {
                    out.push_str(&format!("GRANT UPDATE ({}) ON {t} TO {};\n", others.join(", "), colenc_ident(grantee)));
                }
            }
            let l: Vec<String> = labels.iter().map(|c| colenc_ident(c)).collect();
            out.push_str(&format!("GRANT UPDATE ({}) ON {t} TO {};\n", l.join(", "), colenc_ident(&self.label_admin)));
        }
        out
    }
}

impl Table {
    pub fn new(
        input: &Yaml,
        table_name: &str,
        file: Option<&String>,
        // log: Option<&Logger>,
    ) -> Result<Self, String> {
        let mut columns = OrderedHashMap::new();
        if let Some(cls) = input["columns"].as_vec() {
            let mut i = 1;
            for cl in cls {
                let c = &cl["column"];
                if !c.is_null() {
                    if let Some(_name) = c["name"].as_str() {
                        let yc = Column::new(c);
                        if let Err(e) = columns.append(yc) {
                            return Err(tr!("table.column", err = e, index = i, count = cls.len(), table = table_name,
                                in_file = Self::in_file(file)));
                        };
                    }
                    i += 1;
                }
            }
        }
        // [colenc] an encrypted column's version column, made when the table does not declare it
        let versions: Vec<String> = columns.list.iter().filter_map(|c| c.encrypted.as_ref().and_then(|e| e.version_column.clone())).collect();
        for v in versions {
            if !columns.list.iter().any(|c| c.name == v) {
                let _ = columns.append(Column::newt(&v, "varchar(255)", false, true));
            }
        }
        let mut triggers = OrderedHashMap::new();
        if let Some(trs) = input["triggers"].as_vec() {
            for tr in trs {
                let t = &tr["trigger"];
                if !t.is_null() {
                    if let Some(name) = t["name"].as_str() {
                        if name.len() > 0 {
                            if let Err(_) = triggers.append(Trig::new(t)) {
                                return Err(tr!("table.duplicate_trigger", name = name, table = table_name,
                                    in_file = Self::in_file(file)));
                            };
                        }
                    }
                }
            }
        }
        // Validate partition_by: only one column allowed, must be RANGE/LIST/HASH
        let mut partition_count = 0usize;
        for col in &mut columns.list {
            if let Some(ref pv) = col.partition_by {
                match pv.as_str() {
                    "RANGE" | "LIST" | "HASH" => {}
                    _ => {
                        return Err(tr!("table.partition_value", value = pv, column = col.name, table = table_name,
                            in_file = Self::in_file(file)));
                    }
                }
                partition_count += 1;
                if partition_count > 1 {
                    return Err(tr!("table.partition_many", table = table_name, in_file = Self::in_file(file)));
                }
                // Auto-create index if none declared
                if col.index.is_none() {
                    col.index = Some(crate::column::Index::default());
                }
            }
        }

        // [security] the declaration, checked against the table's columns
        let security = crate::security::Security::read(&input["security"])
            .map_err(|e| format!("{e}: table {table_name}{}", Self::in_file(file)))?;
        if let Some(l) = &security {
            let names: Vec<String> = columns.list.iter().map(|c| c.name.clone()).collect();
            if let Some(p) = l.problem(table_name, &names) {
                return Err(format!("{p}: table {table_name}{}", Self::in_file(file)));
            }
        }
        let etl = &input["data_file"];
        // Parse template field - can be boolean or array of strings
        let template_field = &input["template"];
        let (is_template, use_templates) = if template_field.is_null() {
            (None, vec![])
        } else if let Some(b) = template_field.as_bool() {
            (Some(b), vec![])
        } else if let Some(arr) = template_field.as_vec() {
            let templates: Vec<String> = arr
                .iter()
                .filter_map(|v| v.as_str().map(|s| s.to_string()))
                .collect();
            (None, templates)
        } else {
            (None, vec![])
        };

        Ok(Table {
            table_name: table_name.into(),
            description: crate::utils::as_str(input, "description", ""),
            transaction: crate::utils::as_str(input, "transaction", ""),
            sql: crate::utils::as_str_esc(input, "sql"),
            constraint: crate::utils::as_str_esc(input, "constraint"),
            columns,
            triggers,
            data_file: if etl.is_null() {
                None
            } else {
                etl.as_str().map(|s| s.to_string())
            },
            data: crate::utils::as_vec(input, "data"),
            owner: crate::utils::as_str(input, "owner", ""),
            grant: YGrant::new(input["grant"].as_vec()),
            is_template,
            use_templates,
            security,
            label_admin: crate::utils::safe_sql_name(crate::utils::as_str_esc(input, "labelAdmin")),
        })
    }


    #[cfg(feature = "postgres")]
    /// build a create or alter sql - deploy_pg, a statement Postgres refused said as a message
    pub async fn deploy(
        &self,
        dbc: &mut InfoSchemaType,
        db: &mut tokio_postgres::Transaction<'_>,
        schema: &String,
        file: &str,
        dry_run: Option<&(dyn Fn(Vec<String>) -> Result<(), String> + Send + Sync)>,
        opt: &MigrationOptions,
    ) -> Result<bool, String> {
        self.deploy_pg(dbc, db, schema, file, dry_run, opt).await.map_err(|e| e.to_string())
    }

    #[cfg(feature = "postgres")]
    /// build a create or alter sql, and run it: a statement Postgres refuses is returned
    /// as its native error (error.rs). A dry run hands its receiver the SQL alone
    pub async fn deploy_pg(
        &self,
        dbc: &mut InfoSchemaType,
        db: &mut tokio_postgres::Transaction<'_>,
        schema: &String,
        file: &str,
        dry_run: Option<&(dyn Fn(Vec<String>) -> Result<(), String> + Send + Sync)>,
        opt: &MigrationOptions,
    ) -> Result<bool, DeployError> {
        let plan = dry_run.map(sql_only);
        self.deploy_plan_pg(dbc, db, schema, file, plan.as_ref().map(|p| p as &DryRun<'_>), opt).await
    }

    #[cfg(feature = "postgres")]
    /// [dry-run] deploy_pg, a dry run handing its callback the table's schema.table and
    /// the changes to make there, beside the SQL
    #[allow(unused_mut)]
    pub async fn deploy_plan_pg(
        &self,
        dbc: &mut InfoSchemaType,
        db: &mut tokio_postgres::Transaction<'_>,
        schema: &String, // this
        file: &str,
        callback: Option<&DryRun<'_>>,
        opt: &MigrationOptions,
    ) -> Result<bool, DeployError> {
        let mut sql = String::new();
        let mut comments = String::new();
        let mut exec = false;
        // [security] [review 2026-11-22] the table is registered rls: its row-level security is forced
        // until this run's security pass, which comes after the table's rows
        let was_rls = dbc.get(schema).and_then(|s| s.get(&self.table_name)).and_then(|t| t.security.as_ref()).is_some_and(|l| l.rls);
        // [dry-run] what this deploy changes, beside its SQL
        let mut changes = Changes::default();
        let do_create = match dbc.get_mut(schema) {
            None => SchemaAndTable,
            Some(mut ss) => match ss.get_mut(&self.table_name) {
                None => TableOnly,
                Some(mut ts) => {
                    let pks = ts.pks();
                    let mut skipped_columns = String::new();
                    for dc in &self.columns.list {
                        if !ts.columns.contains_key(&dc.name) {
                            let def = dc.column_def(schema, &self.table_name, file)?;
                            if opt.with_ddl_retry {
                                if let Some(base_type) = serial_to_base_type(&def.column_type) {
                                    // serial/bigserial/smallserial are not valid inside PL/pgSQL
                                    // EXECUTE '...'. Expand them: create the sequence separately
                                    // and reference it via nextval with escaped quotes.
                                    let seq_name = format!("{}_{}_seq", self.table_name, dc.name);
                                    let seq_fqn = format!("{}.{}", schema, seq_name);
                                    // CREATE SEQUENCE is idempotent with IF NOT EXISTS
                                    sql.push_str(&format!("CREATE SEQUENCE IF NOT EXISTS {};\n", seq_fqn));
                                    // Build column def for use inside EXECUTE '...' - single
                                    // quotes inside the EXECUTE string must be doubled.
                                    let mut col_parts = format!("{} {}", dc.name, base_type);
                                    if def.pk && !pks.is_some() {
                                        col_parts.push_str(" primary key");
                                    }
                                    if !def.nullable {
                                        col_parts.push_str(" not null");
                                    }
                                    col_parts.push_str(&format!(" default nextval(''{}''::regclass)", seq_fqn));
                                    if let Some(ssql) = &def.sql {
                                        if !ssql.is_empty() {
                                            col_parts.push(' ');
                                            col_parts.push_str(ssql);
                                        }
                                    }
                                    append(&format!(
                                        "ALTER TABLE {}.{} ADD COLUMN {}",
                                        schema, self.table_name, col_parts
                                    ), &mut sql, true);
                                    // Bind sequence ownership to the column
                                    sql.push_str(&format!(
                                        "ALTER SEQUENCE {} OWNED BY {}.{}.{};\n",
                                        seq_fqn, schema, self.table_name, dc.name
                                    ));
                                } else {
                                    append(format!(
                                        "ALTER TABLE {}.{} ADD COLUMN {}",
                                        schema, self.table_name, def.def(pks.is_some())
                                    ).as_str(), &mut sql, true);
                                }
                            } else {
                                append(format!(
                                    "ALTER TABLE {}.{} ADD COLUMN {}",
                                    schema, self.table_name, def.def(pks.is_some())
                                ).as_str(), &mut sql, false);
                            }
                            let _ = ts.columns.insert(dc.get_name(), def);
                            changes.columns.push(dc.name.clone());
                            exec = true;
                        } else {
                            // Column exists - check for type changes
                            // Extract scalar values immediately to release the immutable borrow
                            // before any mutable borrow (ts.columns.insert) is needed.
                            let (existing_type, existing_nullable) = {
                                let existing_col = ts.columns.get(&dc.name).unwrap();
                                (existing_col.column_type.to_lowercase(), existing_col.nullable)
                            };
                            let desired_def = dc.column_def(schema, &self.table_name, file)?;
                            let desired_nullable = desired_def.nullable;

                            // Normalize types for comparison
                            let desired_type = desired_def.column_type.to_lowercase();

                            if existing_type != desired_type {
                                // Types differ - check if it's a size change
                                let type_change = analyze_type_change(&existing_type, &desired_type);

                                match type_change {
                                    TypeChange::SizeExtension | TypeChange::Compatible => {
                                        // Safe change - always apply
                                        let alter_sql = format!(
                                            "ALTER TABLE {}.{} ALTER COLUMN {} TYPE {}",
                                            schema, self.table_name, dc.name, desired_def.column_type
                                        );
                                        append(&alter_sql, &mut sql, opt.with_ddl_retry);
                                        let _ = ts.columns.insert(dc.get_name(), desired_def);
                                        changes.alter(&dc.name);
                                        exec = true;
                                    }
                                    TypeChange::SizeReduction => {
                                        // Potentially destructive - requires with_size_cut
                                        let alter_sql = format!(
                                            "ALTER TABLE {}.{} ALTER COLUMN {} TYPE {}",
                                            schema, self.table_name, dc.name, desired_def.column_type
                                        );
                                        if opt.with_size_cut {
                                            append(&alter_sql, &mut sql, opt.with_ddl_retry);
                                            let _ = ts.columns.insert(dc.get_name(), desired_def);
                                            changes.alter(&dc.name);
                                            exec = true;
                                        } else {
                                            if opt.without_failfast {
                                                let _ = writeln!(skipped_columns,
                                                    "-- SKIPPED (with_size_cut=false): {};\n-- Column {} type change from {} to {}",
                                                    alter_sql, dc.name, existing_type, desired_type);
                                            } else {
                                                return Err(tr!("table.size_cut", column = dc.name,
                                                    table = format!("{}.{}", schema, self.table_name),
                                                    from = existing_type, to = desired_type, sql = alter_sql).into());
                                            }
                                        }
                                    }
                                    TypeChange::Incompatible => {
                                        // Incompatible type change - requires with_size_cut as it's destructive
                                        let alter_sql = format!(
                                            "ALTER TABLE {}.{} ALTER COLUMN {} TYPE {} USING {}::{}",
                                            schema, self.table_name, dc.name, desired_def.column_type, dc.name, desired_def.column_type
                                        );
                                        if opt.with_size_cut {
                                            append(&alter_sql, &mut sql, opt.with_ddl_retry);
                                            let _ = ts.columns.insert(dc.get_name(), desired_def);
                                            changes.alter(&dc.name);
                                            exec = true;
                                        } else {
                                            if opt.without_failfast {
                                                let _ = writeln!(skipped_columns,
                                                    "-- SKIPPED (with_size_cut=false): {};\n-- Column {} incompatible type change from {} to {}",
                                                    alter_sql, dc.name, existing_type, desired_type);
                                            } else {
                                                return Err(tr!("table.type_change", column = dc.name,
                                                    table = format!("{}.{}", schema, self.table_name),
                                                    from = existing_type, to = desired_type, sql = alter_sql).into());
                                            }
                                        }
                                    }
                                    TypeChange::NoChange => {
                                        // No change needed
                                    }
                                }
                            }

                            // Check nullability: DB has NOT NULL but schema is nullable -> drop constraint
                            // Skip for primary key columns - they are always NOT NULL by definition
                            if !existing_nullable && desired_nullable && !dc.is_pk() {
                                let alter_sql = format!(
                                    "ALTER TABLE {}.{} ALTER COLUMN {} DROP NOT NULL",
                                    schema, self.table_name, dc.name
                                );
                                append(&alter_sql, &mut sql, opt.with_ddl_retry);
                                changes.alter(&dc.name);
                                exec = true;
                            }
                        }
                    }
                    // Log skipped column changes if any
                    if !skipped_columns.is_empty() {
                        #[cfg(not(feature = "slog"))]
                        eprintln!("Skipped column type changes:\n{}", skipped_columns);
                    }
                    if let Some(o) = &ts.owner {
                        if self.owner.len() > 0 && &self.owner != o {
                            changes.owner = true;
                            append(format!("ALTER TABLE {}.{} OWNER TO {}",
                                           schema, self.table_name, self.owner
                            ).as_str(), &mut sql, opt.with_ddl_retry);
                        }
                    }
                    if !opt.exclude_triggers {
                        let mut skipped_triggers = String::new();
                        for dt in &self.triggers.list {
                            let desired_trigger = dt.to_pg_trigger();
                            let existing_trigger = ts.triggers.get(&dt.name);
                            let trigger_exists = existing_trigger.is_some();
                            let trigger_changed = existing_trigger.map_or(false, |ex| !dt.matches_pg_trigger(ex));

                            if !trigger_exists {
                                // New trigger - create it
                                if let Some(def) = dt.trig_def(schema, &self.table_name) {
                                    let _ = writeln!(sql, "{}\n", def);
                                    let _ = ts.triggers.insert(dt.get_name(), desired_trigger);
                                    changes.triggers.push(dt.name.clone());
                                    exec = true;
                                }
                            } else if trigger_changed {
                                // Trigger changed
                                let drop_sql = format!("DROP TRIGGER IF EXISTS {} ON {}.{};", dt.name, schema, self.table_name);
                                let create_sql = dt.trig_def(schema, &self.table_name).unwrap_or_default();

                                if opt.with_trigger_drop {
                                    // Drop and recreate
                                    let _ = writeln!(sql, "{}", drop_sql);
                                    let _ = writeln!(sql, "{}\n", create_sql);
                                    let _ = ts.triggers.insert(dt.get_name(), desired_trigger);
                                    changes.triggers.push(dt.name.clone());
                                    exec = true;
                                } else {
                                    if opt.without_failfast {
                                        // Show skipped SQL
                                        let _ = writeln!(skipped_triggers, "-- SKIPPED (with_trigger_drop=false):\n-- {}\n-- {}", drop_sql, create_sql);
                                    } else {
                                        return Err(tr!("table.trigger_changed", name = dt.name,
                                            table = format!("{}.{}", schema, self.table_name), drop = drop_sql, create = create_sql).into());
                                    }
                                }
                            }
                        }
                        // Log skipped triggers if any
                        if !skipped_triggers.is_empty() {
                            #[cfg(not(feature = "slog"))]
                            eprintln!("Skipped trigger changes:\n{}", skipped_triggers);
                        }
                    }

                    // Check for primary key changes
                    let desired_pk = self.get_primary_key_columns();
                    let existing_pk = ts.primary_key.as_ref().map(|pk| pk.columns.clone()).unwrap_or_default();

                    // ABSENT MEANS UNCHANGED.
                    //
                    // A YAML table definition is incremental: it names what should
                    // exist, not the complete desired state. Columns are already
                    // treated that way - nothing in this file generates DROP COLUMN
                    // for a column present in the database and absent from the YAML -
                    // and the primary key must behave identically.
                    //
                    // Without this guard an incremental file that adds one column to
                    // an existing table computes desired_pk = [] and reads as
                    // "remove the primary key". sg never generates a DROP for
                    // something merely absent; only an explicitly DIFFERENT
                    // declaration is a change.
                    if !desired_pk.is_empty() && desired_pk != existing_pk {
                        let pk_constraint_name = ts.primary_key.as_ref()
                            .map(|pk| pk.constraint_name.clone())
                            .unwrap_or_else(|| format!("{}_pkey", self.table_name));

                        let drop_pk_sql = if ts.primary_key.is_some() {
                            format!("ALTER TABLE {}.{} DROP CONSTRAINT {};", schema, self.table_name, pk_constraint_name)
                        } else {
                            String::new()
                        };

                        let add_pk_sql = if !desired_pk.is_empty() {
                            format!("ALTER TABLE {}.{} ADD PRIMARY KEY ({});",
                                schema, self.table_name, desired_pk.join(", "))
                        } else {
                            String::new()
                        };

                        // PK change requires with_index_drop since PK is backed by a unique index
                        if opt.with_index_drop {
                            if !drop_pk_sql.is_empty() {
                                append(&drop_pk_sql, &mut sql, opt.with_ddl_retry);
                            }
                            if !add_pk_sql.is_empty() {
                                append(&add_pk_sql, &mut sql, opt.with_ddl_retry);
                            }
                            changes.primary_key = true;
                            // Update dbc with new PK
                            ts.primary_key = if desired_pk.is_empty() {
                                None
                            } else {
                                Some(crate::loader::PgPrimaryKey {
                                    constraint_name: format!("{}_pkey", self.table_name),
                                    columns: desired_pk.clone(),
                                })
                            };
                            exec = true;
                        } else {
                            let mut skipped_pk = String::new();
                            if !drop_pk_sql.is_empty() {
                                let _ = writeln!(skipped_pk, "-- {}", drop_pk_sql);
                            }
                            if !add_pk_sql.is_empty() {
                                let _ = writeln!(skipped_pk, "-- {}", add_pk_sql);
                            }

                            if opt.without_failfast {
                                let _ = writeln!(skipped_pk,
                                    "-- SKIPPED (with_index_drop=false): Primary key change from {:?} to {:?}",
                                    existing_pk, desired_pk);
                                #[cfg(not(feature = "slog"))]
                                eprintln!("Skipped primary key changes:\n{}", skipped_pk);
                            } else {
                                return Err(tr!("table.pk_changed", table = format!("{}.{}", schema, self.table_name),
                                    from = format!("{:?}", existing_pk), to = format!("{:?}", desired_pk),
                                    drop = drop_pk_sql, add = add_pk_sql).into());
                            }
                        }
                    }

                    CreateST::None
                }
            },
        };
        if let SchemaAndTable = do_create { // no TableOnly
            dbc.insert(schema.clone(), HashMap::new());
        }
        if {
            match do_create {
                CreateST::None => false,
                _ => true
            }
        } {
            // let owner = "";
            let mut columns = String::new();

            // Get primary key columns from column-level definitions (constraint.primaryKey: true)
            let pk_columns = self.get_primary_key_columns();
            let has_composite_pk = pk_columns.len() > 1;

            let mut st = PgTable {
                table_name: self.table_name.clone(),
                columns: HashMap::new(),
                fks: Default::default(),
                triggers: HashMap::new(),
                indexes: HashMap::new(),
                grants: HashMap::new(),
                primary_key: if pk_columns.is_empty() {
                    None
                } else {
                    Some(crate::loader::PgPrimaryKey {
                        constraint_name: format!("{}_pkey", self.table_name),
                        columns: pk_columns.clone(),
                    })
                },
                sort_order: 0,
                table_comment: None,
                owner: if self.owner.len() > 0 { Some(self.owner.clone()) } else { None },
                security: None,
            };

            changes.create = true;
            changes.columns = self.columns.list.iter().map(|c| c.name.clone()).collect();
            for dc in &self.columns.list {
                let cd = dc.column_def(schema, &self.table_name, file)?;
                let _ = st.columns.insert(dc.get_name(), cd);
                self.comments(&mut comments, schema, &dc.name, &dc.description);
            }

            // Build column definitions
            // If composite PK or table-level PK, don't include pk in column def (will add as separate constraint)
            let skip_column_pk = has_composite_pk;
            for dc in &self.columns.list {
                if let Some(cd) = st.columns.get(dc.name.as_str()) {
                    columns.push_str(cd.def(skip_column_pk).as_str());
                    columns.push_str(", ");
                }
            }

            // Add PRIMARY KEY constraint if composite or table-level PK
            if !pk_columns.is_empty() && has_composite_pk {
                columns.push_str(&format!("PRIMARY KEY ({})", pk_columns.join(", ")));
                columns.push_str(", ");
            } else if !pk_columns.is_empty() {
                // Single column PK from column definition - handled in column def
                // But we still need to add it if st.pks() returns something
                let pks = st.pks();
                if let Some(pks) = pks {
                    columns.push_str(pks.as_str());
                    columns.push_str(", ");
                }
            }
            if let SchemaAndTable = do_create {
                if schema.as_str() != "public" {
                    let _ = write!(sql, "CREATE SCHEMA IF NOT EXISTS {} ", schema);
                    if self.owner.len() > 0 {
                        let _ = write!(sql, "AUTHORIZATION {}", self.owner);
                    }
                    let _ = write!(sql, ";\n");
                }
            }
            if let Some(idx) = columns.rfind(",") {
                columns.remove(idx);
            }

            // Build partition clause from column-level partition_by
            let partition_clause = self.columns.list.iter()
                .find_map(|c| c.partition_by.as_ref().map(|pv| format!(" PARTITION BY {} ({})", pv, c.name)))
                .unwrap_or_default();

            let suffix = format!("{}{}", partition_clause, self.sql);
            let csql = format!("CREATE TABLE {}.{} ({}{}{}){}; \n",
                               schema,
                               self.table_name,
                               columns,
                               if self.constraint.len() > 0 { ", " } else { "" },
                               self.constraint,
                               suffix
            );

            sql.push_str(csql.as_str());

            if self.owner.len() > 0 {
                append(format!(
                    "ALTER TABLE {}.{} OWNER TO {}",
                    schema, self.table_name, self.owner
                ).as_str(), &mut sql, opt.with_ddl_retry);
            }
            // }
            if !opt.exclude_triggers {
                for dt in &self.triggers.list {
                    if let Some(td) = dt.trig_def(schema, &self.table_name) {
                        let _ = writeln!(sql, "{}\n", td);
                        st.triggers.insert(dt.get_name(), dt.to_pg_trigger());
                        changes.triggers.push(dt.name.clone());
                    }
                }
            }
            dbc.get_mut(schema)
                .unwrap()
                .insert(self.table_name.clone(), st);
            exec = true;
        }
        if exec {
            if self.description.len() > 0 {
                changes.comment = true;
                let _ = writeln!(
                    comments,
                    "COMMENT ON TABLE {}.{} IS '{}'; \n",
                    schema, self.table_name, sql_literal(&self.description)
                );
            }

        }

        // [dry-run] the indexes and grants the builders change: they record them in dbc
        let state = |dbc: &InfoSchemaType| dbc.get(schema).and_then(|s| s.get(&self.table_name))
            .map(|t| (t.indexes.clone(), t.grants.clone())).unwrap_or_default();
        let (indexes_before, grants_before) = state(dbc);

        // Generate CREATE INDEX statements for indexes defined in YAML
        let index_builder = crate::index::IndexBuilder::new(&self.columns);
        let indexes_sql = index_builder.generate_sql(schema, &self.table_name, dbc, opt)?;

        // Generate GRANT/REVOKE statements for grants defined in YAML
        let grant_builder = crate::grant::GrantBuilder::new(&self.grant, &self.table_name).column_update(self.label_guarded());
        let mut grants_sql = grant_builder.generate_sql(schema, dbc, opt)?;
        // [colenc] the envelope CHECKs, and UPDATE of the labels the label admin's alone
        // [review 2026-12-02] the envelope CHECKs the table lacks: one there already is no change (each
        // deploy counted one before, and a plan showed it every time)
        let mut envelopes = std::collections::HashSet::new();
        if self.columns.list.iter().any(|c| c.encrypted.is_some()) {
            let t = format!("{}.{}", colenc_ident(schema), colenc_ident(&self.table_name));
            for r in db.query("SELECT conname::text FROM pg_catalog.pg_constraint WHERE conrelid = to_regclass($1)", &[&t]).await
                .map_err(|e| DeployError::from(tr!("loader.catalog", what = "pg_constraint", err = crate::pg_error(&e))))? {
                envelopes.insert(r.get::<_, String>(0));
            }
        }
        grants_sql.push_str(&self.encryption_sql_except(schema, &envelopes));
        let (indexes_after, grants_after) = state(dbc);
        changes.indexes = changed(&indexes_before, &indexes_after);
        changes.grants = changed(&grants_before, &grants_after);

        // [security] the declaration itself is deployed after every table of the run exists
        // (`security::deploy`, from `migrate_plan`): its path may lead to a table further down the file.
        // Here only what the rows below need: as the deploy's options take it
        let security = self.security.as_ref().and_then(|l| l.under(opt.security));

        let mut data = String::new();
        for row in &self.data {
            self.insert(&mut data, row, schema);
        }
        if !data.is_empty() {
            changes.rows = self.data.len();
        }
        // [labac] the owner's own rows go in with FORCE lifted for them: on a table this deploy makes
        // rls, and [review 2026-11-22] on one the deploy before made so - a declaration (or a mode)
        // that takes rls off is deployed after the rows, and `off` leaves the table as it is
        let data = match &security {
            Some(l) if l.rls => l.around_data(schema, &self.table_name, data),
            _ if was_rls => crate::security::force_lifted(schema, &self.table_name, data),
            _ => data,
        };

        let exec = exec || !indexes_sql.is_empty() || !grants_sql.is_empty();

        match callback {
            Some(callback) => {
                let table = format!("{}.{}", schema, self.table_name);
                Ok(callback(vec![sql, comments, indexes_sql, grants_sql, data], Some(&table), changes.some()).map(|_| false)?)
            }
            None => {
                if exec {
                    if !sql.is_empty() {
                        #[cfg(feature = "slog")] log_debug(&tr!("table.log_deploy_sql"), &sql, file, schema);
                        let _ = db.batch_execute(sql.as_str()).await
                            .map_err(|e| Self::refused(DeployStep::Table, sql, e, file))?;
                    }
                    if !comments.is_empty() {
                        #[cfg(feature = "slog")] log_debug(&tr!("table.log_deploy_sql"), &comments, file, schema);
                        let _ = db.batch_execute(comments.as_str()).await
                            .map_err(|e| Self::refused(DeployStep::Comments, comments, e, file))?;
                    }
                    if !indexes_sql.is_empty() {
                        #[cfg(feature = "slog")] log_debug(&tr!("table.log_deploy_sql"), &indexes_sql, file, schema);
                        let _ = db.batch_execute(indexes_sql.as_str()).await
                            .map_err(|e| Self::refused(DeployStep::Indexes, indexes_sql, e, file))?;
                    }
                    if !grants_sql.is_empty() {
                        #[cfg(feature = "slog")] log_debug(&tr!("table.log_deploy_sql"), &grants_sql, file, schema);
                        let _ = db.batch_execute(grants_sql.as_str()).await
                            .map_err(|e| Self::refused(DeployStep::Grants, grants_sql, e, file))?;
                    }
                    if !data.is_empty() {
                        #[cfg(feature = "slog")] log_debug(&tr!("table.log_deploy_sql"), &data, file, schema);
                        let _ = db.batch_execute(data.as_str()).await
                            .map_err(|e| Self::refused(DeployStep::Data, data, e, file))?;
                    }
                }
                Ok(exec)
            }
        }
    }

    #[cfg(feature = "postgres")]
    /// a statement Postgres refused, as it refused it
    fn refused(step: DeployStep, sql: String, err: tokio_postgres::Error, file: &str) -> DeployError {
        DeployError::Pg { step, sql, file: file.to_string(), err }
    }

    /// ", found in file: <file>" in the messages' language, or nothing without a file
    fn in_file(file: Option<&String>) -> String {
        file.map(|f| tr!("table.in_file", file = f)).unwrap_or_default()
    }

    /// One `data` row as an INSERT: each value a literal of its own. A `'` in a value is
    /// doubled (2.3.1) - `O'Brien` ended the literal before, and the statement with it
    fn insert(&self, data: &mut String, row: &Vec<String>, schema: &String) {
        let mut names = String::new();
        let mut vals = String::new();
        let mut pks = String::new();
        for i in 0..row.len() {
            let c = self.columns.list.get(i).unwrap();
            if c.is_pk() {
                if pks.len() > 0 {
                    pks.push_str(", ");
                }
                pks.push_str(c.name.as_str());
            }
            if i > 0 {
                names.push_str(", ");
                vals.push_str(", ");
            }
            names.push_str(c.name.as_str());
            vals.push('\'');
            vals.push_str(&sql_literal(row[i].as_str()));
            vals.push('\'');
        }
        let _ = writeln!(data, " insert into {}.{} ({}) values ({}) ON CONFLICT ({}) DO NOTHING;", schema, self.table_name, names, vals, pks);
    }
    //YTable

    #[inline]
    fn _is_pk(&self, input: &Yaml) -> bool {
        let mut yes = false;
        let constraint = &input["constraint"];
        if !constraint.is_null() {
            if let Some(pk) = constraint["primaryKey"].as_bool() {
                yes = pk;
            }
        }
        yes
    }

    /// column defenition to SQL string
    #[inline]
    fn comments(&self, sql: &mut String, schema: &String, column_name: &String, t: &String) {
        // if let Some(t) = input["description"].as_str() {
        if t.len() > 0 {
            let _ = writeln!(
                sql,
                "COMMENT ON COLUMN {}.{}.{} IS '{}';",
                schema, self.table_name, column_name, sql_literal(t)
            );
        }
    }

    #[cfg(feature = "postgres")]
    /// build the foreign keys - deploy_fk_pg, a statement Postgres refused said as a message
    pub async fn deploy_fk(
        &self,
        schemas: &OrderedHashMap<Schema>,
        dbc: &mut InfoSchemaType,
        db: &mut tokio_postgres::Transaction<'_>,
        schema: &String,
        is_retry: bool,
        file: &str,
        dry_run: Option<&(dyn Fn(Vec<String>) -> Result<(), String> + Send + Sync)>,
    ) -> Result<bool, String> {
        self.deploy_fk_pg(schemas, dbc, db, schema, is_retry, file, dry_run).await.map_err(|e| e.to_string())
    }

    #[cfg(feature = "postgres")]
    /// build the foreign keys, and run them: a statement Postgres refuses is returned
    /// as its native error (error.rs). A dry run hands its receiver the SQL alone
    pub async fn deploy_fk_pg(
        &self,
        schemas: &OrderedHashMap<Schema>,
        dbc: &mut InfoSchemaType,
        db: &mut tokio_postgres::Transaction<'_>,
        schema: &String,
        is_retry: bool,
        file: &str,
        dry_run: Option<&(dyn Fn(Vec<String>) -> Result<(), String> + Send + Sync)>,
    ) -> Result<bool, DeployError> {
        let plan = dry_run.map(sql_only);
        self.deploy_fk_plan_pg(schemas, dbc, db, schema, is_retry, file, plan.as_ref().map(|p| p as &DryRun<'_>)).await
    }

    #[cfg(feature = "postgres")]
    /// [dry-run] deploy_fk_pg, a dry run handing its callback the table's schema.table
    /// and its foreign keys to add, beside the SQL
    #[allow(unused, unused_mut)]
    pub async fn deploy_fk_plan_pg(
        &self,
        // target: &FileVersion,
        schemas: &OrderedHashMap<Schema>, //FilesMap,
        dbc: &mut InfoSchemaType,
        db: &mut tokio_postgres::Transaction<'_>,
        schema: &String,
        is_retry: bool,
        file: &str,
        callback: Option<&DryRun<'_>>,
    ) -> Result<bool, DeployError> {
        let mut sql = String::new();
        // by column - two columns may reference one table - in one order: the same SQL on every run
        let mut fk_list = BTreeMap::new();
        if let Some(ss) = dbc.get(schema) {
            if let Some(ts) = ss.get(&self.table_name) {
                for dc in &self.columns.list {
                    if let Some(constraint) = &dc.constraint {
                        if let Some(fk) = &constraint.foreign_key {
                            let fk_table = &fk.references;
                            let (fk_schema, fk_table) = match fk_table.find(".") {
                                None => (schema.clone(), fk_table.to_string()),
                                Some(i) => {
                                    (fk_table[0..i].to_string(), fk_table[i + 1..].to_string())
                                }
                            };
                            // check for FK already in DB
                            if let Some(a) = dbc.get(schema) {
                                if let Some(b) = a.get(&self.table_name) {
                                    if let Some(_) = b.fks.get(&dc.name) {
                                        continue; // FK found as already created in DB, check the next column
                                    }
                                }
                            }
                            let fk_columns = pks(&fk_schema, &fk_table, schemas);
                            if fk_columns.len() > 0 {
                                fk_list.insert(dc.name.clone(), FKTable {
                                    column: fk_columns,
                                    name: dc.get_name(),
                                    schema: fk_schema,
                                    table: fk_table,
                                    sql: fk.sql.clone(),
                                });
                            }
                        }
                    }
                }
            }
        };
        let exec = fk_list.len() > 0;
        let changes = Changes { foreign_keys: fk_list.keys().cloned().collect(), ..Default::default() };
        for ff in fk_list.values() {
            if let Some(mut ss) = dbc.get_mut(schema) {
                if let Some(mut ts) = ss.get_mut(&self.table_name) {
                    ts.fks.insert(ff.name.clone(), ff.clone());
                }
            }
            let fk_name = pg_name(format!("fk_{}_{}_{}_{}", schema, self.table_name, ff.table, ff.name));
            append(format!(
                "ALTER TABLE {}.{} ADD CONSTRAINT {} FOREIGN KEY ({}) REFERENCES {}.{} ({}) {}",
                schema, self.table_name, fk_name, ff.name, ff.schema, &ff.table, ff.columns(), ff.sql
            ).as_str(), &mut sql, is_retry);
        }

        match callback {
            Some(callback) => {
                let table = format!("{}.{}", schema, self.table_name);
                Ok(callback(vec![sql], Some(&table), changes.some()).map(|_| false)?)
            }
            None => {
                if exec {
                    if let Err(e) = db.batch_execute(sql.as_str()).await {
                        return Err(Self::refused(DeployStep::ForeignKeys, sql, e, file));
                    }
                    Ok(exec)
                } else {
                    // [review 2026-12-02] no foreign key to make: nothing changed (true here counted a
                    // change for every table without one, each deploy - sge took the file as changed)
                    Ok(false)
                }
            }
        }
    }
    /*
        /// calc pseudo weight by constraints count
        // TODO replace to weight calculation: level from a top dictionary table
        pub fn pseudo_weight(&self) -> u8 {
            let mut w = 0;
            for c in &self.columns.list {
                if let Some(x) = &c.constraint {
                    if x.foreign_key.is_some() {
                        w += 1;
                    }
                }
            }
            w
        }
    */
    pub fn is_table_transaction(&self) -> bool {
        self.transaction.as_str() == "table"
            || self.transaction.as_str() == "retry"
    }

    /// Check if this table is a template (should not be created in DB)
    pub fn is_template(&self) -> bool {
        self.is_template.unwrap_or(false)
    }

    /// Merge another table's definition into this table (for template inheritance)
    /// Template columns, triggers, and grants are added first, then this table's definitions override
    pub fn merge_from(&mut self, template: &Table) {
        // Merge columns - template columns come first, table columns override if same name
        let mut merged_columns = OrderedHashMap::new();
        for col in &template.columns.list {
            let _ = merged_columns.append(col.clone());
        }
        for col in &self.columns.list {
            if merged_columns.map.contains_key(&col.name) {
                // Override existing column from template
                if let Some(existing) = merged_columns.get_mut(&col.name) {
                    *existing = col.clone();
                }
            } else {
                let _ = merged_columns.append(col.clone());
            }
        }
        self.columns = merged_columns;

        // Merge triggers - template triggers come first, table triggers override if same name
        let mut merged_triggers = OrderedHashMap::new();
        for trig in &template.triggers.list {
            let _ = merged_triggers.append(trig.clone());
        }
        for trig in &self.triggers.list {
            if merged_triggers.map.contains_key(&trig.name) {
                // Override existing trigger from template
                if let Some(existing) = merged_triggers.get_mut(&trig.name) {
                    *existing = trig.clone();
                }
            } else {
                let _ = merged_triggers.append(trig.clone());
            }
        }
        self.triggers = merged_triggers;

        // Merge grants - template grants come first, then table grants are added
        let mut merged_grants = template.grant.clone();
        merged_grants.extend(self.grant.clone());
        self.grant = merged_grants;

        // Inherit owner if not set
        if self.owner.is_empty() && !template.owner.is_empty() {
            self.owner = template.owner.clone();
        }

        // Inherit description if not set
        if self.description.is_empty() && !template.description.is_empty() {
            self.description = template.description.clone();
        }

        // Inherit sql suffix if not set
        if self.sql.is_empty() && !template.sql.is_empty() {
            self.sql = template.sql.clone();
        }

        // Inherit constraint if not set
        if self.constraint.is_empty() && !template.constraint.is_empty() {
            self.constraint = template.constraint.clone();
        }

        // [security] Inherit the declaration if not set: each partition or child declares it so -
        // [review 2026-11-22] a step naming the template's table is the child's
        if self.security.is_none() && template.security.is_some() {
            self.security = template.security.as_ref().map(|l| l.of_child(&template.table_name, &self.table_name));
        }
        // Note: primary key columns are inherited through merged columns with constraint.primaryKey
    }

    /// Get the primary key columns from columns with constraint.primaryKey = true
    /// Returns columns in order (preserves column order from the columns list)
    pub fn get_primary_key_columns(&self) -> Vec<String> {
        self.columns.list.iter()
            .filter(|c| c.is_pk())
            .map(|c| c.name.clone())
            .collect()
    }
}

impl YGrant {
    fn new(input: Option<&Array>) -> Vec<Self> {
        let mut data = Vec::new();
        if let Some(vv) = input {
            for v in vv {
                data.push(YGrant {
                    all: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "all")),
                    select: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "select")),
                    insert: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "insert")),
                    update: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "update")),
                    delete: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "delete")),
                    truncate: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "truncate")),
                    references: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "references")),
                    trigger: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "trigger")),
                    create: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "create")),
                    connect: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "connect")),
                    temporary: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "temporary")),
                    execute: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "execute")),
                    usage: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "usage")),
                    with_grant_option: crate::utils::as_bool(v, "with_grant_option", false),
                    by: crate::utils::safe_sql_name(crate::utils::as_str_esc(v, "by")),
                });
            }
        }
        data
    }
}

#[derive(Debug)]
enum CreateST {
    None,
    SchemaAndTable,
    TableOnly,
}

/// [dry-run] the keys whose values differ between two states - added, changed, removed -
/// in order
fn changed<V: PartialEq>(before: &HashMap<String, V>, after: &HashMap<String, V>) -> Vec<String> {
    let keys: std::collections::BTreeSet<&String> = before.keys().chain(after.keys()).collect();
    keys.into_iter().filter(|k| before.get(*k) != after.get(*k)).cloned().collect()
}

fn append(sql: &str, buff: &mut String, retry: bool) {
    if retry {
        buff.push_str(RPT1);
        buff.push_str(sql);
        buff.push_str(RPT2);
    } else {
        buff.push_str(sql);
        buff.push_str(";\n");
    }
}

const RPT1: &str = r#"DO
$do$
DECLARE
   lock_timeout CONSTANT text := '1000ms';
   max_attempts CONSTANT INT := 100;
   ddl_completed BOOLEAN := FALSE;
BEGIN

   PERFORM set_config('lock_timeout', lock_timeout, FALSE);

   FOR i IN 1..max_attempts LOOP
      BEGIN
         EXECUTE '"#;

const RPT2: &str = r#"';
         ddl_completed := TRUE;
         EXIT;
      EXCEPTION
         WHEN lock_not_available THEN
           NULL;
      END;
   END LOOP;

   IF ddl_completed THEN
      RAISE INFO 'DDL has been successfully completed';
   ELSE
      RAISE EXCEPTION 'Failed to perform DDL';
   END IF;
END
$do$;
"#;


/// Map serial pseudo-types to their base integer type.
/// Returns `Some(base_type)` for serial/bigserial/smallserial, `None` otherwise.
fn serial_to_base_type(col_type: &str) -> Option<&'static str> {
    match col_type.to_lowercase().as_str() {
        "serial" | "serial4" => Some("integer"),
        "bigserial" | "serial8" => Some("bigint"),
        "smallserial" | "serial2" => Some("smallint"),
        _ => None,
    }
}

/// Type of column type change
#[derive(Debug, PartialEq)]
pub(crate) enum TypeChange {
    /// No change needed
    NoChange,
    /// Size extension (safe) - e.g., varchar(50) -> varchar(100)
    SizeExtension,
    /// Size reduction (potentially destructive) - e.g., varchar(100) -> varchar(50)
    SizeReduction,
    /// Compatible type change (safe) - e.g., int4 -> int8
    Compatible,
    /// Incompatible type change (destructive) - e.g., int -> varchar
    Incompatible,
}

/// Parse size from type string, returns (base_type, size, scale)
/// Examples:
/// - varchar(100) -> ("varchar", Some(100), None)
/// - NUMERIC(10,2) -> ("numeric", Some(10), Some(2))
/// - int4 -> ("int4", None, None)
fn parse_type_size(type_str: &str) -> (String, Option<i32>, Option<i32>) {
    let type_lower = type_str.to_lowercase().trim().to_string();

    if let Some(paren_pos) = type_lower.find('(') {
        let base_type = type_lower[..paren_pos].trim().to_string();
        let params = &type_lower[paren_pos + 1..type_lower.len() - 1];

        if params.contains(',') {
            // NUMERIC(precision, scale)
            let parts: Vec<&str> = params.split(',').collect();
            let precision = parts.get(0).and_then(|s| s.trim().parse::<i32>().ok());
            let scale = parts.get(1).and_then(|s| s.trim().parse::<i32>().ok());
            (base_type, precision, scale)
        } else {
            // varchar(length)
            let size = params.trim().parse::<i32>().ok();
            (base_type, size, None)
        }
    } else {
        (type_lower, None, None)
    }
}

/// Analyze the type change between existing and desired column types
pub(crate) fn analyze_type_change(existing: &str, desired: &str) -> TypeChange {
    let (existing_base, mut existing_size, existing_scale) = parse_type_size(existing);
    let (desired_base, mut desired_size, desired_scale) = parse_type_size(desired);
    // [mapping] a char with no length is a char(1), in PostgreSQL as in the standard: the loader
    // writes bpchar(1) for it, which is no change from a schema's bare char
    let is_char = |t: &str| matches!(t, "char" | "character" | "bpchar");
    if is_char(&existing_base) && existing_size.is_none() { existing_size = Some(1); }
    if is_char(&desired_base) && desired_size.is_none() { desired_size = Some(1); }

    // Normalize base types (int4 == integer == int == serial, etc.)
    // serial/bigserial/smallserial are pseudo-types that create int4/int8/int2 with sequences
    let normalize_base = |t: &str| -> String {
        match t {
            "int" | "int4" | "integer" | "serial" => "int4".to_string(),
            "int8" | "bigint" | "bigserial" | "serial8" => "int8".to_string(),
            "int2" | "smallint" | "smallserial" | "serial2" => "int2".to_string(),
            "float4" | "real" => "float4".to_string(),
            "float" | "float8" | "double precision" | "double" => "float8".to_string(),
            "bool" | "boolean" => "bool".to_string(),
            "varchar" | "character varying" => "varchar".to_string(),
            "char" | "character" | "bpchar" => "char".to_string(),
            "text" => "text".to_string(),
            "numeric" | "decimal" => "numeric".to_string(),
            "timestamptz" | "timestamp with time zone" => "timestamptz".to_string(),
            "timestamp" | "timestamp without time zone" => "timestamp".to_string(),
            "timetz" | "time with time zone" => "timetz".to_string(),
            "time" | "time without time zone" => "time".to_string(),
            "json" | "jsonb" => t.to_string(), // keep distinct, jsonb is different from json
            other => other.to_string(),
        }
    };

    let norm_existing = normalize_base(&existing_base);
    let norm_desired = normalize_base(&desired_base);

    // Same base type - check size changes
    if norm_existing == norm_desired {
        match (&existing_size, &desired_size) {
            (Some(e), Some(d)) => {
                if e == d {
                    // Check scale for NUMERIC
                    match (&existing_scale, &desired_scale) {
                        (Some(es), Some(ds)) if es == ds => TypeChange::NoChange,
                        (Some(es), Some(ds)) if ds > es => TypeChange::SizeExtension,
                        (Some(_), Some(_)) => TypeChange::SizeReduction,
                        (None, None) => TypeChange::NoChange,
                        _ => TypeChange::SizeExtension, // Scale added or removed
                    }
                } else if d > e {
                    TypeChange::SizeExtension
                } else {
                    TypeChange::SizeReduction
                }
            }
            (None, Some(_)) => TypeChange::SizeExtension, // Adding size constraint
            (Some(_), None) => TypeChange::SizeExtension, // Removing size constraint (e.g., varchar(100) -> text)
            (None, None) => TypeChange::NoChange,
        }
    } else {
        // Different base types - check compatibility
        // Safe promotions: int2 -> int4 -> int8, float4 -> float8
        let is_safe_promotion = matches!(
            (norm_existing.as_str(), norm_desired.as_str()),
            ("int2", "int4") | ("int2", "int8") | ("int4", "int8") |
            ("float4", "float8") |
            ("varchar", "text") | ("char", "text") | ("char", "varchar")
        );

        if is_safe_promotion {
            TypeChange::Compatible
        } else {
            // Check if converting to varchar/text with sufficient size
            // These conversions are safe if varchar is large enough to hold the string representation
            let min_varchar_size = match norm_existing.as_str() {
                "int2" => Some(6),      // -32768 to 32767
                "int4" => Some(11),     // -2147483648 to 2147483647
                "int8" => Some(20),     // -9223372036854775808 to 9223372036854775807
                "float4" => Some(15),   // ~7 decimal digits + sign + decimal point + exponent
                "float8" => Some(25),   // ~15 decimal digits + sign + decimal point + exponent
                "numeric" => Some(existing_size.map(|s| s + 2).unwrap_or(40)), // precision + sign + decimal
                "bool" => Some(5),      // "false"
                "timestamp" | "timestamptz" => Some(32), // '2024-01-22 12:34:56.123456+00'
                "time" | "timetz" => Some(18),           // '12:34:56.123456+00'
                "date" => Some(10),     // '2024-01-22'
                "uuid" => Some(36),     // 'xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx'
                "json" | "jsonb" => None, // variable, can't determine safe size
                _ => None,
            };

            // Check if target is varchar/text with sufficient size
            let is_safe_to_varchar = match (norm_desired.as_str(), desired_size) {
                ("text", _) => min_varchar_size.is_some(), // text has no limit
                ("varchar", Some(size)) => min_varchar_size.map_or(false, |min| size >= min),
                ("varchar", None) => min_varchar_size.is_some(), // varchar without size = unlimited
                _ => false,
            };

            if is_safe_to_varchar {
                TypeChange::Compatible
            } else {
                TypeChange::Incompatible
            }
        }
    }
}

#[inline]
/// [fk] A constraint's name as PostgreSQL keeps it, 63 bytes: a longer one cut there
/// could be another column's too - two columns referencing one table. Cut shorter, and
/// a hash of the whole name after it, the same on every run (FNV-1a)
fn pg_name(name: String) -> String {
    if name.len() <= 63 {
        return name;
    }
    let mut h: u32 = 0x811c_9dc5;
    for b in name.bytes() {
        h ^= b as u32;
        h = h.wrapping_mul(0x0100_0193);
    }
    let mut cut = 54;
    while !name.is_char_boundary(cut) {
        cut -= 1;
    }
    format!("{}_{:08x}", &name[..cut], h)
}

#[cfg(test)]
mod fk_name_tests {
    use super::pg_name;

    #[test]
    fn a_long_constraint_name_is_cut_with_its_hash() {
        let short = "fk_s_orders_users_user_id".to_string();
        assert_eq!(pg_name(short.clone()), short);
        let base = "fk_analytics_customer_subscription_events_customer_subscriptions_";
        let (a, b) = (pg_name(format!("{}created_by", base)), pg_name(format!("{}updated_by", base)));
        assert_eq!((a.len(), b.len()), (63, 63));
        assert_ne!(a, b);
        assert_eq!(a, pg_name(format!("{}created_by", base)));
        assert!(pg_name(format!("fk_схема_{}", "т".repeat(40))).len() <= 63);
    }
}

fn pks(schema: &String, table: &String, sks: &OrderedHashMap<Schema>) -> HashSet<String> {
    let mut pk = HashSet::new();
    if let Some(fkst) = sks.get(schema) {
        if let Some(tt) = fkst.tables.get(table) {
            for cc in &tt.columns.list {
                if cc.is_pk() {
                    pk.insert(cc.get_name());
                }
            }
        }
    }
    pk
}
/// A text inside `'...'`: a `'` doubled. A comment's - a description read from the database
/// (`loader`, since 2.2.0) may hold one, `Customer's orders`, and the COMMENT failed - and,
/// since 2.3.1, a `data` row's value
fn sql_literal(t: &str) -> String {
    t.replace('\'', "''")
}

#[cfg(test)]
mod comment_tests {
    /// a description with a `'` - read from the database since 2.2.0 - is one literal
    #[test]
    fn a_comment_with_a_quote_is_one_literal() {
        assert_eq!(super::sql_literal("Customer's orders"), "Customer''s orders");
        assert_eq!(super::sql_literal("plain"), "plain");
    }

    /// [2.3.1] a `data` row's value with a `'` is one literal too: the row is inserted as
    /// it is written, and a value cannot end its literal to add SQL of its own
    #[test]
    fn a_data_value_with_a_quote_is_one_literal() {
        use yaml_rust2::YamlLoader;
        let yaml = "columns:\n\
            \x20 - column: {name: id, type: int, constraint: {primaryKey: true}}\n\
            \x20 - column: {name: name, type: text}\n\
            data:\n  - ['1', \"O'Brien\"]\n  - ['2', \"x'); drop table t; --\"]\n  - ['3', \"it''s\"]\n  - ['4', plain]\n";
        let t = super::Table::new(&YamlLoader::load_from_str(yaml).unwrap().remove(0), "t", None).unwrap();
        let mut sql = String::new();
        for row in &t.data {
            t.insert(&mut sql, row, &"app".to_string());
        }
        let lines: Vec<&str> = sql.lines().map(str::trim).collect();
        assert_eq!(lines, vec![
            "insert into app.t (id, name) values ('1', 'O''Brien') ON CONFLICT (id) DO NOTHING;",
            "insert into app.t (id, name) values ('2', 'x''); drop table t; --') ON CONFLICT (id) DO NOTHING;",
            "insert into app.t (id, name) values ('3', 'it''''s') ON CONFLICT (id) DO NOTHING;",
            "insert into app.t (id, name) values ('4', 'plain') ON CONFLICT (id) DO NOTHING;",
        ]);
    }
}


/// [mapping] char(n) as the loader writes it now, bpchar(n), and a schema's char or char(n): the
/// same length is no change, a bare char is char(1)
#[cfg(test)]
mod char_length_tests {
    use super::{analyze_type_change, TypeChange};

    #[test]
    fn a_char_of_its_length_is_no_change() {
        assert!(matches!(analyze_type_change("bpchar(10)", "char(10)"), TypeChange::NoChange));
        assert!(matches!(analyze_type_change("bpchar(1)", "char"), TypeChange::NoChange));
        assert!(matches!(analyze_type_change("bpchar(1)", "character"), TypeChange::NoChange));
        assert!(matches!(analyze_type_change("bpchar", "char(1)"), TypeChange::NoChange));
        assert!(matches!(analyze_type_change("bpchar(10)", "char(12)"), TypeChange::SizeExtension));
        assert!(matches!(analyze_type_change("bpchar(10)", "char(4)"), TypeChange::SizeReduction));
        // varchar as before
        assert!(matches!(analyze_type_change("varchar(10)", "varchar(10)"), TypeChange::NoChange));
        assert!(matches!(analyze_type_change("varchar(10)", "varchar(20)"), TypeChange::SizeExtension));
    }
}
