// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! SchemaGuard: a PostgreSQL schema declared in YAML, merged into a database.
//!
//! The complete tool is Schema Guard Enterprise (`sge`), built on this crate and
//! just as free - MIT, no license key: a command line, versioned SQL scripts tracked
//! in a history table, dry runs, ETL snapshots and loads, git as a script source,
//! and YT Cluster support. See <https://www.dbinvent.com>.
#![forbid(unsafe_code)]
// [db] without a database's feature only the model is built (Cargo.toml [features]): the
// helpers its deploys use stand unused there
#![cfg_attr(not(feature = "postgres"), allow(dead_code, unused_imports))]

#[cfg(feature = "slog")]
#[macro_use] extern crate slog;
extern crate yaml_rust2;

// [i18n] locales/*.yml, compiled in; a language without a message is English
rust_i18n::i18n!("locales", fallback = "en");

use std::convert::TryFrom;
use std::fs;
use std::result::Result;
#[cfg(feature = "postgres")]
use std::str::FromStr;
use std::sync::{Arc, RwLock};

use lazy_static::lazy_static;


use slog::Logger;
use yaml_rust2::YamlLoader;
use yaml_validator::Validate;

use schema::Schema;

#[cfg(feature = "postgres")]
use crate::loader::load_info_schema;
use crate::utils::OrderedHashMap;

use self::yaml_rust2::Yaml;

pub use i18n::set_lang;
pub use error::{DeployError, DeployStep};
#[cfg(feature = "postgres")]
pub use error::{pg_error, pg_error_in, set_lc_messages};

// first: tr! is declared there, for the modules below
#[macro_use]
mod i18n;
mod error;
/// [dry-run] the dry run's receiver, and the changes it is handed
pub mod changes;
/// [mapping] a schema of one database vendor written as another's
pub mod mapping;
/// [sqlite] SQLite's catalog and deploy, through turso
#[cfg(feature = "sqlite-core")]
pub mod sqlite;
/// [mysql] MySQL's catalog and deploy, through sqlx
#[cfg(feature = "mysql")]
pub mod mysql;
pub mod loader;
pub mod table;
pub mod column;
pub mod index;
pub mod grant;
pub mod security;
pub mod schema;
pub mod superset;
pub mod utils;
mod yaml_validator;

static SCHEMA_YAML: &'static str = include_str!("schema.yaml");
const APP_NAME: &str = "SchemaGuard";

lazy_static! {
    pub(crate) static ref LOG: Arc<RwLock<Option<Logger>>> = Arc::new (RwLock::new(None));

    pub(crate) static ref SCHEMA_YAMLS: Vec<Yaml> = YamlLoader::load_from_str(SCHEMA_YAML).expect("wrong schema");
}

/// The logger for schema_guard's messages. A `lang` value on it, `o!("lang" => "ru")`,
/// is the language of the messages, unless set_lang has set one - see i18n.rs
#[cfg(feature = "slog")]
pub fn set_logger(logger: Logger) {
    i18n::set_logger_lang(i18n::lang_of(&logger));
    let mut log = LOG.write().unwrap();
    *log = Some(logger);
}

#[cfg(feature = "slog")]
pub(crate) fn log_debug(prefix: &str, msg: &String, file: &str, schema: &String) {
    let log = LOG.read().unwrap();
    if let Some(l) = &*log {
        debug!(l, "--{} {}[{}] {}", prefix, file, schema, msg);
    } else {
        println!("{} {}[{}] {}", prefix, file, schema, msg);
    }
}

#[cfg(feature = "slog")]
pub(crate) fn log_info(msg: &String) {
    let log = LOG.read().unwrap();
    if let Some(l) = &*log {
        debug!(l, "{} ", msg);
    } else {
        println!("{}", msg);
    }
}

#[cfg(not(feature = "slog"))]
pub(crate) fn log_info(msg: &String) {
    println!("{}", msg);
}

#[derive(Debug, Clone, Default)]
/// Migration option for column types, indexes, triggers and grant/revoke access.
/// By default, all false - return exception on potentially destructive changes.
/// <li> Use without_failfast=true, to log those SQL without execution
///
pub struct MigrationOptions {
    /// if column type identified less than perform alter, size extend will perform anyway, otherwise ignore changes, also see failfast flag
    /// <li> default: false
    pub with_size_cut: bool,
    /// if index change detected, then perform drop before update, otherwise ignore changes, also see failfast flag
    /// <li> default: false
    pub with_index_drop: bool,
    /// if trigger change detected, then perform drop before update, otherwise ignore changes, also see failfast flag
    /// <li> default: false
    pub with_trigger_drop: bool,
    /// do not perform trigger and creation. default: create trigger.
    /// <li> default: false
    pub exclude_triggers: bool,
    /// if access(grant) change detected, then perform revoke, otherwise ignore changes, also see failfast flag
    /// <li> default: false
    pub with_revoke: bool,
    /// if changes detected AND not set to 'true' for apply, then ignore changes and show generated skipped SQL,
    /// otherwise return exception (default)
    /// <li> default: false - return exception if no "with_xxx" and changes detected
    pub without_failfast: bool,
    /// if ddl statement execution failed, then 100 retry max with delay 1 sec, otherwise return error immediately, default: false
    /// <li> default: false - do not try to retry
    pub with_ddl_retry: bool,
    /// [security] the tables' `security` declarations for this deploy: `Off` - ignored, nothing
    /// installed or registered; `Lsr(traversal)` - registered only, labac's policies taken off where
    /// they were, and with `true` the file's traversal checked (a path leads through tables of the
    /// same file, the aliases unique in it - `security::link`); `Rls` - policies on every declared
    /// table, the paths tested by the database
    /// <li> default: Off
    pub security: crate::security::SecurityMode,
}

/// [options] A builder of the options: the defaults, and each option set by a method
/// of its name - `MigrationOptions::new().with_size_cut(true).security(SecurityMode::Lsr(true))`. A struct
/// literal names every field; the builder keeps working when an option is added.
impl MigrationOptions {
    /// every option at its default: as [`Default`]
    pub fn new() -> MigrationOptions {
        MigrationOptions::default()
    }

    /// apply a narrowing or incompatible column type change
    #[must_use]
    pub fn with_size_cut(mut self, on: bool) -> Self {
        self.with_size_cut = on;
        self
    }

    /// drop and recreate an index (or a primary key) whose definition changed
    #[must_use]
    pub fn with_index_drop(mut self, on: bool) -> Self {
        self.with_index_drop = on;
        self
    }

    /// drop and recreate a trigger whose definition changed
    #[must_use]
    pub fn with_trigger_drop(mut self, on: bool) -> Self {
        self.with_trigger_drop = on;
        self
    }

    /// neither create nor compare triggers
    #[must_use]
    pub fn exclude_triggers(mut self, on: bool) -> Self {
        self.exclude_triggers = on;
        self
    }

    /// revoke a privilege the YAML no longer grants
    #[must_use]
    pub fn with_revoke(mut self, on: bool) -> Self {
        self.with_revoke = on;
        self
    }

    /// skip a refused change and say its SQL, instead of failing
    #[must_use]
    pub fn without_failfast(mut self, on: bool) -> Self {
        self.without_failfast = on;
        self
    }

    /// run each DDL statement in a block that retries on a lock it cannot take
    #[must_use]
    pub fn with_ddl_retry(mut self, on: bool) -> Self {
        self.with_ddl_retry = on;
        self
    }

    /// [security] the tables' declarations for this deploy: off, lsr - with the file's traversal
    /// checked or not - or rls ([`crate::security::SecurityMode`])
    #[must_use]
    pub fn security(mut self, mode: crate::security::SecurityMode) -> Self {
        self.security = mode;
        self
    }
}

pub fn get_schema() -> Vec<Yaml> {
    SCHEMA_YAMLS.clone()
}


#[cfg(feature = "postgres")]
/// Migrate one yaml schema file with options
pub async fn migrate1(schema: Yaml, db_url: &str) -> Result<usize, String> {
    let config = tokio_postgres::config::Config::from_str(db_url)
        .map_err(|e| tr!("lib.parse_db_url", err = pg_error(&e)))?;
    let (mut client, conn) = config.connect(tokio_postgres::NoTls)
        .await.map_err(|e| tr!("lib.connect", err = pg_error(&e)))?;
    tokio::spawn(async move { let _ = conn.await; });
    set_lc_messages(&client, &i18n::lang()).await;
    let mut tx = client.transaction()
        .await.map_err(|e| tr!("lib.transaction", err = pg_error(&e)))?;
    let cnt = migrate(schema, &mut tx, None, "", &MigrationOptions::default()).await?;
    tx.commit().await.map_err(|e| tr!("lib.commit", err = pg_error(&e)))?;
    Ok(cnt)
}

#[cfg(feature = "postgres")]
/// Migrate one yaml schema file with options
pub async fn migrate_opt(schema: Yaml, db_url: &str, opt: &MigrationOptions) -> Result<usize, String> {
    let config = tokio_postgres::config::Config::from_str(db_url)
        .map_err(|e| tr!("lib.parse_db_url", err = pg_error(&e)))?;
    let (mut client, conn) = config.connect(tokio_postgres::NoTls)
        .await.map_err(|e| tr!("lib.connect", err = pg_error(&e)))?;
    tokio::spawn(async move { let _ = conn.await; });
    set_lc_messages(&client, &i18n::lang()).await;
    let mut tx = client.transaction()
        .await.map_err(|e| tr!("lib.transaction", err = pg_error(&e)))?;
    let cnt = migrate(schema, &mut tx, None, "", &opt).await?;
    tx.commit().await.map_err(|e| tr!("lib.commit", err = pg_error(&e)))?;
    Ok(cnt)
}

#[cfg(feature = "postgres")]
/// main entry point to apply schema from yaml to the database
/// return statements to execute
///
pub async fn migrate(schema: Yaml, db: &mut tokio_postgres::Transaction<'_>,
               dry_run: Option<&(dyn Fn(Vec<String>) -> Result<(), String> + Sync + Send)>, file_name: &str,
               opt: &MigrationOptions
) -> Result<usize, String> {
    let plan = dry_run.map(changes::sql_only);
    migrate_plan(schema, db, plan.as_ref().map(|p| p as &changes::DryRun<'_>), file_name, opt).await
}

#[cfg(feature = "postgres")]
/// [dry-run] migrate, a dry run handing its callback each table's schema.table and the
/// changes to make there, beside the SQL
pub async fn migrate_plan(schema: Yaml, db: &mut tokio_postgres::Transaction<'_>,
               callback: Option<&changes::DryRun<'_>>, file_name: &str,
               opt: &MigrationOptions
) -> Result<usize, String> {
    log_info(&format!("{} {} {}", APP_NAME, env!("CARGO_PKG_VERSION"), tr!("lib.banner")));

    // let mut db = dbc.transaction().map_err(|e| format!("{}", e))?;
    let mut cnt = 0;
    // check db connection
    let db_name: String = db.query("select current_database()", &[])
        .await.map_err(|e| tr!("lib.db_connection", err = pg_error(&e)))?[0].get(0);
    // load schema
    let mut info = load_info_schema(db_name.as_str(), db).await?;
    let mut schemas = parse_yaml_schema(schema, file_name)?;
    // [security] the file's declarations linked - a path that reaches an entity the file defines takes
    // its alias - and, under `Lsr(true)`, checked before anything is changed
    if opt.security != security::SecurityMode::Off {
        security::link(&mut schemas, opt.security.traversal())
            .map_err(|e| if file_name.is_empty() { e } else { format!("{e} ({file_name})") })?;
    }
    for s in &schemas.list {
        cnt += s.deploy_all_tables_plan_pg(&mut info, db, callback, opt).await.map_err(|e| e.to_string())?;
    }
    // [security] the declarations, once every table of the file exists (`security::deploy_all`)
    cnt += security::deploy_all(&schemas, &info, db, callback, opt, file_name).await?;

    for s in &schemas.list {
        cnt += s.deploy_all_fk_plan_pg(&schemas, &mut info, db, opt.with_ddl_retry, callback).await.map_err(|e| e.to_string())?;
    }

    Ok(cnt)
}


pub fn load_schema_from_file(filename_yaml: &str) -> Result<Yaml, String> {
    match fs::read_to_string(filename_yaml) {
        Ok(data) => load_schema_from_src(data),
        Err(e) => Err(tr!("lib.load_file", file = filename_yaml, err = e))
    }
}


pub fn load_schema_from_src(data: String) -> Result<Yaml, String> {
     match YamlLoader::load_from_str(data.as_str()) {
        Ok(mut y) => {
            let doc = y.remove(0);
            let context = yaml_validator::Context::try_from(&crate::SCHEMA_YAMLS[..])
                .map_err(|e| tr!("lib.schema_context", err = e))?;

            let yts = match context.get_schema("database") {
                None => { return Err(tr!("lib.schema_database")); }
                Some(y) => y,
            };
            let _ = yts.validate(&context, &doc)
                .map_err(|err| tr!("lib.validation", err = err))?;
            Ok(doc)
        },
        Err(e) => Err(tr!("lib.parsing", err = e)),
    }
}

/// A YAML schema as Apache Superset's import bundle - each file a path and its YAML;
/// `superset::zip` makes the ZIP Superset imports. A template table is left out
pub fn superset_bundle(schema: Yaml, file_name: &str, db: &superset::SupersetDatabase)
    -> Result<Vec<(String, String)>, String> {
    let schemas = parse_yaml_schema(schema, file_name)?;
    Ok(superset::bundle(&superset::datasets_of_schemas(&schemas.list), db, std::time::SystemTime::now()))
}

#[cfg(feature = "postgres")]
/// The tables of the database a transaction runs in - every schema but the system's,
/// read as `migrate` reads them - as Apache Superset's import bundle
pub async fn superset_bundle_db(db: &mut tokio_postgres::Transaction<'_>, target: &superset::SupersetDatabase)
    -> Result<Vec<(String, String)>, String> {
    let db_name: String = db.query("select current_database()", &[])
        .await.map_err(|e| tr!("lib.db_connection", err = pg_error(&e)))?[0].get(0);
    let info = load_info_schema(db_name.as_str(), db).await?;
    Ok(superset::bundle(&superset::datasets_of_info(&info), target, std::time::SystemTime::now()))
}

/// filename is for logging reference only
pub fn parse_yaml_schema(yaml: Yaml, file_name: &str) -> Result<OrderedHashMap<Schema>, String> {
    match yaml["database"].as_vec() {
        None => Err(tr!("lib.empty_file")),
        Some(schemas) => {
            let mut schema_schemas = OrderedHashMap::new();

            for s in schemas {
                match schema_schemas.get_mut(&Schema::schema_name(s)) {
                    None => {
                        let mut ss = Schema::new(&s, file_name);
                        let _ = ss.append(s)?;
                        let _ = schema_schemas.append(ss);
                    }
                    Some(ss) => ss.append(s)?
                }
            }

            // Resolve templates for all schemas
            // First pass: collect all schemas for cross-schema template references
            let schemas_snapshot = schema_schemas.clone();
            for schema in &mut schema_schemas.list {
                schema.resolve_templates(&schemas_snapshot)?;
            }

            Ok(schema_schemas)
        }
    }
}



#[cfg(test)]
mod tests {
    use crate::{load_schema_from_file, load_schema_from_src, parse_yaml_schema, MigrationOptions};

    /// [yaml-validator] the vendored validator still guards the file format: a field
    /// schema.yaml does not define is refused, by name, and a correct file passes
    #[test]
    fn a_file_with_an_unknown_field_is_refused() {
        let file = |extra: &str| format!("database:\n  - schemaName: s\n    tables:\n      - table:\n          tableName: t\n{}          columns:\n            - column: {{ name: id, type: int }}\n", extra);
        assert!(load_schema_from_src(file("")).is_ok());
        let e = load_schema_from_src(file("          colour: red\n")).unwrap_err();
        assert!(e.starts_with("SG-E009 ") && e.contains("colour"), "{}", e);
    }

    #[tokio::test]
    async fn test_schema() {

        let r = parse_yaml_schema(load_schema_from_file("tests/example.yaml").unwrap(), "").unwrap();
        assert_eq!(r.len(), 1);
        let t = r.list.get(0).unwrap().tables.list.get(0).unwrap();
        assert_eq!(t.grant.len(), 1);
        assert_eq!(t.grant.get(0).unwrap().all.as_str(), "postgres");
        assert_eq!(t.grant.get(0).unwrap().by.as_str(), "");
        assert_eq!(t.data.len(), 2);
        assert!(t.data_file.is_some());
        assert_eq!(t.data_file.as_ref().unwrap_or(&"".to_string()).as_str(), "data.cvs");
        let row = t.data.get(0).unwrap();
        assert_eq!(row.len(), 2);
        assert_eq!(row[0].as_str(), "1");
        assert_eq!(row[1].as_str(), "test1");
        let row = t.data.get(1).unwrap();
        assert_eq!(row.len(), 2);
        assert_eq!(row[0].as_str(), "2");
        assert_eq!(row[1].as_str(), "test2");
        let i = t.columns.list.get(0).unwrap().index.as_ref();
        assert!(i.is_some());
        assert_eq!(i.unwrap().name.as_str(), "pk");
        assert_eq!(i.unwrap().sql.as_str(), "");

    }

    #[test]
    fn test_schema_opt() {
        let m = MigrationOptions::default();
        assert!(!m.without_failfast);
        assert!(!m.with_index_drop);
        assert!(!m.with_revoke);
        assert!(!m.with_trigger_drop);
        assert!(!m.exclude_triggers);
    }
}


#[cfg(test)]
mod options_tests {
    use super::*;
    use crate::security::SecurityMode;

    /// [options] the builder sets each option, the rest at their defaults
    #[test]
    fn the_builder_sets_each_option() {
        let o = MigrationOptions::new().with_size_cut(true).with_index_drop(true).with_trigger_drop(true).exclude_triggers(true)
            .with_revoke(true).without_failfast(true).with_ddl_retry(true).security(SecurityMode::Rls);
        assert!(o.with_size_cut && o.with_index_drop && o.with_trigger_drop && o.exclude_triggers && o.with_revoke
            && o.without_failfast && o.with_ddl_retry);
        assert_eq!(o.security, SecurityMode::Rls);
        let d = MigrationOptions::new();
        assert!(!d.with_size_cut && !d.with_revoke);
        assert_eq!(d.security, SecurityMode::Off, "security is off unless a mode is named");
        assert!(!MigrationOptions::new().with_revoke(true).with_revoke(false).with_revoke, "the last call wins");
        // the traversal is the lsr mode's: checked with true, and in no other mode
        assert!(o.security(SecurityMode::Lsr(true)).security.traversal());
        assert!(!SecurityMode::Lsr(false).traversal() && !SecurityMode::Rls.traversal() && !SecurityMode::Off.traversal());
    }
}
