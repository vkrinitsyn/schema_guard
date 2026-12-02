// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
//! [e2e] One schema's life on each database, as an application deploys it: version 1 made;
//! version 2 - a column added, a type widened, an index added - applied in place, the rows kept;
//! version 2 again: nothing to do. On PostgreSQL also an encrypted column: bytea, its version
//! column, and a CHECK that refuses a plain value.
//!
//! - PostgreSQL: a throwaway cluster (tests/common), skipped with a note when none is installed
//! - SQLite: turso on a file (feature `sqlite`)
//! - MySQL: `SG_MYSQL_URL=mysql://user:pw@host:3306/db` (feature `mysql`), a server of its own;
//!   skipped with a note without it
//!
//! .github/workflows/e2e.yml runs it with every feature and a MySQL service.
mod common;

use yaml_rust2::{Yaml, YamlLoader};

const V1: &str = "database:
  - schemaName: public
    tables:
      - table:
          tableName: e2e_items
          columns:
            - column: {name: id, type: int, constraint: {primaryKey: true}}
            - column: {name: name, type: varchar(20)}
";

const V2: &str = "database:
  - schemaName: public
    tables:
      - table:
          tableName: e2e_items
          columns:
            - column: {name: id, type: int, constraint: {primaryKey: true}}
            - column: {name: name, type: varchar(80), index: {name: e2e_items_name_idx}}
            - column: {name: note, type: text}
";

const ENC: &str = "database:
  - schemaName: public
    tables:
      - table:
          tableName: e2e_secrets
          columns:
            - column: {name: id, type: int, constraint: {primaryKey: true}}
            - column: {name: secret, type: text, encrypted: {versionColumn: secret_ver}}
";

fn yaml(s: &str) -> Yaml {
    YamlLoader::load_from_str(s).unwrap().remove(0)
}

/// what a deploy of `y` would run on the database now: a dry run, rolled back - taken before a
/// deploy that should have nothing to do, and said when it has something
async fn would_run(url: &str, y: &str) -> Vec<String> {
    let (mut client, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls).await.unwrap();
    tokio::spawn(async move { let _ = conn.await; });
    let mut tx = client.transaction().await.unwrap();
    let seen = std::sync::Mutex::new(Vec::new());
    let collect = |sql: Vec<String>| -> Result<(), String> {
        seen.lock().unwrap().extend(sql);
        Ok(())
    };
    schema_guard_tokio::migrate(yaml(y), &mut tx, Some(&collect), "", &schema_guard_tokio::MigrationOptions::default())
        .await.unwrap();
    tx.rollback().await.unwrap();
    seen.into_inner().unwrap()
}

#[tokio::test]
async fn postgres_made_changed_in_place_then_nothing_to_do() {
    let Some(pg) = common::Pg::start("e2e") else {
        eprintln!("skipped: no PostgreSQL installed");
        return;
    };
    let url = pg.url();
    assert!(schema_guard_tokio::migrate1(yaml(V1), &url).await.unwrap() > 0, "version 1 made");
    let c = pg.client().await;
    c.batch_execute("INSERT INTO e2e_items VALUES (1, 'kept')").await.unwrap();
    assert!(schema_guard_tokio::migrate1(yaml(V2), &url).await.unwrap() > 0, "version 2 changed something");
    let len: i32 = c.query_one("SELECT character_maximum_length::int FROM information_schema.columns
        WHERE table_name = 'e2e_items' AND column_name = 'name'", &[]).await.unwrap().get(0);
    assert_eq!(len, 80, "the type widened");
    let note: i64 = c.query_one("SELECT count(*) FROM information_schema.columns WHERE table_name = 'e2e_items' AND column_name = 'note'", &[])
        .await.unwrap().get(0);
    assert_eq!(note, 1, "the column added");
    let idx: i64 = c.query_one("SELECT count(*) FROM pg_indexes WHERE tablename = 'e2e_items' AND indexname = 'e2e_items_name_idx'", &[])
        .await.unwrap().get(0);
    assert_eq!(idx, 1, "the index added");
    let kept: String = c.query_one("SELECT name FROM e2e_items WHERE id = 1", &[]).await.unwrap().get(0);
    assert_eq!(kept, "kept", "the row kept");
    // what the deploy is about to run, said if it runs anything
    let planned = would_run(&url, V2).await;
    let again = schema_guard_tokio::migrate1(yaml(V2), &url).await.unwrap();
    assert_eq!(again, 0, "version 2 again: nothing to do - its dry run before it: {:?}", planned);

    // an encrypted column: bytea, its version column, envelopes only
    schema_guard_tokio::migrate1(yaml(ENC), &url).await.unwrap();
    let t: String = c.query_one("SELECT data_type::text FROM information_schema.columns WHERE table_name = 'e2e_secrets' AND column_name = 'secret'", &[])
        .await.unwrap().get(0);
    assert_eq!(t, "bytea", "an encrypted column holds envelopes: bytea");
    let ver: i64 = c.query_one("SELECT count(*) FROM information_schema.columns WHERE table_name = 'e2e_secrets' AND column_name = 'secret_ver'", &[])
        .await.unwrap().get(0);
    assert_eq!(ver, 1, "its version column made");
    let plain = c.batch_execute("INSERT INTO e2e_secrets (id, secret) VALUES (1, convert_to('plain', 'UTF8'))").await;
    assert!(plain.is_err(), "a plain value is refused");
    // an envelope's shape, as the CHECK takes it (Table::encryption_sql): YTE1, its key name's length,
    // the key name, then the nonce and the tag - 33 bytes and the key name's at least
    let envelope = format!("{}02{}{}", schema_guard_tokio::column::ENVELOPE_HEX, "6b31", "00".repeat(32));
    c.batch_execute(&format!("INSERT INTO e2e_secrets (id, secret, secret_ver) VALUES (2, '\\x{}'::bytea, 'k1')", envelope))
        .await.unwrap();
    let planned = would_run(&url, ENC).await;
    let again = schema_guard_tokio::migrate1(yaml(ENC), &url).await.unwrap();
    assert_eq!(again, 0, "applied again: nothing to do - its dry run before it: {:?}", planned);
}

#[cfg(feature = "sqlite")]
#[tokio::test]
async fn sqlite_on_a_file_made_changed_in_place_then_nothing_to_do() {
    use schema_guard_tokio::mapping::{Mapping, Source};
    use schema_guard_tokio::{sqlite, MigrationOptions};
    let m = Mapping::builtin("postgres", "sqlite").unwrap().unwrap();
    let map = |s: &str| m.apply(&yaml(s), &Source::parse("sqlite.3").unwrap()).unwrap_or_else(|r| panic!("refused: {:#?}", r)).schema;
    let dir = std::env::temp_dir().join(format!("sg-e2e-sqlite-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let file = dir.join("app.db");
    let c = turso::Builder::new_local(file.to_str().unwrap()).build().await.unwrap().connect().unwrap();
    let opt = MigrationOptions::default();
    assert!(!sqlite::migrate(map(V1), &c, false, "V1", &opt).await.unwrap().statements.is_empty(), "version 1 made");
    c.execute("INSERT INTO e2e_items VALUES (1, 'kept')", ()).await.unwrap();
    let v2 = sqlite::migrate(map(V2), &c, false, "V2", &opt).await.unwrap();
    assert!(!v2.statements.is_empty(), "version 2 changed something");
    let mut cols = Vec::new();
    let mut rows = c.query("SELECT name FROM pragma_table_info('e2e_items')", ()).await.unwrap();
    while let Some(r) = rows.next().await.unwrap() {
        cols.push(r.get::<String>(0).unwrap());
    }
    assert!(cols.contains(&"note".to_string()), "the column added: {:?}", cols);
    let mut rows = c.query("SELECT name FROM e2e_items WHERE id = 1", ()).await.unwrap();
    assert_eq!(rows.next().await.unwrap().unwrap().get::<String>(0).unwrap(), "kept", "the row kept");
    let again = sqlite::migrate(map(V2), &c, false, "V2", &opt).await.unwrap();
    assert!(again.statements.is_empty(), "version 2 again: {:?}", again.statements);
    drop(c);
    // the file, opened again: the schema is there
    let c = turso::Builder::new_local(file.to_str().unwrap()).build().await.unwrap().connect().unwrap();
    assert!(sqlite::migrate(map(V2), &c, false, "V2", &opt).await.unwrap().statements.is_empty(), "the file holds version 2");
    let _ = std::fs::remove_dir_all(&dir);
}

#[cfg(feature = "mysql")]
#[tokio::test]
async fn mysql_made_changed_in_place_then_nothing_to_do() {
    use schema_guard_tokio::mapping::{Mapping, Source};
    use schema_guard_tokio::{mysql, MigrationOptions};
    use sqlx::{Connection, Row};
    let Some(url) = std::env::var("SG_MYSQL_URL").ok().filter(|v| !v.is_empty()) else {
        eprintln!("skipped: SG_MYSQL_URL names no MySQL server");
        return;
    };
    let db = url.rsplit('/').next().unwrap_or("").split('?').next().unwrap_or("").to_string();
    let m = Mapping::builtin("postgres", "mysql").unwrap().unwrap();
    let map = |s: &str| m.apply(&yaml(s), &Source::parse("mysql.8.0").unwrap()).unwrap_or_else(|r| panic!("refused: {:#?}", r)).schema;
    let mut c = sqlx::MySqlConnection::connect(&url).await.unwrap();
    sqlx::raw_sql("DROP TABLE IF EXISTS e2e_items").execute(&mut c).await.unwrap();
    let opt = MigrationOptions::default();
    assert!(!mysql::migrate(map(V1), &mut c, false, "V1", &opt).await.unwrap().statements.is_empty(), "version 1 made");
    sqlx::raw_sql("INSERT INTO e2e_items VALUES (1, 'kept')").execute(&mut c).await.unwrap();
    assert!(!mysql::migrate(map(V2), &mut c, false, "V2", &opt).await.unwrap().statements.is_empty(), "version 2 changed something");
    let len: i64 = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT CAST(character_maximum_length AS SIGNED) FROM information_schema.columns
        WHERE table_schema = '{db}' AND table_name = 'e2e_items' AND column_name = 'name'"))).fetch_one(&mut c).await.unwrap().get(0);
    assert_eq!(len, 80, "the type widened");
    let note: i64 = sqlx::query(sqlx::AssertSqlSafe(format!("SELECT COUNT(*) FROM information_schema.columns
        WHERE table_schema = '{db}' AND table_name = 'e2e_items' AND column_name = 'note'"))).fetch_one(&mut c).await.unwrap().get(0);
    assert_eq!(note, 1, "the column added");
    let kept: String = sqlx::query("SELECT name FROM e2e_items WHERE id = 1").fetch_one(&mut c).await.unwrap().get(0);
    assert_eq!(kept, "kept", "the row kept");
    let again = mysql::migrate(map(V2), &mut c, false, "V2", &opt).await.unwrap();
    assert!(again.statements.is_empty(), "version 2 again: {:?}", again.statements);
}
