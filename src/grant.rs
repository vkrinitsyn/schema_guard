// Copyright (c) 2024 Vladimir Krinitsyn (DBinvent.com)
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt::Write;

use crate::loader::{InfoSchemaType, PgGrant};
use crate::table::YGrant;
use crate::MigrationOptions;

/// Collects and generates GRANT/REVOKE statements for table grants
pub struct GrantBuilder<'a> {
    grants: &'a Vec<YGrant>,
    table_name: String,
    /// [colenc] the grantees whose UPDATE is granted by column (`Table::encryption_sql`), not on the table
    column_update: std::collections::HashSet<String>,
}

impl<'a> GrantBuilder<'a> {
    pub fn new(grants: &'a Vec<YGrant>, table_name: &str) -> Self {
        GrantBuilder {
            grants,
            table_name: table_name.to_string(),
            column_update: Default::default(),
        }
    }

    /// [colenc] these grantees' UPDATE is granted by column: a table's UPDATE of theirs is revoked
    pub fn column_update(mut self, grantees: std::collections::HashSet<String>) -> Self {
        self.column_update = grantees;
        self
    }

    /// Generate GRANT/REVOKE SQL statements and update dbc with grants
    pub fn generate_sql(
        &self,
        schema: &str,
        dbc: &mut InfoSchemaType,
        opt: &MigrationOptions,
    ) -> Result<String, String> {
        let mut grants_sql = String::new();
        let mut skipped_sql = String::new();

        // Get existing grants from dbc
        let existing_grants: HashMap<String, PgGrant> = if let Some(ss) = dbc.get(schema) {
            if let Some(ts) = ss.get(&self.table_name) {
                ts.grants.clone()
            } else {
                HashMap::new()
            }
        } else {
            HashMap::new()
        };

        // Build desired grants from YAML, ordered by grantee and privilege: the same
        // SQL on every run - a dry run's plan is compared with an approved one
        let mut desired_grants: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        let mut grant_options: HashMap<String, bool> = HashMap::new();

        for yg in self.grants {
            // Process each privilege type
            let privileges = [
                ("all", &yg.all),
                ("SELECT", &yg.select),
                ("INSERT", &yg.insert),
                ("UPDATE", &yg.update),
                ("DELETE", &yg.delete),
                ("TRUNCATE", &yg.truncate),
                ("REFERENCES", &yg.references),
                ("TRIGGER", &yg.trigger),
            ];

            for (priv_name, grantee) in privileges {
                if !grantee.is_empty() {
                    let entry = desired_grants.entry(grantee.clone()).or_insert_with(BTreeSet::new);
                    if priv_name == "all" {
                        // ALL expands to all table privileges
                        entry.insert("SELECT".to_string());
                        entry.insert("INSERT".to_string());
                        entry.insert("UPDATE".to_string());
                        entry.insert("DELETE".to_string());
                        entry.insert("TRUNCATE".to_string());
                        entry.insert("REFERENCES".to_string());
                        entry.insert("TRIGGER".to_string());
                    } else {
                        entry.insert(priv_name.to_string());
                    }
                    if yg.with_grant_option {
                        grant_options.insert(grantee.clone(), true);
                    }
                }
            }
        }

        // [colenc] the label-guarded grantees' UPDATE goes by column
        for g in &self.column_update {
            if let Some(p) = desired_grants.get_mut(g) {
                p.remove("UPDATE");
            }
        }
        // Compare and generate REVOKE/GRANT statements
        for (grantee, desired_privs) in &desired_grants {
            let existing = existing_grants.get(grantee);

            // Determine what needs to be granted (new privileges)
            let privs_to_grant: Vec<&String> = match existing {
                None => desired_privs.iter().collect(),
                Some(ex) => desired_privs.iter().filter(|p| !ex.privileges.contains(*p)).collect(),
            };

            // Determine what needs to be revoked (removed privileges)
            let mut privs_to_revoke: Vec<&String> = match existing {
                None => vec![],
                Some(ex) => ex.privileges.iter().filter(|p| !desired_privs.contains(*p)).collect(),
            };
            privs_to_revoke.sort();

            // Generate REVOKE statements for changed privileges
            if !privs_to_revoke.is_empty() {
                let privs_str: Vec<&str> = privs_to_revoke.iter().map(|s| s.as_str()).collect();
                let revoke_stmt = format!(
                    "REVOKE {} ON {}.{} FROM {};\n",
                    privs_str.join(", "),
                    schema,
                    self.table_name,
                    grantee
                );

                if opt.with_revoke {
                    grants_sql.push_str(&revoke_stmt);
                } else {
                    if opt.without_failfast {
                        // Show skipped SQL
                        let _ = writeln!(skipped_sql, "-- SKIPPED (with_revoke=false): {}", revoke_stmt.trim());
                    } else {
                        return Err(tr!("grant.changed", grantee = grantee,
                            table = format!("{}.{}", schema, self.table_name), sql = revoke_stmt.trim()));
                    }
                }
            }

            // Generate GRANT statements for new privileges
            if !privs_to_grant.is_empty() {
                let privs_str: Vec<&str> = privs_to_grant.iter().map(|s| s.as_str()).collect();
                let with_grant = if grant_options.get(grantee).unwrap_or(&false) == &true {
                    " WITH GRANT OPTION"
                } else {
                    ""
                };
                let _ = writeln!(
                    grants_sql,
                    "GRANT {} ON {}.{} TO {}{};",
                    privs_str.join(", "),
                    schema,
                    self.table_name,
                    grantee,
                    with_grant
                );
            }

            // Update dbc with new grants (only if we're applying changes)
            if opt.with_revoke || privs_to_revoke.is_empty() {
                if let Some(ss) = dbc.get_mut(schema) {
                    if let Some(ts) = ss.get_mut(&self.table_name) {
                        ts.grants.insert(grantee.clone(), PgGrant {
                            grantee: grantee.clone(),
                            privileges: desired_privs.iter().cloned().collect(),
                            with_grant_option: *grant_options.get(grantee).unwrap_or(&false),
                        });
                    }
                }
            }
        }

        // Handle grantees that exist in DB but not in YAML (revoke all)
        let mut existing_sorted: Vec<(&String, &PgGrant)> = existing_grants.iter().collect();
        existing_sorted.sort_by(|a, b| a.0.cmp(b.0));
        for (grantee, existing) in existing_sorted {
            if !desired_grants.contains_key(grantee) {
                let mut privs_str: Vec<&str> = existing.privileges.iter().map(|s| s.as_str()).collect();
                privs_str.sort();
                if !privs_str.is_empty() {
                    let revoke_stmt = format!(
                        "REVOKE {} ON {}.{} FROM {};\n",
                        privs_str.join(", "),
                        schema,
                        self.table_name,
                        grantee
                    );
                    
                    if opt.with_revoke {
                        grants_sql.push_str(&revoke_stmt);
                        // Remove from dbc
                        if let Some(ss) = dbc.get_mut(schema) {
                            if let Some(ts) = ss.get_mut(&self.table_name) {
                                ts.grants.remove(grantee);
                            }
                        }
                    } else {
                        if opt.without_failfast {
                            // Show skipped SQL
                            let _ = writeln!(skipped_sql, "-- SKIPPED (with_revoke=false): {}", revoke_stmt.trim());
                        } else {
                            return Err(tr!("grant.removed", grantee = grantee,
                                table = format!("{}.{}", schema, self.table_name), sql = revoke_stmt.trim()));
                        }
                    }
                }
            }
        }

        // Log skipped SQL if any
        if !skipped_sql.is_empty() {
            #[cfg(not(feature = "slog"))]
            eprintln!("Skipped grant changes:\n{}", skipped_sql);
        }

        Ok(grants_sql)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn grant(all: &str, select: &str) -> YGrant {
        let s = |v: &str| v.to_string();
        YGrant {
            all: s(all), select: s(select), insert: s(""), update: s(""), delete: s(""),
            truncate: s(""), references: s(""), trigger: s(""), create: s(""), connect: s(""),
            temporary: s(""), execute: s(""), usage: s(""), with_grant_option: false, by: s(""),
        }
    }

    /// a dry run's plan is compared with an approved one: the SQL must not follow a
    /// hash map's order, which changes with each map
    #[test]
    fn grants_in_one_order() {
        let grants = vec![grant("app", ""), grant("", "report"), grant("", "audit")];
        let opt = MigrationOptions::default();
        let sql = |_| GrantBuilder::new(&grants, "t").generate_sql("s", &mut InfoSchemaType::new(), &opt).unwrap();
        let first = sql(0);
        assert_eq!(first, "GRANT DELETE, INSERT, REFERENCES, SELECT, TRIGGER, TRUNCATE, UPDATE ON s.t TO app;\n\
                           GRANT SELECT ON s.t TO audit;\nGRANT SELECT ON s.t TO report;\n");
        for i in 1..20 {
            assert_eq!(sql(i), first);
        }
    }
}
