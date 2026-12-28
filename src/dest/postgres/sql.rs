//! The SQL text for the Postgres destination's copies and its bookkeeping
//! tables. Pure functions: nothing here talks to a server.

use super::checks::fnv1a;
use super::types::{OwnType, TypeNames, is_restorable};
use crate::change::{ColumnSpec, SourceType, ValueKind};
use crate::config::names::quote_ident;
use crate::model::Output;

/// Whose copies the schema holds, and where they stand: one row.
pub const PROGRESS: &str = "_slip_stream_progress";
/// What is recorded of each source table, and how far its fill has come.
pub const TABLES: &str = "_slip_stream_tables";
/// The models, each with its phase, for readers and tools too.
pub const MODELS: &str = "_slip_stream_models";
/// The types slip-stream made, each with its definition.
pub const TYPES: &str = "_slip_stream_types";
/// The positions confirmed to the source.
pub const CONFIRMED: &str = "_slip_stream_confirmed";

/// Every table slip-stream keeps beside the copies.
pub const OWN_TABLES: [&str; 5] = [PROGRESS, TABLES, MODELS, TYPES, CONFIRMED];

/// `name` cut to at most `max_bytes`, at a character boundary.
pub fn clip(name: &str, max_bytes: usize) -> &str {
    &name[..name.floor_char_boundary(max_bytes)]
}

/// The name of a model's copy until it is current. Postgres cuts a name longer
/// than 63 bytes without a word; this one never is, and the hash keeps the
/// names of two copies that begin alike apart.
pub fn hidden_name(model: &str) -> String {
    format!("_slip_stream_fill_{}_{:08x}", clip(model, 36), fnv1a(model))
}

/// The name of a model's key: the one Postgres would give it, so that the copy
/// takes its name with nothing else to rename. Tables and indexes share their
/// names in a schema, so when that name is another model's, or too long to
/// stay apart from another's, the key gets one that no model can be called.
pub fn pkey_name(model: &str, models: &[String]) -> String {
    let name = format!("{model}_pkey");
    if name.len() > 63 || models.contains(&name) {
        format!("_slip_stream_pkey_{}_{:08x}", clip(model, 36), fnv1a(model))
    } else {
        name
    }
}

/// A model's table in the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelCopy {
    /// The model's name, which the table has once it is current.
    pub name: String,
    pub columns: Vec<CopyColumn>,
    /// Indices into `columns`, in key order.
    pub key: Vec<usize>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyColumn {
    pub name: String,
    pub sql_type: String,
    /// The operator that compares two of its values.
    pub equals: String,
}

/// Built-in types whose values cannot be loaded back from their text form.
const UNLOADABLE: &[&str] = &[
    "aclitem",
    "gtsvector",
    "pg_brin_bloom_summary",
    "pg_brin_minmax_multi_summary",
    "pg_dependencies",
    "pg_mcv_list",
    "pg_ndistinct",
    "pg_node_tree",
    "regclass",
    "regcollation",
    "regconfig",
    "regdictionary",
    "regnamespace",
    "regoper",
    "regoperator",
    "regproc",
    "regprocedure",
    "regrole",
    "regtype",
];

pub(super) fn is_unloadable(name: &str) -> bool {
    let mut base = name;
    while let Some(stripped) = base.strip_suffix("[]") {
        base = stripped;
    }
    UNLOADABLE.contains(&base)
}

/// The column's source type, when a Postgres source gave one.
pub fn postgres_hint(column: &ColumnSpec) -> Option<&SourceType> {
    column
        .source_type
        .as_ref()
        .filter(|hint| hint.system == "postgres")
}

/// The copy's type for a column whose type is not one of `types`: the source's
/// declared type when it is a loadable built-in Postgres type, `text` for other
/// Postgres types, and the column's kind otherwise.
pub fn copy_type(column: &ColumnSpec) -> String {
    if let Some(hint) = postgres_hint(column) {
        return if hint.builtin && !is_unloadable(&hint.name) {
            hint.name.clone()
        } else {
            "text".to_string()
        };
    }
    match column.kind {
        ValueKind::Int16 => "smallint",
        ValueKind::Int32 => "integer",
        ValueKind::Int64 => "bigint",
        ValueKind::Boolean => "boolean",
        ValueKind::Char => "character",
        // Another kind of source may have enums too, and none that Postgres knows.
        ValueKind::Text | ValueKind::Enum | ValueKind::Other => "text",
        ValueKind::Uuid => "uuid",
        ValueKind::Numeric => "numeric",
        ValueKind::Float32 => "real",
        ValueKind::Float64 => "double precision",
        ValueKind::Date => "date",
        ValueKind::Time => "time without time zone",
        ValueKind::Timestamp => "timestamp without time zone",
        ValueKind::TimestampTz => "timestamp with time zone",
        ValueKind::Bytes => "bytea",
        ValueKind::Json => "jsonb",
    }
    .to_string()
}

/// The columns of a model's copy.
pub fn copy_columns(outputs: &[Output], types: &TypeNames) -> Vec<CopyColumn> {
    outputs
        .iter()
        .map(|output| {
            let own = output.own_type.as_ref().filter(|tree| is_restorable(tree));
            CopyColumn {
                name: output.spec.name.clone(),
                sql_type: match own {
                    Some(tree) => types.sql(tree),
                    None => copy_type(&output.spec),
                },
                equals: own.map_or("=".to_string(), |tree| types.equals(tree)),
            }
        })
        .collect()
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

fn names(columns: &[CopyColumn], indices: impl Iterator<Item = usize>) -> Vec<String> {
    indices.map(|i| quote_ident(&columns[i].name)).collect()
}

/// One `;`-separated script: the schema (optionally), the types the copies need,
/// each copy under its hidden name, and slip-stream's own tables.
pub fn create_sql(
    schema: &str,
    types: &[OwnType],
    copies: &[ModelCopy],
    create_schema: bool,
) -> String {
    let s = quote_ident(schema);
    let mut statements = Vec::new();
    if create_schema {
        statements.push(format!("CREATE SCHEMA {s}"));
    }
    statements.extend(types.iter().map(|own| own.create_sql(schema)));
    let models: Vec<String> = copies.iter().map(|copy| copy.name.clone()).collect();
    for copy in copies {
        let defs: Vec<String> = copy
            .columns
            .iter()
            .map(|c| format!("{} {}", quote_ident(&c.name), c.sql_type))
            .collect();
        statements.push(format!(
            "CREATE TABLE {} ({}, CONSTRAINT {} PRIMARY KEY ({}))",
            qualified(schema, &hidden_name(&copy.name)),
            defs.join(", "),
            quote_ident(&pkey_name(&copy.name, &models)),
            names(&copy.columns, copy.key.iter().copied()).join(", ")
        ));
    }
    statements.push(format!(
        "CREATE TABLE {s}.{PROGRESS} (version integer NOT NULL, source jsonb NOT NULL, \
         source_timeline bigint NOT NULL, slot_start pg_lsn NOT NULL, position pg_lsn, \
         last_commit_at timestamptz, phase text NOT NULL, fill_end pg_lsn)"
    ));
    statements.push(format!(
        "CREATE TABLE {s}.{TABLES} (source_table text PRIMARY KEY, table_id bigint NOT NULL, \
         key jsonb NOT NULL, columns jsonb NOT NULL, rows_read bigint NOT NULL, \
         fill_after jsonb, filled boolean NOT NULL)"
    ));
    statements.push(format!(
        "CREATE TABLE {s}.{MODELS} (model text PRIMARY KEY, source_table text NOT NULL, \
         sql text NOT NULL, phase text NOT NULL, rows_read bigint NOT NULL)"
    ));
    statements.push(format!(
        "CREATE TABLE {s}.{TYPES} (type_name text PRIMARY KEY, source_type text NOT NULL, \
         definition jsonb NOT NULL)"
    ));
    statements.push(format!(
        "CREATE TABLE {s}.{CONFIRMED} (position pg_lsn PRIMARY KEY, recorded_at timestamptz NOT NULL)"
    ));
    statements.join("; ")
}

/// Gives each hidden copy its name.
pub fn rename_sql(schema: &str, copies: &[ModelCopy]) -> String {
    let renames: Vec<String> = copies
        .iter()
        .map(|copy| {
            format!(
                "ALTER TABLE {} RENAME TO {}",
                qualified(schema, &hidden_name(&copy.name)),
                quote_ident(&copy.name)
            )
        })
        .collect();
    renames.join("; ")
}

/// One `$n::text[]` per copy column, in copy-column order.
pub fn upsert_sql(schema: &str, copy: &str, columns: &[CopyColumn], key: &[usize]) -> String {
    let all = names(columns, 0..columns.len()).join(", ");
    let casts: Vec<String> = columns
        .iter()
        .enumerate()
        .map(|(i, c)| format!("v{}::{}", i + 1, c.sql_type))
        .collect();
    let params: Vec<String> = (1..=columns.len())
        .map(|i| format!("${i}::text[]"))
        .collect();
    let aliases: Vec<String> = (1..=columns.len()).map(|i| format!("v{i}")).collect();
    let conflict = names(columns, key.iter().copied()).join(", ");
    let sets: Vec<String> = (0..columns.len())
        .filter(|i| !key.contains(i))
        .map(|i| {
            let n = quote_ident(&columns[i].name);
            format!("{n} = excluded.{n}")
        })
        .collect();
    let action = if sets.is_empty() {
        "DO NOTHING".to_string()
    } else {
        format!("DO UPDATE SET {}", sets.join(", "))
    };
    format!(
        "INSERT INTO {} ({all}) SELECT {} FROM unnest({}) AS u({}) ON CONFLICT ({conflict}) {action}",
        qualified(schema, copy),
        casts.join(", "),
        params.join(", "),
        aliases.join(", ")
    )
}

/// One `$n::text[]` per key column, in key order.
pub fn delete_sql(schema: &str, copy: &str, columns: &[CopyColumn], key: &[usize]) -> String {
    let params: Vec<String> = (1..=key.len()).map(|i| format!("${i}::text[]")).collect();
    let aliases: Vec<String> = (1..=key.len()).map(|i| format!("v{i}")).collect();
    let conds: Vec<String> = key
        .iter()
        .enumerate()
        .map(|(n, &i)| {
            format!(
                "t.{} {} u.v{}::{}",
                quote_ident(&columns[i].name),
                columns[i].equals,
                n + 1,
                columns[i].sql_type
            )
        })
        .collect();
    format!(
        "DELETE FROM {} AS t USING unnest({}) AS u({}) WHERE {}",
        qualified(schema, copy),
        params.join(", "),
        aliases.join(", "),
        conds.join(" AND ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::change::SourceType;

    fn cols() -> Vec<CopyColumn> {
        [
            ("id", "bigint"),
            ("Note", "text"),
            ("total", "numeric(10,2)"),
        ]
        .into_iter()
        .map(|(name, sql_type)| CopyColumn {
            name: name.into(),
            sql_type: sql_type.into(),
            equals: "=".into(),
        })
        .collect()
    }

    fn copy(name: &str, columns: Vec<CopyColumn>, key: &[usize]) -> ModelCopy {
        ModelCopy {
            name: name.into(),
            columns,
            key: key.to_vec(),
        }
    }

    #[test]
    fn the_copies_are_created_with_their_bookkeeping() {
        let copies = [
            copy("Order Lines", cols(), &[1, 0]),
            copy("orders", cols()[..1].to_vec(), &[0]),
        ];
        assert_eq!(
            create_sql("search", &[], &copies, true),
            "CREATE SCHEMA search; \
             CREATE TABLE search.\"_slip_stream_fill_Order Lines_7bf0ae0c\" (id bigint, \"Note\" text, total numeric(10,2), CONSTRAINT \"Order Lines_pkey\" PRIMARY KEY (\"Note\", id)); \
             CREATE TABLE search._slip_stream_fill_orders_325e96ec (id bigint, CONSTRAINT orders_pkey PRIMARY KEY (id)); \
             CREATE TABLE search._slip_stream_progress (version integer NOT NULL, source jsonb NOT NULL, source_timeline bigint NOT NULL, slot_start pg_lsn NOT NULL, position pg_lsn, last_commit_at timestamptz, phase text NOT NULL, fill_end pg_lsn); \
             CREATE TABLE search._slip_stream_tables (source_table text PRIMARY KEY, table_id bigint NOT NULL, key jsonb NOT NULL, columns jsonb NOT NULL, rows_read bigint NOT NULL, fill_after jsonb, filled boolean NOT NULL); \
             CREATE TABLE search._slip_stream_models (model text PRIMARY KEY, source_table text NOT NULL, sql text NOT NULL, phase text NOT NULL, rows_read bigint NOT NULL); \
             CREATE TABLE search._slip_stream_types (type_name text PRIMARY KEY, source_type text NOT NULL, definition jsonb NOT NULL); \
             CREATE TABLE search._slip_stream_confirmed (position pg_lsn PRIMARY KEY, recorded_at timestamptz NOT NULL)"
        );
        assert!(!create_sql("search", &[], &copies, false).contains("CREATE SCHEMA"));

        // a key's name depends on the other models
        let copies = [
            copy("orders", cols(), &[0]),
            copy("orders_pkey", cols(), &[0]),
        ];
        let sql = create_sql("search", &[], &copies, false);
        assert!(
            sql.contains("CONSTRAINT _slip_stream_pkey_orders_325e96ec PRIMARY KEY (id)"),
            "{sql}"
        );
        assert!(
            sql.contains("CONSTRAINT orders_pkey_pkey PRIMARY KEY (id)"),
            "{sql}"
        );
    }

    #[test]
    fn every_copy_is_renamed() {
        let copies = [
            copy("Order Lines", cols(), &[0]),
            copy("orders", cols(), &[0]),
        ];
        assert_eq!(
            rename_sql("search", &copies),
            "ALTER TABLE search.\"_slip_stream_fill_Order Lines_7bf0ae0c\" RENAME TO \"Order Lines\"; \
             ALTER TABLE search._slip_stream_fill_orders_325e96ec RENAME TO orders"
        );
    }

    #[test]
    fn a_hidden_copy_is_named_within_63_bytes() {
        assert_eq!(hidden_name("orders"), "_slip_stream_fill_orders_325e96ec");
        assert_eq!(
            hidden_name("Order Lines"),
            "_slip_stream_fill_Order Lines_7bf0ae0c"
        );
        let long = hidden_name(&"a".repeat(70));
        assert_eq!(
            long,
            format!("_slip_stream_fill_{}_5904740b", "a".repeat(36))
        );
        assert_eq!(long.len(), 63);

        // cut between characters, never inside one
        let accented = hidden_name(&"é".repeat(30));
        assert!(accented.len() <= 63, "{accented}");
        let hash = accented
            .strip_prefix(&format!("_slip_stream_fill_{}_", "é".repeat(18)))
            .unwrap_or_else(|| panic!("{accented}"));
        assert_eq!(hash.len(), 8);
        assert!(hash.chars().all(|c| c.is_ascii_hexdigit()), "{hash}");
    }

    #[test]
    fn every_model_gets_its_own_key_name() {
        let key = |model: &str, models: &[&str]| {
            let models: Vec<String> = models.iter().map(|name| name.to_string()).collect();
            pkey_name(model, &models)
        };
        assert_eq!(key("orders", &["orders"]), "orders_pkey");
        // beside a model of that name
        let beside = ["orders", "orders_pkey"];
        assert_eq!(key("orders", &beside), "_slip_stream_pkey_orders_325e96ec");
        assert_eq!(key("orders_pkey", &beside), "orders_pkey_pkey");

        // 63 bytes with `_pkey`, then one more
        let fits = "a".repeat(58);
        assert_eq!(key(&fits, &[&fits]), format!("{fits}_pkey"));
        let long = "a".repeat(59);
        let name = key(&long, &[&long]);
        assert!(name.starts_with("_slip_stream_pkey_aaaa"), "{name}");
        assert_eq!(name.len(), 63);
        // a name of 63 bytes can end in `_pkey` itself
        let own = "b".repeat(58) + "_pkey";
        assert_eq!(key(&own, &[&own]).len(), 63);

        // two that begin alike
        let (one, two) = ("c".repeat(62) + "1", "c".repeat(62) + "2");
        let both = [one.as_str(), two.as_str()];
        assert_ne!(key(&one, &both), key(&two, &both));
    }

    #[test]
    fn a_batch_is_one_upsert_and_one_delete() {
        assert_eq!(
            upsert_sql("search", "Order Lines", &cols(), &[0]),
            "INSERT INTO search.\"Order Lines\" (id, \"Note\", total) SELECT v1::bigint, v2::text, v3::numeric(10,2) \
             FROM unnest($1::text[], $2::text[], $3::text[]) AS u(v1, v2, v3) \
             ON CONFLICT (id) DO UPDATE SET \"Note\" = excluded.\"Note\", total = excluded.total"
        );
        assert_eq!(
            delete_sql("search", "Order Lines", &cols(), &[0]),
            "DELETE FROM search.\"Order Lines\" AS t USING unnest($1::text[]) AS u(v1) WHERE t.id = u.v1::bigint"
        );
        // every column in the key: nothing to update
        assert!(
            upsert_sql("search", "links", &cols()[..1], &[0])
                .ends_with("ON CONFLICT (id) DO NOTHING")
        );
    }

    #[test]
    fn reserved_words_and_compound_keys_are_quoted_and_ordered() {
        let c: Vec<CopyColumn> = [("select", "integer"), ("b", "text")]
            .into_iter()
            .map(|(name, sql_type)| CopyColumn {
                name: name.into(),
                sql_type: sql_type.into(),
                equals: "=".into(),
            })
            .collect();
        assert_eq!(
            delete_sql("s", "t", &c, &[1, 0]),
            "DELETE FROM s.t AS t USING unnest($1::text[], $2::text[]) AS u(v1, v2) \
             WHERE t.b = u.v1::text AND t.\"select\" = u.v2::integer"
        );
        assert!(
            upsert_sql("s", "t", &c, &[0])
                .contains("ON CONFLICT (\"select\") DO UPDATE SET b = excluded.b")
        );
    }

    fn column(kind: ValueKind, hint: Option<(&str, &str, bool)>) -> ColumnSpec {
        ColumnSpec {
            name: "c".into(),
            kind,
            size: None,
            source_type: hint.map(|(system, name, builtin)| SourceType {
                system: system.into(),
                name: name.into(),
                builtin,
            }),
        }
    }

    #[test]
    fn built_in_types_keep_their_declared_type_and_others_become_text() {
        let pg =
            |name, builtin| copy_type(&column(ValueKind::Text, Some(("postgres", name, builtin))));
        assert_eq!(pg("numeric(10,2)", true), "numeric(10,2)");
        assert_eq!(pg("integer[]", true), "integer[]");
        assert_eq!(pg("\"char\"", true), "\"char\"");
        assert_eq!(pg("regclass", true), "text");
        assert_eq!(pg("regclass[]", true), "text");
        assert_eq!(pg("regclass[][]", true), "text");
        assert_eq!(pg("mood", false), "text");
        assert_eq!(
            copy_type(&column(ValueKind::Int32, Some(("mysql", "int", true)))),
            "integer"
        );
        for (kind, want) in [
            (ValueKind::Int16, "smallint"),
            (ValueKind::Int32, "integer"),
            (ValueKind::Int64, "bigint"),
            (ValueKind::Boolean, "boolean"),
            (ValueKind::Text, "text"),
        ] {
            assert_eq!(copy_type(&column(kind, None)), want);
        }
    }
}
