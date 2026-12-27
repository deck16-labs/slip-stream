//! The SQL text for the Postgres destination's copy and its bookkeeping
//! tables. Pure functions: nothing here talks to a server.

use super::checks::fnv1a;
use crate::change::{ColumnSpec, SourceType, ValueKind};
use crate::config::names::quote_ident;

pub const PROGRESS: &str = "_slip_stream_progress";
pub const CONFIRMED: &str = "_slip_stream_confirmed";

/// `name` cut to at most `max_bytes`, at a character boundary.
pub fn clip(name: &str, max_bytes: usize) -> &str {
    &name[..name.floor_char_boundary(max_bytes)]
}

/// The copy's name until it is current. Postgres cuts a name longer than 63
/// bytes without a word; this one never is, and the hash keeps the names of
/// two copies that begin alike apart.
pub fn hidden_name(copy: &str) -> String {
    format!("_slip_stream_fill_{}_{:08x}", clip(copy, 36), fnv1a(copy))
}

/// The name Postgres would give the key of a table named `copy`, so that
/// taking that name leaves nothing else to rename. A 63-byte name can end in
/// `_pkey` itself: its key needs another name, or the rename would fail.
pub fn pkey_name(copy: &str) -> String {
    let name = format!("{}_pkey", clip(copy, 58));
    if name == copy {
        format!("{}_pkey1", clip(copy, 57))
    } else {
        name
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CopyColumn {
    pub name: String,
    pub sql_type: String,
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

fn is_unloadable(name: &str) -> bool {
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

/// The copy's type for a column: the source's declared type when it is a
/// loadable built-in Postgres type, `text` for other Postgres types, and the
/// column's kind otherwise.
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
        ValueKind::Text => "text",
    }
    .to_string()
}

pub fn copy_columns(columns: &[ColumnSpec]) -> Vec<CopyColumn> {
    columns
        .iter()
        .map(|c| CopyColumn {
            name: c.name.clone(),
            sql_type: copy_type(c),
        })
        .collect()
}

fn qualified(schema: &str, table: &str) -> String {
    format!("{}.{}", quote_ident(schema), quote_ident(table))
}

fn names(columns: &[CopyColumn], indices: impl Iterator<Item = usize>) -> Vec<String> {
    indices.map(|i| quote_ident(&columns[i].name)).collect()
}

/// One `;`-separated script: the schema (optionally), the copy under its
/// `hidden` name, and the progress and confirmed tables.
pub fn create_sql(
    schema: &str,
    hidden: &str,
    copy: &str,
    columns: &[CopyColumn],
    key: &[usize],
    create_schema: bool,
) -> String {
    let s = quote_ident(schema);
    let mut statements = Vec::new();
    if create_schema {
        statements.push(format!("CREATE SCHEMA {s}"));
    }
    let defs: Vec<String> = columns
        .iter()
        .map(|c| format!("{} {}", quote_ident(&c.name), c.sql_type))
        .collect();
    statements.push(format!(
        "CREATE TABLE {} ({}, CONSTRAINT {} PRIMARY KEY ({}))",
        qualified(schema, hidden),
        defs.join(", "),
        quote_ident(&pkey_name(copy)),
        names(columns, key.iter().copied()).join(", ")
    ));
    statements.push(format!(
        "CREATE TABLE {s}.{PROGRESS} (version integer NOT NULL, source jsonb NOT NULL, \
         source_timeline bigint NOT NULL, slot_start pg_lsn NOT NULL, position pg_lsn, \
         last_commit_at timestamptz, phase text NOT NULL, rows_copied bigint NOT NULL, \
         fill_after jsonb, fill_end pg_lsn)"
    ));
    statements.push(format!(
        "CREATE TABLE {s}.{CONFIRMED} (position pg_lsn PRIMARY KEY, recorded_at timestamptz NOT NULL)"
    ));
    statements.join("; ")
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
                "t.{} = u.v{}::{}",
                quote_ident(&columns[i].name),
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
        })
        .collect()
    }

    #[test]
    fn the_copy_is_created_with_its_bookkeeping() {
        assert_eq!(
            create_sql("search", "hidden", "orders", &cols(), &[0], true),
            "CREATE SCHEMA search; \
             CREATE TABLE search.hidden (id bigint, \"Note\" text, total numeric(10,2), CONSTRAINT orders_pkey PRIMARY KEY (id)); \
             CREATE TABLE search._slip_stream_progress (version integer NOT NULL, source jsonb NOT NULL, source_timeline bigint NOT NULL, slot_start pg_lsn NOT NULL, position pg_lsn, last_commit_at timestamptz, phase text NOT NULL, rows_copied bigint NOT NULL, fill_after jsonb, fill_end pg_lsn); \
             CREATE TABLE search._slip_stream_confirmed (position pg_lsn PRIMARY KEY, recorded_at timestamptz NOT NULL)"
        );
        let mixed = create_sql("search", "H", "Order Lines", &cols(), &[0], false);
        assert!(!mixed.contains("CREATE SCHEMA"));
        assert!(mixed.contains("CREATE TABLE search.\"H\" ("), "{mixed}");
        assert!(
            mixed.contains("CONSTRAINT \"Order Lines_pkey\" PRIMARY KEY (id)"),
            "{mixed}"
        );
    }

    #[test]
    fn the_hidden_copy_and_its_key_are_named_within_63_bytes() {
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

        assert_eq!(pkey_name("orders"), "orders_pkey");
        assert_eq!(pkey_name("orders_pkey"), "orders_pkey_pkey");
        assert_eq!(pkey_name(&"a".repeat(63)), "a".repeat(58) + "_pkey");
        // the copy's own name is taken once the copy has it
        assert_eq!(
            pkey_name(&("b".repeat(58) + "_pkey")),
            "b".repeat(57) + "_pkey1"
        );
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
