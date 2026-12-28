//! What the types of the source's own are made of, from its catalog.

use std::collections::BTreeMap;
use std::sync::Arc;

use pgwire_replication::ReplicationClient;

use super::checks::{CheckError, Row, TABLES, TableInfo, select};
use crate::types::{TypeName, TypeTree};

/// A type with its modifier.
type Sized = (u32, i32);

/// One row of `pg_type`.
struct Entry {
    name: TypeName,
    kind: Kind,
    /// The extension it belongs to.
    extension: Option<String>,
}

enum Kind {
    BuiltIn,
    Array(u32),
    Enum(Vec<String>),
    Domain(Sized),
    Composite(Vec<(String, Sized)>),
    Unknown,
}

/// Fills in `own_type` of every column of `tables` whose type does not ship with
/// Postgres.
pub(super) async fn read_types(
    client: &mut ReplicationClient,
    tables: &mut [TableInfo],
) -> Result<(), CheckError> {
    let columns = tables.iter().flat_map(|table| &table.columns);
    let own: Vec<Sized> = columns
        .filter(|column| !column.builtin)
        .map(|column| (column.type_oid, column.type_mod))
        .collect();
    if own.is_empty() {
        return Ok(());
    }
    let entries = read_entries(client, &own).await?;
    let written = read_written(client, &entries, &own).await?;
    for column in tables.iter_mut().flat_map(|table| &mut table.columns) {
        if !column.builtin {
            let of_column = (column.type_oid, column.type_mod);
            column.own_type = Some(Arc::new(tree(of_column, &entries, &written)));
        }
    }
    Ok(())
}

/// Every type that `own` are made of, themselves included.
async fn read_entries(
    client: &mut ReplicationClient,
    own: &[Sized],
) -> Result<BTreeMap<u32, Entry>, CheckError> {
    let oids: Vec<String> = own.iter().map(|(oid, _)| oid.to_string()).collect();
    let reached = format!(
        "with recursive reached (oid) as ( \
           select t.oid from pg_catalog.pg_type t where t.oid in ({}) \
           union \
           select part.oid from reached r \
           join pg_catalog.pg_type t on t.oid = r.oid \
           cross join lateral ( \
             select t.typelem as oid where t.typcategory = 'A' and t.typelem <> 0 \
             union all select t.typbasetype where t.typtype = 'd' \
             union all select a.atttypid from pg_catalog.pg_attribute a \
               where t.typtype = 'c' and a.attrelid = t.typrelid and a.attnum > 0 \
                 and not a.attisdropped) part)",
        oids.join(", ")
    );
    let rows = select(
        client,
        TABLES,
        &format!(
            "{reached} select t.oid, n.nspname, t.typname, t.typtype, \
                    t.typcategory = 'A' and t.typelem <> 0, t.typelem, t.typbasetype, t.typtypmod, \
                    n.nspname = 'pg_catalog', x.extname \
             from reached r join pg_catalog.pg_type t on t.oid = r.oid \
             join pg_catalog.pg_namespace n on n.oid = t.typnamespace \
             left join pg_catalog.pg_depend d \
               on d.classid = 'pg_catalog.pg_type'::pg_catalog.regclass and d.objid = t.oid \
               and d.refclassid = 'pg_catalog.pg_extension'::pg_catalog.regclass and d.deptype = 'e' \
             left join pg_catalog.pg_extension x on x.oid = d.refobjid"
        ),
    )
    .await?;
    let mut entries = BTreeMap::new();
    for row in &rows {
        let row = Row::new(row, TABLES);
        let kind = match row.text(3)? {
            _ if row.flag(4)? => Kind::Array(row.parse(5)?),
            "b" | "r" | "m" if row.flag(8)? => Kind::BuiltIn,
            "e" => Kind::Enum(Vec::new()),
            "d" => Kind::Domain((row.parse(6)?, row.parse(7)?)),
            "c" => Kind::Composite(Vec::new()),
            _ => Kind::Unknown,
        };
        let entry = Entry {
            name: TypeName {
                schema: row.text(1)?.to_string(),
                name: row.text(2)?.to_string(),
            },
            kind,
            extension: row.get(9)?.map(str::to_string),
        };
        entries.insert(row.parse(0)?, entry);
    }
    let rows = select(
        client,
        TABLES,
        &format!(
            "{reached} select e.enumtypid, e.enumlabel \
             from reached r join pg_catalog.pg_enum e on e.enumtypid = r.oid \
             order by e.enumtypid, e.enumsortorder"
        ),
    )
    .await?;
    for row in &rows {
        let row = Row::new(row, TABLES);
        if let Some(Entry {
            kind: Kind::Enum(labels),
            ..
        }) = entries.get_mut(&row.parse(0)?)
        {
            labels.push(row.text(1)?.to_string());
        }
    }
    let rows = select(
        client,
        TABLES,
        &format!(
            "{reached} select t.oid, a.attname, a.atttypid, a.atttypmod \
             from reached r join pg_catalog.pg_type t on t.oid = r.oid and t.typtype = 'c' \
             join pg_catalog.pg_attribute a on a.attrelid = t.typrelid \
             where a.attnum > 0 and not a.attisdropped order by t.oid, a.attnum"
        ),
    )
    .await?;
    for row in &rows {
        let row = Row::new(row, TABLES);
        if let Some(Entry {
            kind: Kind::Composite(fields),
            ..
        }) = entries.get_mut(&row.parse(0)?)
        {
            fields.push((row.text(1)?.to_string(), (row.parse(2)?, row.parse(3)?)));
        }
    }
    Ok(entries)
}

/// How Postgres writes every type that is used with a modifier, and without it.
async fn read_written(
    client: &mut ReplicationClient,
    entries: &BTreeMap<u32, Entry>,
    own: &[Sized],
) -> Result<BTreeMap<Sized, (String, String)>, CheckError> {
    let mut used = own.to_vec();
    for entry in entries.values() {
        match &entry.kind {
            Kind::Domain(base) => used.push(*base),
            Kind::Composite(fields) => used.extend(fields.iter().map(|(_, field)| *field)),
            _ => {}
        }
    }
    // An array has the modifier of its elements.
    let elements =
        used.clone()
            .into_iter()
            .filter_map(|(oid, modifier)| match entries.get(&oid)?.kind {
                Kind::Array(element) => Some((element, modifier)),
                _ => None,
            });
    used.extend(elements.collect::<Vec<_>>());
    let values: Vec<String> = used
        .iter()
        .map(|(oid, modifier)| format!("({oid}::pg_catalog.oid, {modifier})"))
        .collect();
    let rows = select(
        client,
        TABLES,
        &format!(
            "select distinct o, m, pg_catalog.format_type(o, m), pg_catalog.format_type(o, -1) \
             from (values {}) used (o, m)",
            values.join(", ")
        ),
    )
    .await?;
    let mut written = BTreeMap::new();
    for row in &rows {
        let row = Row::new(row, TABLES);
        let names = (row.text(2)?.to_string(), row.text(3)?.to_string());
        written.insert((row.parse(0)?, row.parse(1)?), names);
    }
    Ok(written)
}

fn tree(
    (oid, modifier): Sized,
    entries: &BTreeMap<u32, Entry>,
    written: &BTreeMap<Sized, (String, String)>,
) -> TypeTree {
    let Some(entry) = entries.get(&oid) else {
        return TypeTree::Unknown;
    };
    let tree = |of: Sized| Box::new(tree(of, entries, written));
    let names = written.get(&(oid, modifier));
    if let Kind::Array(element) = entry.kind {
        return TypeTree::Array(tree((element, modifier)));
    }
    if let Some(extension) = &entry.extension {
        let modifier = names.and_then(|(full, bare)| full.strip_prefix(bare.as_str()));
        return TypeTree::Extension {
            extension: extension.clone(),
            name: entry.name.name.clone(),
            modifier: modifier.unwrap_or_default().to_string(),
        };
    }
    match &entry.kind {
        Kind::BuiltIn => match names {
            Some((full, _)) => TypeTree::BuiltIn(full.clone()),
            None => TypeTree::Unknown,
        },
        Kind::Enum(labels) => TypeTree::Enum(entry.name.clone(), labels.clone()),
        Kind::Domain(base) => TypeTree::Domain(entry.name.clone(), tree(*base)),
        Kind::Composite(fields) => {
            let fields = fields.iter().map(|(name, of)| (name.clone(), *tree(*of)));
            TypeTree::Composite(entry.name.clone(), fields.collect())
        }
        Kind::Array(_) | Kind::Unknown => TypeTree::Unknown,
    }
}
