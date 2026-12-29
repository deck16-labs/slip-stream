//! The startup checks on a Postgres source, and what each problem says.

use std::collections::BTreeSet;
use std::fmt;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use std::time::Duration;

use pgwire_replication::{QueryRow, ReplicationClient};

use super::connect::Endpoint;
use super::fill::KeyOperators;
use super::mapper::kind;
use crate::change::{ColumnSpec, DecimalSize, SourceType, ValueKind};
use crate::config::TableName;
use crate::config::names::quote_ident;
use crate::config::problem::suggest;
use crate::model::{
    Catalog, Collation, CollationRules, MissingTable, ModelProblem, SourceColumn, SourceTable, Uses,
};
use crate::pg::{ServerInstance, sql_literal};
use crate::position::Position;
use crate::source::TableShape;
use crate::source::postgres::lsn;
use crate::start_over::StartsOver;
use crate::types::TypeTree;

/// The oldest server slip-stream reads: Postgres 14.
const MIN_VERSION_NUM: u32 = 140000;

/// The first server whose publications can publish stored generated columns.
const PUBLISHES_GENERATED: u32 = 180000;

/// The setting that makes one publish them.
const PUBLISH_GENERATED: &str = "publish_generated_columns = stored";

/// What a step costs, for messages: `ADD PRIMARY KEY`, unless it takes an index
/// that is there, and the end of `REPLICA IDENTITY FULL`.
const BUILDS_INDEX: &str = "\n  ADD PRIMARY KEY builds an index, and locks the table meanwhile.";
const LOSES_OLD_ROWS: &str = "\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.";

/// Why `publish_whole` is a transaction, for messages. Postgres reads a change
/// with the publication as it was at that time.
const ONE_TRANSACTION: &str = "\n  Run BEGIN to COMMIT as one transaction: a change made between DROP and ADD would otherwise never be sent.";

/// The oid of the collation a text has unless something says otherwise.
const DEFAULT_COLLATION: u32 = 100;

/// The oids of the types whose text form no setting changes and is what `::text`
/// gives, themselves or as the elements of an array. The others depend on a time
/// zone, a style, or a `search_path`, or have a cast of their own, as `inet` has. So
/// has `xml`, whose text form leaves its declaration out and whose cast keeps it.
const TEXT_FORMS: &str = "16, 20, 21, 23, 25, 114, 700, 701, 774, 829, 1042, 1043, 1083, 1560, 1562, 1700, 2950, 3614, 3615, 3802";

/// What each group of catalog queries checks, for `CheckError::Query`.
pub(super) const TABLES: &str = "the tables";
const PUBLICATION: &str = "the publication";
pub(super) const SLOT: &str = "the replication slot";
pub(super) const SERVER: &str = "the server";

/// A column of the table, as the catalog has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogColumn {
    /// Its number (`attnum`), which Postgres never gives to another column of
    /// the table, not even once this one is dropped.
    pub number: i16,
    pub name: String,
    pub type_oid: u32,
    /// The type modifier (`atttypmod`); `-1` means none.
    pub type_mod: i32,
    /// The declared type, as `format_type` writes it.
    pub declared: String,
    /// Whether the type ships with Postgres: a base, range, or multirange type
    /// in `pg_catalog`, or an array of one.
    pub builtin: bool,
    /// Whether it can hold a value so large that Postgres stores it apart from
    /// its row, and leaves it out of a change that did not touch it.
    pub large: bool,
    /// The type under the domains its type is made of; its own if it is none.
    pub base_type_oid: u32,
    /// That type's modifier, which a domain has for its columns.
    pub base_type_mod: i32,
    /// Whether that type is composite.
    pub composite: bool,
    /// Whether that type is an enum.
    pub is_enum: bool,
    /// Whether the text it travels as is what `::text` gives under any settings.
    pub casts_to_text: bool,
    /// What its type is made of, when it does not ship with Postgres. Only
    /// `read_types` fills it in.
    pub own_type: Option<Arc<TypeTree>>,
    /// `None` when its type has none.
    pub collation: Option<Collation>,
    pub generated: Generated,
    /// What the fill compares it with, when it is in the key.
    pub operators: KeyOperators,
    /// The schemas that hold them, which a role needs `USAGE` on to name them.
    pub operator_schemas: Vec<String>,
}

/// What tells a column from any other that takes its name, and from itself with
/// another type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ColumnId {
    pub number: i16,
    pub type_oid: u32,
    pub type_mod: i32,
}

/// Whether a column is generated, from `attgenerated`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Generated {
    No,
    Stored,
    Virtual,
}

impl CatalogColumn {
    pub fn id(&self) -> ColumnId {
        ColumnId {
            number: self.number,
            type_oid: self.type_oid,
            type_mod: self.type_mod,
        }
    }

    /// The hint a change batch carries for a column of this type.
    pub fn source_type(&self) -> SourceType {
        SourceType {
            system: "postgres".to_string(),
            name: self.declared.clone(),
            builtin: self.builtin,
        }
    }

    /// How a change batch carries it.
    pub fn spec(&self) -> ColumnSpec {
        ColumnSpec {
            name: self.name.clone(),
            kind: kind(self.base_type_oid, self.is_enum),
            size: match self.base_type_oid {
                1700 => decimal_size(self.base_type_mod),
                _ => None,
            },
            source_type: Some(self.source_type()),
        }
    }

    /// What a model may do with it. A domain counts as the type under it, as it does
    /// for Postgres's operators.
    fn uses(&self) -> Uses {
        match (self.spec().kind, self.base_type_oid, self.collation) {
            _ if self.composite => Uses::Nothing,
            // text, character varying, character
            (_, 25 | 1042 | 1043, Some(collation)) => Uses::Text(collation),
            (ValueKind::Time | ValueKind::Bytes | ValueKind::Json | ValueKind::Other, ..) => {
                Uses::NullTest
            }
            _ => Uses::All,
        }
    }
}

/// The size of a `numeric` with this modifier, if it has one that Arrow has too.
/// Postgres packs the precision and the scale, which is a signed number of 11 bits.
fn decimal_size(type_mod: i32) -> Option<DecimalSize> {
    let packed = u32::try_from(type_mod.checked_sub(4)?).ok()?;
    let scale = i32::try_from(packed & 0x7FF).expect("it has 11 bits");
    DecimalSize::of(packed >> 16, (scale ^ 0x400) - 0x400)
}

/// An ordinary table, as the catalog has it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableInfo {
    pub table: TableName,
    pub oid: u32,
    /// In column order, without dropped columns.
    pub columns: Vec<CatalogColumn>,
    /// The key's column names, in key order. Empty when it has no key, which
    /// is S8.
    pub key: Vec<String>,
    /// The index the key comes from, unless the table has a primary key.
    pub identity_index: Option<String>,
    /// Whether the table is `REPLICA IDENTITY FULL`.
    pub full: bool,
    /// The tables that inherit from it, named as SQL names them.
    pub children: Vec<String>,
    /// The planner's estimate of the table's rows (`reltuples`), rounded;
    /// `None` until the table is first vacuumed or analyzed.
    pub estimated_rows: Option<u64>,
}

/// What a table needs before it can be `REPLICA IDENTITY FULL`.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct BeforeFull {
    pub generated: Option<Unsent>,
    /// The pipeline's publication, when it has a column list for the table. S13
    /// says so too, but its steps may be run after these.
    pub whole: Option<String>,
    pub key: Option<NewPrimaryKey>,
}

/// Stored generated columns that a publication of their table leaves out. From
/// Postgres 18 on, the table then takes no `UPDATE` and no `DELETE` once it is
/// `REPLICA IDENTITY FULL`, no matter who reads the publication.
#[derive(Debug, PartialEq, Eq)]
pub struct Unsent {
    pub columns: Vec<String>,
    /// The pipeline's publication, if it leaves them out.
    pub publication: Option<String>,
    /// The others that do.
    pub others: Vec<String>,
}

/// How a table gets the primary key that slip-stream needs with `FULL`.
#[derive(Debug, PartialEq, Eq)]
pub enum NewPrimaryKey {
    /// From its replica identity's index, which is then not built again.
    Index(String),
    /// Over these columns, where Postgres would refuse that index.
    Columns(Vec<String>),
}

/// Why Postgres would refuse every `UPDATE` and `DELETE` on a table once it is
/// `REPLICA IDENTITY FULL`, when no setting of a publication helps.
#[derive(Debug, PartialEq, Eq)]
pub enum Unfit {
    /// It has this virtual generated column.
    Virtual(String),
    /// This publication, which is not the pipeline's, has a column list for it. It
    /// may name every column: Postgres takes no list at all.
    ColumnList {
        publication: String,
        /// Whether the table has stored generated columns that the publication
        /// leaves out once the list is gone.
        unsent: bool,
    },
}

/// What must happen before a table is published, so that it goes on taking updates
/// and deletes.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct BeforePublishing {
    /// It must not be `REPLICA IDENTITY FULL` any more, because of this virtual
    /// generated column.
    pub default_identity: Option<String>,
    /// The publication must send these. When the table must not be `FULL`, they
    /// are the key's.
    pub generated: Option<UnsentIdentity>,
}

/// The tables that a new publication would keep from taking updates and deletes, if
/// S10's steps did nothing about it.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct HarmedTables {
    /// Those that are `REPLICA IDENTITY FULL` and have generated columns that it can
    /// publish.
    pub full: Vec<TableName>,
    /// Those whose keys have such columns.
    pub keys: Vec<TableName>,
    /// Those that are `REPLICA IDENTITY FULL` and have virtual ones, which it
    /// cannot publish.
    pub with_virtual: Vec<TableName>,
}

/// Stored generated columns of a table's replica identity that the pipeline's
/// publication does not send unless a column list names them. From Postgres 18 on,
/// a table takes no `UPDATE` and no `DELETE` once a publication has it that leaves
/// one of them out.
#[derive(Debug, PartialEq, Eq)]
pub struct UnsentIdentity {
    pub columns: Vec<String>,
    /// Whether the table is `REPLICA IDENTITY FULL`, so that every column counts.
    /// Otherwise these are in its key.
    pub full: bool,
}

/// A problem the startup checks found. Each message names what to fix and
/// never holds a secret.
#[derive(Debug)]
pub enum CheckError {
    /// S1
    CannotConnect { at: Endpoint, reason: String },
    /// S2
    LoginRejected { at: Endpoint, reason: String },
    /// S3
    NoReplicationRole { at: Endpoint, user: String },
    /// S4
    ServerTooOld { at: Endpoint, version: String },
    /// S5
    WalLevel { at: Endpoint, value: String },
    /// S7
    NotATable {
        table: TableName,
        kind: &'static str,
    },
    /// S8
    NoKey { table: TableName },
    /// S8
    IdentityNothing { table: TableName },
    /// S8: the index a replica identity names was dropped. `primary` says
    /// whether the table has a primary key.
    IdentityIndexGone { table: TableName, primary: bool },
    /// S9
    LargeValues {
        table: TableName,
        columns: Vec<String>,
        first: Box<BeforeFull>,
        slot: String,
    },
    /// S9 for a table that must not be `REPLICA IDENTITY FULL`.
    NeverFull {
        table: TableName,
        columns: Vec<String>,
        /// Those of `columns` that are in its key.
        key: Vec<String>,
        why: Box<Unfit>,
        /// Whether it is that already, and only not published yet.
        full: bool,
    },
    /// S10
    NoPublication {
        publication: String,
        tables: Vec<TableName>,
        harmed: Box<HarmedTables>,
        slot: String,
    },
    /// S11
    PublishOps {
        publication: String,
        missing: Vec<&'static str>,
    },
    /// S12
    NotPublished {
        publication: String,
        table: TableName,
        first: Box<BeforePublishing>,
    },
    /// S13
    Filtered {
        publication: String,
        table: TableName,
        what: &'static str,
        /// What the publication must send before it has the table without `what`.
        first: Option<UnsentIdentity>,
    },
    /// S14
    NoSlot { slot: String },
    /// S15
    WrongSlot {
        slot: String,
        database: String,
        problem: String,
    },
    /// S16
    SlotInUse { slot: String, pid: i32 },
    /// S17
    SlotInvalidated { slot: String },
    /// S18: `usage` and `select` say which privilege is missing.
    CannotRead {
        table: TableName,
        user: String,
        usage: bool,
        select: bool,
    },
    /// S19
    RowSecurity { table: TableName, user: String },
    /// S26: the role lacks `USAGE` on the schema of the operators that compare
    /// a key column.
    OperatorsHidden {
        table: TableName,
        user: String,
        /// Boxed, as `column` is, to keep the enum small.
        schema: Box<str>,
        column: Box<str>,
    },
    /// S23: `children` are named as SQL names them.
    Inherited {
        table: TableName,
        children: Vec<String>,
    },
    /// S24: the table's key is its primary key, which is deferrable.
    DeferrableKey {
        table: TableName,
        constraint: String,
        columns: Vec<String>,
    },
    /// S25: a model's table stayed locked while the server was asked what the
    /// model means.
    TableLocked {
        model: String,
        table: TableName,
        /// slip-stream's `application_name`, which can make it a synchronous
        /// standby.
        application_name: String,
        /// How long the lock was waited for.
        limit: Duration,
    },
    /// Everything wrong with the models and with the tables they read, each
    /// table's problems together.
    Problems {
        models: Vec<ModelProblem>,
        tables: Vec<CheckError>,
    },
    /// A check's query failed.
    Query {
        purpose: &'static str,
        reason: String,
    },
}

/// Messages name tables, roles, and publications as configured; the SQL
/// fixes in them quote identifiers that need it.
impl fmt::Display for CheckError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            CheckError::CannotConnect { at, reason } => {
                write!(f, "cannot connect to {at}: {reason}")
            }
            CheckError::LoginRejected { at, reason } => {
                write!(f, "{at} rejected the login: {reason}")
            }
            CheckError::NoReplicationRole { at, user } => write!(
                f,
                "role {user} cannot open a replication connection to {at}\n  ALTER ROLE {} WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
                quote_ident(user)
            ),
            CheckError::ServerTooOld { at, version } => write!(
                f,
                "{at} runs Postgres {version}; slip-stream needs Postgres 14 or later"
            ),
            CheckError::WalLevel { at, value } => write!(
                f,
                "{at} has wal_level = {value}; slip-stream needs wal_level = logical, which takes a server restart"
            ),
            CheckError::NotATable { table, kind } => write!(
                f,
                "{table} is a {kind}; slip-stream follows ordinary tables only"
            ),
            CheckError::NoKey { table } => {
                let sql = table.sql();
                write!(
                    f,
                    "{table} has no key: it needs a primary key, or a replica identity that names a unique index\n  ALTER TABLE {sql} ADD PRIMARY KEY (<columns>);\n  or: ALTER TABLE {sql} REPLICA IDENTITY USING INDEX <unique index>;"
                )
            }
            CheckError::IdentityNothing { table } => write!(
                f,
                "{table} has REPLICA IDENTITY NOTHING, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE {} REPLICA IDENTITY DEFAULT;",
                table.sql()
            ),
            CheckError::IdentityIndexGone { table, primary } => {
                let sql = table.sql();
                write!(
                    f,
                    "{table} has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE {sql} REPLICA IDENTITY DEFAULT;"
                )?;
                if !primary {
                    write!(f, "\n  ALTER TABLE {sql} ADD PRIMARY KEY (<columns>);")?;
                }
                Ok(())
            }
            CheckError::LargeValues {
                table,
                columns,
                first,
                slot,
            } => {
                let sql = table.sql();
                let BeforeFull {
                    generated,
                    whole,
                    key,
                } = &**first;
                f.write_str(&needs_full(table, columns))?;
                if let Some(unsent) = generated {
                    for publication in unsent.publication.iter().chain(&unsent.others) {
                        f.write_str(&send_generated(publication))?;
                    }
                }
                if let Some(publication) = whole {
                    f.write_str(&publish_whole(publication, table))?;
                }
                match key {
                    None => {}
                    Some(NewPrimaryKey::Index(index)) => write!(
                        f,
                        "\n  ALTER TABLE {sql} ADD PRIMARY KEY USING INDEX {};",
                        quote_ident(index)
                    )?,
                    Some(NewPrimaryKey::Columns(columns)) => {
                        let columns: Vec<String> =
                            columns.iter().map(|name| quote_ident(name)).collect();
                        write!(
                            f,
                            "\n  ALTER TABLE {sql} ADD PRIMARY KEY ({});",
                            columns.join(", ")
                        )?;
                    }
                }
                write!(f, "\n  ALTER TABLE {sql} REPLICA IDENTITY FULL;")?;
                let mut harms = Vec::new();
                if whole.is_some() {
                    harms.push("gives it a column list".to_string());
                }
                if let Some(Unsent { columns, .. }) = generated {
                    let columns = columns.join(", ");
                    harms.push(format!("leaves out a generated column ({columns})"));
                }
                if !harms.is_empty() {
                    write!(
                        f,
                        "\n  Keep this order: once the table is FULL, Postgres refuses every UPDATE and DELETE on it while a publication that has it {}.",
                        harms.join(" or ")
                    )?;
                }
                if whole.is_some() {
                    f.write_str(ONE_TRANSACTION)?;
                }
                if let Some(unsent) = generated {
                    let publications = unsent.publication.iter().chain(&unsent.others);
                    f.write_str(&others_get_them(publications))?;
                }
                if let Some(NewPrimaryKey::Columns(_)) = key {
                    f.write_str(BUILDS_INDEX)?;
                }
                write!(
                    f,
                    "\n  If slot {slot} already exists, drop and recreate it after this change."
                )
            }
            CheckError::NeverFull {
                table,
                columns,
                key,
                why,
                full,
            } => {
                f.write_str(&needs_full(table, columns))?;
                let (reason, or, others) = match &**why {
                    Unfit::Virtual(column) => (
                        format!("no publication can publish its virtual generated column {column}"),
                        None,
                        String::new(),
                    ),
                    Unfit::ColumnList {
                        publication,
                        unsent,
                    } => {
                        let (or, others) = match unsent {
                            false => (
                                format!(
                                    "have publication {publication} publish it without a column list"
                                ),
                                String::new(),
                            ),
                            true => (
                                format!(
                                    "set {PUBLISH_GENERATED} on publication {publication}, then have it publish the table without a column list"
                                ),
                                others_get_them([publication]),
                            ),
                        };
                        let reason = format!("publication {publication} has a column list for it");
                        (reason, Some(or), others)
                    }
                };
                let has_it = match full {
                    true => "It has that now, and must not be published with it",
                    false => "This one cannot have that",
                };
                write!(
                    f,
                    ". {has_it}: {reason}, so Postgres would then refuse every UPDATE and DELETE on it.\n  "
                )?;
                match (key.is_empty(), or) {
                    (true, None) => write!(
                        f,
                        "Leave {} out of the models that read this table.",
                        columns.join(", ")
                    ),
                    (true, Some(or)) => write!(
                        f,
                        "Leave {} out of the models that read this table, or {or}.",
                        columns.join(", ")
                    ),
                    (false, None) => write!(
                        f,
                        "slip-stream cannot follow this table yet, because its key has {}.",
                        key.join(", ")
                    ),
                    (false, Some(or)) => write!(
                        f,
                        "Its key has {}, which a model cannot leave out. To follow this table, {or}.",
                        key.join(", ")
                    ),
                }?;
                f.write_str(&others)
            }
            CheckError::NoPublication {
                publication,
                tables,
                harmed,
                slot,
            } => {
                let HarmedTables {
                    full,
                    keys,
                    with_virtual,
                } = &**harmed;
                let tables: Vec<String> = tables.iter().map(TableName::sql).collect();
                write!(f, "publication {publication} does not exist")?;
                for table in with_virtual {
                    write!(f, "{}", default_identity(table))?;
                }
                write!(
                    f,
                    "\n  CREATE PUBLICATION {} FOR TABLE {}",
                    quote_ident(publication),
                    tables.join(", ")
                )?;
                if full.is_empty() && keys.is_empty() {
                    f.write_str(";")?;
                } else {
                    write!(f, " WITH ({PUBLISH_GENERATED});")?;
                }
                let of_full = "which are REPLICA IDENTITY FULL and have generated columns";
                let of_keys = "whose keys have generated columns";
                for (harmed, why) in [(full, of_full), (keys, of_keys)] {
                    if !harmed.is_empty() {
                        write!(
                            f,
                            "\n  Without that setting, Postgres would refuse every UPDATE and DELETE on these tables, {why}: {}.",
                            listed(harmed)
                        )?;
                    }
                }
                if !with_virtual.is_empty() {
                    write!(
                        f,
                        "\n  Keep this order: Postgres would refuse every UPDATE and DELETE on these tables, which are REPLICA IDENTITY FULL and have virtual generated columns, once they are published: {}.{LOSES_OLD_ROWS}",
                        listed(with_virtual)
                    )?;
                }
                write!(
                    f,
                    "\n  If slot {slot} already exists, drop and recreate it after creating the publication."
                )
            }
            CheckError::PublishOps {
                publication,
                missing,
            } => {
                write!(
                    f,
                    "publication {publication} does not publish {}",
                    missing.join(", ")
                )?;
                // Only for these two does Postgres look at a table's identity.
                if missing.iter().any(|op| matches!(*op, "update" | "delete")) {
                    f.write_str("\n  First check every table in it. Once it publishes updates and deletes, Postgres refuses them on a table that has no replica identity, whose row filter or column list does not fit that identity, or, from Postgres 18, whose identity has a generated column that the publication leaves out. With REPLICA IDENTITY FULL the identity is every column, and no column list fits.")?;
                }
                write!(
                    f,
                    "\n  Other programs that read this publication will then get {} too: check first that they can take it.\n  ALTER PUBLICATION {} SET (publish = 'insert, update, delete, truncate');\n  Or give slip-stream a publication of its own: name a new one in `publication`, and the next start prints the SQL for it.",
                    missing.join(", "),
                    quote_ident(publication)
                )
            }
            CheckError::NotPublished {
                publication,
                table,
                first,
            } => {
                write!(f, "publication {publication} does not include {table}")?;
                let BeforePublishing {
                    default_identity: hidden,
                    generated,
                } = &**first;
                if hidden.is_some() {
                    f.write_str(&default_identity(table))?;
                }
                if generated.is_some() {
                    f.write_str(&send_generated(publication))?;
                }
                write!(
                    f,
                    "\n  ALTER PUBLICATION {} ADD TABLE {};",
                    quote_ident(publication),
                    table.sql()
                )?;
                if let Some(column) = hidden {
                    write!(
                        f,
                        "\n  Keep this order: the table is REPLICA IDENTITY FULL, and no publication can publish its virtual generated column {column}, so Postgres would refuse every UPDATE and DELETE on it.{LOSES_OLD_ROWS}"
                    )?;
                }
                if let Some(unsent) = generated {
                    f.write_str(&sent_first(unsent))?;
                    f.write_str(&others_get_them([publication]))?;
                }
                Ok(())
            }
            CheckError::Filtered {
                publication,
                table,
                what,
                first,
            } => {
                write!(
                    f,
                    "publication {publication} has {what} for {table}; slip-stream needs the whole table, without a row filter or a column list"
                )?;
                if first.is_some() {
                    f.write_str(&send_generated(publication))?;
                }
                f.write_str(&publish_whole(publication, table))?;
                if let Some(unsent) = first {
                    f.write_str(&sent_first(unsent))?;
                }
                f.write_str(ONE_TRANSACTION)?;
                if first.is_some() {
                    f.write_str(&others_get_them([publication]))?;
                }
                write!(
                    f,
                    "\n  If slip-stream has copied the table already, start over after these steps (docs/postgres-destination-setup.md, \"Starting over\"): changes made while the publication had {what} may be missing from the copy."
                )
            }
            CheckError::NoSlot { slot } => write!(
                f,
                "replication slot {slot} does not exist\n  SELECT pg_create_logical_replication_slot({}, 'pgoutput');",
                sql_literal(slot)
            ),
            CheckError::WrongSlot {
                slot,
                database,
                problem,
            } => write!(
                f,
                "replication slot {slot} {problem}; slip-stream needs a logical slot using pgoutput in database {database}"
            ),
            CheckError::SlotInUse { slot, pid } => {
                write!(f, "replication slot {slot} is in use by process {pid}")
            }
            CheckError::SlotInvalidated { slot } => write!(
                f,
                "replication slot {slot} has been invalidated, so the changes it held are lost. The usual cause is max_slot_wal_keep_size. Start over with a new slot."
            ),
            CheckError::CannotRead {
                table,
                user,
                usage,
                select,
            } => {
                let schema = &table.schema;
                let what = match (usage, select) {
                    (true, true) => format!("USAGE on schema {schema} and SELECT on the table"),
                    (true, false) => format!("USAGE on schema {schema}"),
                    _ => "SELECT on the table".to_string(),
                };
                let u = quote_ident(user);
                write!(
                    f,
                    "role {user} cannot read {table}, and slip-stream copies the table's rows before it streams changes: it lacks {what}"
                )?;
                if *usage {
                    write!(
                        f,
                        "\n  GRANT USAGE ON SCHEMA {} TO {u};",
                        quote_ident(schema)
                    )?;
                }
                if *select {
                    write!(f, "\n  GRANT SELECT ON TABLE {} TO {u};", table.sql())?;
                }
                Ok(())
            }
            CheckError::RowSecurity { table, user } => write!(
                f,
                "{table} has row-level security that applies to role {user}, so copying its rows would miss the rows its policies hide. A superuser can let the role bypass it:\n  ALTER ROLE {} BYPASSRLS;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
                quote_ident(user)
            ),
            CheckError::OperatorsHidden {
                table,
                user,
                schema,
                column,
            } => write!(
                f,
                "{user} may not use schema {schema}, which holds the operators that compare key column {column} of {table}\n  GRANT USAGE ON SCHEMA {} TO {};",
                quote_ident(schema),
                quote_ident(user)
            ),
            CheckError::Inherited { table, children } => {
                write!(
                    f,
                    "{table} has tables that inherit from it ({}). In Postgres a model over it includes their rows, and slip-stream follows only the table itself",
                    children.join(", ")
                )?;
                for child in children {
                    write!(f, "\n  ALTER TABLE {child} NO INHERIT {};", table.sql())?;
                }
                Ok(())
            }
            CheckError::DeferrableKey {
                table,
                constraint,
                columns,
            } => {
                let columns: Vec<String> = columns.iter().map(|c| quote_ident(c)).collect();
                write!(
                    f,
                    "{table} has a deferrable primary key, which slip-stream cannot follow: within one statement two rows can have the same key, and the changes no longer say which one is left\n  ALTER TABLE {} DROP CONSTRAINT {}, ADD PRIMARY KEY ({});{BUILDS_INDEX}",
                    table.sql(),
                    quote_ident(constraint),
                    columns.join(", ")
                )
            }
            CheckError::Problems { models, tables } => {
                if let ([], [only]) = (&models[..], &tables[..]) {
                    return only.fmt(f);
                }
                let mut heading = "";
                if !models.is_empty() {
                    let paths: BTreeSet<&PathBuf> = models.iter().map(|m| &m.path).collect();
                    write!(f, "{} problems", have(paths.len(), "model"))?;
                    for problem in models {
                        write!(f, "\n  {problem}")?;
                    }
                    heading = "\n";
                }
                if !tables.is_empty() {
                    let names: BTreeSet<_> = tables.iter().map(CheckError::table_order).collect();
                    write!(f, "{heading}{} problems", have(names.len(), "table"))?;
                    for error in tables {
                        write!(f, "\n  {}", error.to_string().replace('\n', "\n  "))?;
                    }
                }
                Ok(())
            }
            CheckError::TableLocked {
                model,
                table,
                application_name,
                limit,
            } => write!(
                f,
                "model {model}: another session holds a lock on {table}, as ALTER TABLE and TRUNCATE do, so Postgres could not say what the model means within {} s. Wait until that session is done. To see which session it is and what it runs, on the source:\n  SELECT a.pid, a.application_name, a.state, a.wait_event, l.mode, l.granted, a.query FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a USING (pid) WHERE l.relation = {}::regclass;\nA commit waits for a synchronous standby while it holds its locks. If synchronous_standby_names covers slip-stream's own connection (application_name {application_name}), as '*' does, that session may be waiting for slip-stream itself. Then leave slip-stream out of that setting on the source:\n  SHOW synchronous_standby_names;\n  ALTER SYSTEM SET synchronous_standby_names = '<the standbys, without slip-stream>';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.",
                limit.as_secs(),
                sql_literal(&table.sql())
            ),
            CheckError::Query { purpose, reason } => {
                write!(f, "cannot check {purpose}: {reason}")
            }
        }
    }
}

/// `1 model has`, `2 models have`.
fn have(count: usize, what: &str) -> String {
    match count {
        1 => format!("1 {what} has"),
        _ => format!("{count} {what}s have"),
    }
}

impl std::error::Error for CheckError {}

/// S13 also speaks of starting over, and has no steps: it meets people who are
/// setting up for the first time too.
impl StartsOver for CheckError {
    fn starts_over(&self) -> bool {
        matches!(self, CheckError::SlotInvalidated { .. })
    }
}

impl CheckError {
    /// What the checks found wrong with the models and their tables, or `Ok`
    /// when that is nothing. The tables come in name order.
    pub fn from_problems(
        models: Vec<ModelProblem>,
        mut tables: Vec<CheckError>,
    ) -> Result<(), CheckError> {
        if models.is_empty() && tables.is_empty() {
            return Ok(());
        }
        // stable, so that each table keeps the order of the checks
        tables.sort_by(|a, b| a.table_order().cmp(&b.table_order()));
        Err(CheckError::Problems { models, tables })
    }

    /// Its table's schema and name, to order a list by and to count tables; none
    /// when it is not about one table.
    fn table_order(&self) -> Option<(&str, &str)> {
        match self {
            CheckError::NotATable { table, .. }
            | CheckError::NoKey { table }
            | CheckError::IdentityNothing { table }
            | CheckError::IdentityIndexGone { table, .. }
            | CheckError::LargeValues { table, .. }
            | CheckError::NeverFull { table, .. }
            | CheckError::NotPublished { table, .. }
            | CheckError::Filtered { table, .. }
            | CheckError::CannotRead { table, .. }
            | CheckError::RowSecurity { table, .. }
            | CheckError::OperatorsHidden { table, .. }
            | CheckError::Inherited { table, .. }
            | CheckError::DeferrableKey { table, .. } => Some((&table.schema, &table.name)),
            _ => None,
        }
    }
}

/// The step that ends `REPLICA IDENTITY FULL`. The table has a primary key: with
/// `FULL`, its key comes from there.
fn default_identity(table: &TableName) -> String {
    format!("\n  ALTER TABLE {} REPLICA IDENTITY DEFAULT;", table.sql())
}

/// The step that makes a publication send stored generated columns.
fn send_generated(publication: &str) -> String {
    let name = quote_ident(publication);
    format!("\n  ALTER PUBLICATION {name} SET ({PUBLISH_GENERATED});")
}

/// Why that step comes before the one that publishes the table.
fn sent_first(unsent: &UnsentIdentity) -> String {
    let columns = unsent.columns.join(", ");
    let refuses = "Postgres refuses every UPDATE and DELETE on";
    let left_out = "while a publication that has it leaves out a generated column";
    match unsent.full {
        true => format!(
            "\n  Keep this order: the table is REPLICA IDENTITY FULL, and {refuses} it {left_out} ({columns})."
        ),
        false => {
            format!("\n  Keep this order: {refuses} the table {left_out} of its key ({columns}).")
        }
    }
}

/// What that step means for whoever else reads the publications. A Postgres
/// subscription, for one, stops when its own table generates the column too.
fn others_get_them<'p>(publications: impl IntoIterator<Item = &'p String>) -> String {
    let publications: Vec<&str> = publications.into_iter().map(String::as_str).collect();
    format!(
        "\n  Other programs may read {}: check first that they can take the generated columns.",
        publications.join(", ")
    )
}

/// S13's steps: a table that is added without a column list or a row filter is
/// published whole. `ONE_TRANSACTION` says why they are one.
fn publish_whole(publication: &str, table: &TableName) -> String {
    let (name, sql) = (quote_ident(publication), table.sql());
    format!(
        "\n  BEGIN;\n  ALTER PUBLICATION {name} DROP TABLE {sql};\n  ALTER PUBLICATION {name} ADD TABLE {sql};\n  COMMIT;"
    )
}

fn listed(tables: &[TableName]) -> String {
    let tables: Vec<String> = tables.iter().map(TableName::to_string).collect();
    tables.join(", ")
}

/// How S9 starts, whether or not the table can have what it needs.
fn needs_full(table: &TableName, columns: &[String]) -> String {
    format!(
        "{table} has columns that can hold large values ({}); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL",
        columns.join(", ")
    )
}

/// S4: the server must be Postgres 14 or later.
pub fn check_version(version_num: u32, at: &Endpoint, version: &str) -> Result<(), CheckError> {
    if version_num < MIN_VERSION_NUM {
        return Err(CheckError::ServerTooOld {
            at: at.clone(),
            version: version.to_string(),
        });
    }
    Ok(())
}

/// The tables the models name, as the catalog has them.
pub struct Tables {
    /// The ordinary ones, in name order.
    pub found: Vec<TableInfo>,
    /// S6, which is a problem of the models that name them.
    pub missing: Vec<MissingTable>,
    /// S7, S8, S23, and S24.
    pub problems: Vec<CheckError>,
}

/// Looks up `names`, which are in order and each there once: S6 to S8, S23, and
/// S24. One query asks about all of them, so that many tables on a far server
/// take no longer than one.
pub async fn read_tables(
    client: &mut ReplicationClient,
    names: &[TableName],
) -> Result<Tables, CheckError> {
    let mut tables = Tables {
        found: Vec::new(),
        missing: Vec::new(),
        problems: Vec::new(),
    };
    if names.is_empty() {
        return Ok(tables);
    }
    let rows = select(
        client,
        TABLES,
        &format!(
            "select n.nspname, c.relname, c.oid, c.relkind, c.relispartition, c.relreplident, \
             c.reltuples \
             from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where (n.nspname, c.relname) in ({})",
            name_pairs(names)
        ),
    )
    .await?;
    // each table's replica identity, in the order of `found`
    let mut identities = Vec::new();
    for table in names {
        let table = table.clone();
        let mut rows = rows.iter().map(|row| Row::new(row, TABLES));
        let row = rows.find(|row| {
            matches!((row.text(0), row.text(1)), (Ok(schema), Ok(name))
                if schema == table.schema && name == table.name)
        });
        let Some(row) = row else {
            let near = near_table(client, &table).await?;
            tables.missing.push(MissingTable { name: table, near });
            continue;
        };
        let kind = match (row.text(3)?, row.flag(4)?) {
            ("r", false) => None,
            ("r", true) => Some("partition"),
            ("p", _) => Some("partitioned table"),
            ("v", _) => Some("view"),
            ("m", _) => Some("materialized view"),
            ("f", _) => Some("foreign table"),
            _ => Some("relation of another kind"),
        };
        if let Some(kind) = kind {
            tables.problems.push(CheckError::NotATable { table, kind });
            continue;
        }
        let identity = row.text(5)?.to_string();
        // -1 means never vacuumed or analyzed
        let reltuples: f64 = row.parse(6)?;
        tables.found.push(TableInfo {
            table,
            oid: row.parse(2)?,
            columns: Vec::new(),
            key: Vec::new(),
            identity_index: None,
            full: identity == "f",
            children: Vec::new(),
            estimated_rows: (reltuples >= 0.0).then(|| reltuples.round() as u64),
        });
        identities.push(identity);
    }
    if tables.found.is_empty() {
        return Ok(tables);
    }

    let oids = oids(&tables.found);
    read_columns(client, &oids, &mut tables.found).await?;
    let indexes = select(client, TABLES, &indexes_sql(&oids)).await?;
    let indexes = key_indexes(&indexes, 0)?;
    read_children(client, &oids, &mut tables.found).await?;
    for (info, identity) in tables.found.iter_mut().zip(identities) {
        let mut own = indexes.iter().filter(|index| index.table == info.oid);
        let primary = own.clone().any(|index| index.primary);
        let table = info.table.clone();
        match key_index(&identity, info.oid, &indexes) {
            Ok(index) => {
                let known = info.columns.iter().map(|c| (c.number, &c.name));
                info.key = index.column_names(&info.table, known)?;
                if !index.immediate {
                    // Postgres names a constraint and its index alike
                    tables.problems.push(CheckError::DeferrableKey {
                        table,
                        constraint: index.name.clone(),
                        columns: info.key.clone(),
                    });
                }
            }
            Err(Keyless::Nothing) => tables.problems.push(CheckError::IdentityNothing { table }),
            Err(Keyless::IndexGone) => tables
                .problems
                .push(CheckError::IdentityIndexGone { table, primary }),
            Err(Keyless::NoPrimaryKey) => tables.problems.push(CheckError::NoKey { table }),
        }
        if !primary {
            let replident = own.find(|index| index.identity);
            info.identity_index = replident.map(|index| index.name.clone());
        }
        if !info.children.is_empty() {
            tables.problems.push(CheckError::Inherited {
                table: info.table.clone(),
                children: info.children.clone(),
            });
        }
    }
    Ok(tables)
}

/// What a table's copies depend on, as the catalog has it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableNow {
    /// Its columns by name; none when the table was dropped.
    pub columns: Vec<(String, ColumnId)>,
    /// The collations of `columns`, by oid. The stream does not depend on them,
    /// but the fill does: it reads in the key's order.
    pub collations: Vec<u32>,
    /// `None` when its replica identity is `NOTHING`, or the index that gave the
    /// key is gone.
    pub key: Option<KeyNow>,
}

/// A table's key, as the catalog has it now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KeyNow {
    /// Its columns' numbers, in key order.
    pub numbers: Vec<i16>,
    /// Their names.
    pub names: Vec<String>,
    /// Whether it is a deferrable primary key, which the startup checks refuse.
    pub deferrable: bool,
}

/// The query `tables_now` reads the answer to. There is at least one table.
///
/// It is one statement, and so sees one moment. The replica identity and the
/// index that it names are in two catalogs: read one after the other, they could
/// be from before and after a change, and the key would seem to be gone.
pub fn tables_now_sql(tables: &[TableInfo]) -> String {
    let oids = oids(tables);
    let names: Vec<String> = tables
        .iter()
        .map(|info| sql_literal(&info.table.name))
        .collect();
    // The indexes come as rows of their own, after `INDEXES_AT` columns that are
    // NULL. The tables are found by the name alone, which an index finds;
    // `tables_now` looks at the schema.
    format!(
        "select c.oid, n.nspname, c.relname, c.relreplident, \
         a.attname, a.attnum, a.atttypid, a.atttypmod, a.attcollation, \
         null, null, null, null, null, null, null \
         from pg_catalog.pg_class c \
         join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
         left join pg_catalog.pg_attribute a \
           on a.attrelid = c.oid and a.attnum > 0 and not a.attisdropped \
         where c.oid in ({oids}) or c.relname in ({}) \
         union all \
         select null, null, null, null, null, null, null, null, null, i.* from ({}) i",
        names.join(", "),
        indexes_sql(&oids)
    )
}

/// How many columns `tables_now_sql` gives before an index's.
const INDEXES_AT: usize = 9;

/// What became of `tables` since `read_tables` read them, in their order, from
/// the answer to `tables_now_sql`. `None` is for a table that no longer has its
/// name, or whose name another one has.
pub fn tables_now(
    tables: &[TableInfo],
    rows: &[QueryRow],
) -> Result<Vec<Option<TableNow>>, CheckError> {
    let (indexes, columns): (Vec<&QueryRow>, Vec<_>) = rows
        .iter()
        .partition(|row| matches!(row.first(), Some(None)));
    let indexes = key_indexes(indexes, INDEXES_AT)?;
    let now = |info: &TableInfo| {
        let mut own_columns = Vec::new();
        let mut collations = Vec::new();
        // a dropped table has no key either
        let mut identity = "n";
        for row in &columns {
            let row = Row::new(row, TABLES);
            let own = row.parse::<u32>(0)? == info.oid;
            let named = row.text(1)? == info.table.schema && row.text(2)? == info.table.name;
            if named != own {
                return Ok(None);
            }
            if !own {
                continue;
            }
            identity = row.text(3)?;
            // a table without columns has a row too
            if let Some(name) = row.get(4)? {
                let id = ColumnId {
                    number: row.parse(5)?,
                    type_oid: row.parse(6)?,
                    type_mod: row.parse(7)?,
                };
                own_columns.push((name.to_string(), id));
                collations.push(row.parse(8)?);
            }
        }
        let key = match key_index(identity, info.oid, &indexes) {
            Ok(index) => {
                let known = own_columns.iter().map(|(name, id)| (id.number, name));
                Some(KeyNow {
                    numbers: index.columns.clone(),
                    names: index.column_names(&info.table, known)?,
                    deferrable: !index.immediate,
                })
            }
            Err(_) => None,
        };
        Ok(Some(TableNow {
            columns: own_columns,
            collations,
            key,
        }))
    };
    tables.iter().map(now).collect()
}

/// Asks what became of `tables` on the replication session, long after
/// `read_tables` read them.
pub async fn read_tables_again(
    client: &mut ReplicationClient,
    tables: &[TableInfo],
) -> Result<Vec<Option<TableNow>>, CheckError> {
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    let rows = select(client, TABLES, &tables_now_sql(tables)).await?;
    tables_now(tables, &rows)
}

/// The first column of a table's key whose collation is not the one it had.
pub fn recollated<'t>(info: &'t TableInfo, now: &TableNow) -> Option<&'t String> {
    let changed = |name: &&String| {
        let mut columns = info.columns.iter();
        let before = columns.find(|column| column.name == **name);
        let before = before.map(|column| column.collation.map_or(0, |c| c.id));
        let mut columns = now.columns.iter().zip(&now.collations);
        let now = columns.find(|((column, _), _)| column == *name);
        before != now.map(|(_, collation)| *collation)
    };
    info.key.iter().find(changed)
}

/// Tables' schemas and names as an SQL list of pairs. There is at least one.
fn name_pairs(tables: &[TableName]) -> String {
    let pairs = tables.iter().map(|table| {
        let (schema, name) = (sql_literal(&table.schema), sql_literal(&table.name));
        format!("({schema}, {name})")
    });
    pairs.collect::<Vec<_>>().join(", ")
}

/// The tables' oids as an SQL list. There is at least one.
fn oids(tables: &[TableInfo]) -> String {
    let oids: Vec<String> = tables.iter().map(|table| table.oid.to_string()).collect();
    oids.join(", ")
}

/// The one of `tables` a row is about, whose column 0 is the table's oid.
fn of_table<'t>(
    tables: &'t mut [TableInfo],
    row: &Row<'_>,
) -> Result<Option<&'t mut TableInfo>, CheckError> {
    let oid: u32 = row.parse(0)?;
    Ok(tables.iter_mut().find(|table| table.oid == oid))
}

/// Fills in the columns of `tables`, whose oids are `oids`.
async fn read_columns(
    client: &mut ReplicationClient,
    oids: &str,
    tables: &mut [TableInfo],
) -> Result<(), CheckError> {
    let rows = select(
        client,
        TABLES,
        &format!(
            "select a.attrelid, a.attnum, a.attname, a.atttypid, a.atttypmod, \
                    pg_catalog.format_type(a.atttypid, a.atttypmod), a.attgenerated, \
                    t.typnamespace = 'pg_catalog'::pg_catalog.regnamespace \
                      and coalesce(e.typtype, t.typtype) in ('b', 'r', 'm'), \
                    a.attlen = -1 and a.attstorage <> 'p', \
                    base.oid, base.typtype = 'c', a.attcollation, l.collisdeterministic, \
                    ordered.greater_schema, ordered.greater, \
                    ordered.equal_schema, ordered.equal, \
                    base.typtype = 'e', \
                    x.typtype = 'e' or x.oid in ({TEXT_FORMS}) or (x.oid >= 16384 and x.typtype = 'b' \
                      and not exists (select 1 from pg_catalog.pg_cast k where k.castsource = x.oid \
                        and k.casttarget = 25 and k.castmethod <> 'i' and x.typname <> 'citext')), \
                    base.typmod \
             from pg_catalog.pg_attribute a \
             join pg_catalog.pg_type t on t.oid = a.atttypid \
             left join pg_catalog.pg_type e on e.oid = t.typelem and t.typcategory = 'A' \
             left join pg_catalog.pg_collation l on l.oid = a.attcollation \
             cross join lateral ( \
               with recursive under (oid, typtype, typbasetype, typmod, typtypmod) as ( \
                 select t.oid, t.typtype, t.typbasetype, a.atttypmod, t.typtypmod \
                 union all \
                 select b.oid, b.typtype, b.typbasetype, under.typtypmod, b.typtypmod \
                 from under join pg_catalog.pg_type b on b.oid = under.typbasetype \
                 where under.typtype = 'd') \
               select under.oid, under.typtype, under.typmod from under where under.typtype <> 'd') base \
             join pg_catalog.pg_type b on b.oid = base.oid \
             join pg_catalog.pg_type x \
               on x.oid = case when b.typcategory = 'A' and b.typelem <> 0 then b.typelem else b.oid end \
             left join lateral ( \
               select gn.nspname as greater_schema, g.oprname as greater, \
                      en.nspname as equal_schema, e.oprname as equal \
               from pg_catalog.pg_type u \
               join pg_catalog.pg_opclass c on c.opcdefault \
               join pg_catalog.pg_am m on m.oid = c.opcmethod and m.amname = 'btree' \
               join pg_catalog.pg_type i on i.oid = c.opcintype \
               join pg_catalog.pg_amop ga on ga.amopfamily = c.opcfamily and ga.amopstrategy = 5 \
                 and ga.amoplefttype = c.opcintype and ga.amoprighttype = c.opcintype \
               join pg_catalog.pg_operator g on g.oid = ga.amopopr \
               join pg_catalog.pg_namespace gn on gn.oid = g.oprnamespace \
               join pg_catalog.pg_amop ea on ea.amopfamily = c.opcfamily and ea.amopstrategy = 3 \
                 and ea.amoplefttype = c.opcintype and ea.amoprighttype = c.opcintype \
               join pg_catalog.pg_operator e on e.oid = ea.amopopr \
               join pg_catalog.pg_namespace en on en.oid = e.oprnamespace \
               where u.oid = base.oid and (c.opcintype = u.oid \
                 or exists (select 1 from pg_catalog.pg_cast k where k.castsource = u.oid \
                   and k.casttarget = c.opcintype and k.castmethod = 'b' and k.castcontext = 'i') \
                 or c.opcintype = case when u.typcategory = 'A' then 2277 \
                   when u.typtype = 'e' then 3500 when u.typtype = 'r' then 3831 \
                   when u.typtype = 'm' then 4537 when u.typtype = 'c' then 2249 end) \
               order by c.opcintype = u.oid desc, \
                 i.typispreferred and i.typcategory = u.typcategory desc \
               limit 1) ordered on true \
             where a.attrelid in ({oids}) and a.attnum > 0 and not a.attisdropped \
             order by a.attrelid, a.attnum"
        ),
    )
    .await?;
    for row in &rows {
        let row = Row::new(row, TABLES);
        let collation: u32 = row.parse(11)?;
        let operator = |schema: usize, name: usize| -> Result<Option<String>, CheckError> {
            match (row.get(schema)?, row.get(name)?) {
                (Some(schema), Some(name)) => {
                    Ok(Some(format!("OPERATOR({}.{name})", quote_ident(schema))))
                }
                _ => Ok(None),
            }
        };
        let operators = match (operator(13, 14)?, operator(15, 16)?) {
            (Some(greater), Some(equal)) => KeyOperators { equal, greater },
            _ => KeyOperators::default(),
        };
        let mut operator_schemas = Vec::new();
        for schema in [row.get(13)?, row.get(15)?].into_iter().flatten() {
            if !operator_schemas.iter().any(|known| known == schema) {
                operator_schemas.push(schema.to_string());
            }
        }
        let column = CatalogColumn {
            operators,
            operator_schemas,
            number: row.parse(1)?,
            name: row.text(2)?.to_string(),
            type_oid: row.parse(3)?,
            type_mod: row.parse(4)?,
            declared: row.text(5)?.to_string(),
            generated: match row.text(6)? {
                "" => Generated::No,
                "s" => Generated::Stored,
                "v" => Generated::Virtual,
                other => {
                    return Err(CheckError::Query {
                        purpose: TABLES,
                        reason: format!("attgenerated is {other:?}, not '', 's', or 'v'"),
                    });
                }
            },
            builtin: row.flag(7)?,
            large: row.flag(8)?,
            base_type_oid: row.parse(9)?,
            base_type_mod: row.parse(19)?,
            composite: row.flag(10)?,
            is_enum: row.flag(17)?,
            casts_to_text: row.flag(18)?,
            own_type: None,
            // 0, for a type without one, is no collation's oid
            collation: match row.get(12)? {
                None => None,
                Some(_) => Some(Collation {
                    id: collation,
                    is_default: collation == DEFAULT_COLLATION,
                    deterministic: row.flag(12)?,
                }),
            },
        };
        if let Some(table) = of_table(tables, &row)? {
            table.columns.push(column);
        }
    }
    Ok(())
}

/// A table's primary key, or the index its replica identity names.
struct KeyIndex {
    /// The table's oid.
    table: u32,
    name: String,
    /// Its key columns' numbers, in order.
    columns: Vec<i16>,
    primary: bool,
    identity: bool,
    /// Whether it holds at every moment, as the index of a deferrable
    /// constraint does not.
    immediate: bool,
}

impl KeyIndex {
    /// Its columns' names, from `known`, the numbers and names of `table`'s.
    fn column_names<'c>(
        &self,
        table: &TableName,
        known: impl Iterator<Item = (i16, &'c String)> + Clone,
    ) -> Result<Vec<String>, CheckError> {
        let name = |number: &i16| {
            let column = known.clone().find(|(known, _)| known == number);
            let (_, name) = column.ok_or_else(|| CheckError::Query {
                purpose: TABLES,
                reason: format!(
                    "index {} names column number {number}, which {table} does not have",
                    self.name
                ),
            })?;
            Ok(name.clone())
        };
        self.columns.iter().map(name).collect()
    }
}

/// Why a table has no key.
#[derive(Debug, PartialEq, Eq)]
enum Keyless {
    /// Its replica identity is `NOTHING`.
    Nothing,
    /// The index its replica identity named was dropped.
    IndexGone,
    NoPrimaryKey,
}

/// The one of `indexes` that the table with this oid takes its key from: the
/// index its replica identity names, or else its primary key's. `identity` is
/// its `relreplident`. The startup checks and the ones made later both ask here,
/// so that they mean the same key.
fn key_index<'i>(
    identity: &str,
    table: u32,
    indexes: &'i [KeyIndex],
) -> Result<&'i KeyIndex, Keyless> {
    let mut own = indexes.iter().filter(|index| index.table == table);
    match identity {
        "n" => Err(Keyless::Nothing),
        // always an immediate one: Postgres refuses any other. Once the index is
        // dropped, the identity still says "index".
        "i" => own.find(|index| index.identity).ok_or(Keyless::IndexGone),
        _ => own.find(|index| index.primary).ok_or(Keyless::NoPrimaryKey),
    }
}

/// The query for the indexes the tables with these oids can take their keys
/// from. `key_indexes` reads its answer.
fn indexes_sql(oids: &str) -> String {
    format!(
        "select i.indrelid, c.relname, i.indkey, i.indnkeyatts, i.indisprimary, \
         i.indisreplident, i.indimmediate \
         from pg_catalog.pg_index i \
         join pg_catalog.pg_class c on c.oid = i.indexrelid \
         where i.indrelid in ({oids}) and (i.indisprimary or i.indisreplident)"
    )
}

/// `at` is the first of the columns that `indexes_sql` gives.
fn key_indexes<'r>(
    rows: impl IntoIterator<Item = &'r QueryRow>,
    at: usize,
) -> Result<Vec<KeyIndex>, CheckError> {
    let index = |row| {
        let row = Row::new(row, TABLES);
        // `indkey` is the index's attnums, separated by spaces: its key
        // columns, the first `indnkeyatts`, then any INCLUDE columns, which
        // Postgres leaves out of a row's identity
        let key_columns: usize = row.parse(at + 3)?;
        let numbers = row.text(at + 2)?.split_whitespace().take(key_columns);
        Ok(KeyIndex {
            table: row.parse(at)?,
            name: row.text(at + 1)?.to_string(),
            columns: numbers
                .map(|number| parse(number, TABLES))
                .collect::<Result<_, _>>()?,
            primary: row.flag(at + 4)?,
            identity: row.flag(at + 5)?,
            immediate: row.flag(at + 6)?,
        })
    };
    rows.into_iter().map(index).collect()
}

/// Fills in the tables that inherit from `tables`, whose oids are `oids`.
async fn read_children(
    client: &mut ReplicationClient,
    oids: &str,
    tables: &mut [TableInfo],
) -> Result<(), CheckError> {
    let rows = select(
        client,
        TABLES,
        &format!(
            "select h.inhparent, n.nspname, c.relname \
             from pg_catalog.pg_inherits h \
             join pg_catalog.pg_class c on c.oid = h.inhrelid \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where h.inhparent in ({oids}) \
             order by n.nspname, c.relname"
        ),
    )
    .await?;
    for row in &rows {
        let row = Row::new(row, TABLES);
        let child = TableName {
            schema: row.text(1)?.to_string(),
            name: row.text(2)?.to_string(),
        };
        if let Some(table) = of_table(tables, &row)? {
            table.children.push(child.sql());
        }
    }
    Ok(())
}

/// The closest name in the table's schema to the table's, when one is close.
async fn near_table(
    client: &mut ReplicationClient,
    table: &TableName,
) -> Result<Option<String>, CheckError> {
    let rows = select(
        client,
        TABLES,
        &format!(
            "select c.relname from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where n.nspname = {} and c.relkind in ('r', 'p', 'v', 'm', 'f') \
             order by c.relname",
            sql_literal(&table.schema)
        ),
    )
    .await?;
    let names = rows
        .iter()
        .map(|row| Row::new(row, TABLES).text(0))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(suggest(&table.name, &names).map(|near| format!("{}.{near}", table.schema)))
}

impl TableInfo {
    /// The names of its generated columns of this kind.
    fn generated(&self, kind: Generated) -> impl Iterator<Item = String> + '_ {
        let columns = self.columns.iter();
        let columns = columns.filter(move |column| column.generated == kind);
        columns.map(|column| column.name.clone())
    }

    /// What of its replica identity a publication leaves out that does not send
    /// generated columns, if Postgres then refuses the table's updates and deletes.
    /// `full` is whether every column is in the identity.
    fn unsent_identity(&self, full: bool, version_num: u32) -> Option<UnsentIdentity> {
        if version_num < PUBLISHES_GENERATED {
            return None;
        }
        let stored = self.generated(Generated::Stored);
        let columns: Vec<String> = stored
            .filter(|name| full || self.key.contains(name))
            .collect();
        (!columns.is_empty()).then_some(UnsentIdentity { columns, full })
    }
}

/// What the publication checks found.
pub struct Published {
    /// S11.
    pub fault: Option<CheckError>,
    /// S13.
    pub problems: Vec<CheckError>,
    /// The tables for which it has a column list.
    pub column_lists: Vec<TableName>,
    /// The tables it does not include: all, when there is no such publication.
    /// `check_left_out` says what to do.
    pub left_out: Vec<TableName>,
    /// Whether it publishes stored generated columns; `None` when there is no
    /// such publication.
    pub stored_generated: Option<bool>,
}

/// S11 and S13, and what S10 and S12 need: whether the publication exists,
/// publishes every kind of change, and includes the whole of each table. Row and
/// column filters exist from Postgres 15.
pub async fn check_publication(
    client: &mut ReplicationClient,
    publication: &str,
    tables: &[TableInfo],
    version_num: u32,
) -> Result<Published, CheckError> {
    let name = sql_literal(publication);
    let rows = select(
        client,
        PUBLICATION,
        &format!(
            "select pubinsert, pubupdate, pubdelete, pubtruncate, {} \
             from pg_catalog.pg_publication where pubname = {name}",
            if version_num >= PUBLISHES_GENERATED {
                "pubgencols = 's'"
            } else {
                "false"
            }
        ),
    )
    .await?;
    let Some(row) = rows.first() else {
        return Ok(Published {
            fault: None,
            problems: Vec::new(),
            column_lists: Vec::new(),
            left_out: tables.iter().map(|info| info.table.clone()).collect(),
            stored_generated: None,
        });
    };
    let row = Row::new(row, PUBLICATION);
    let mut missing = Vec::new();
    for (i, op) in ["insert", "update", "delete", "truncate"]
        .into_iter()
        .enumerate()
    {
        if !row.flag(i)? {
            missing.push(op);
        }
    }
    let mut published = Published {
        fault: (!missing.is_empty()).then(|| CheckError::PublishOps {
            publication: publication.to_string(),
            missing,
        }),
        problems: Vec::new(),
        column_lists: Vec::new(),
        left_out: Vec::new(),
        stored_generated: Some(row.flag(4)?),
    };
    if tables.is_empty() {
        return Ok(published);
    }

    let oids = oids(tables);
    let included = select(
        client,
        PUBLICATION,
        &published_sql(&name, &oids, version_num),
    )
    .await?;
    let filters = if version_num >= 150000 {
        select(
            client,
            PUBLICATION,
            &format!(
                "select r.prrelid, r.prqual is not null, r.prattrs is not null \
                 from pg_catalog.pg_publication_rel r \
                 join pg_catalog.pg_publication p on p.oid = r.prpubid \
                 where p.pubname = {name} and r.prrelid in ({oids})"
            ),
        )
        .await?
    } else {
        Vec::new()
    };
    for info in tables {
        let TableInfo { table, oid, .. } = info;
        let included = match row_of(&included, *oid, PUBLICATION)? {
            Some(row) => row.flag(1)?,
            None => false,
        };
        if !included {
            published.left_out.push(table.clone());
            continue;
        }
        // a publication of all tables or of a schema has no row here
        let Some(row) = row_of(&filters, *oid, PUBLICATION)? else {
            continue;
        };
        if row.flag(2)? {
            published.column_lists.push(table.clone());
        }
        let what = match (row.flag(1)?, row.flag(2)?) {
            (true, true) => "a row filter and a column list",
            (true, false) => "a row filter",
            (false, true) => "a column list",
            (false, false) => continue,
        };
        let sends = published.stored_generated == Some(true);
        let mut stored = info.generated(Generated::Stored);
        if info.key.is_empty()
            && !sends
            && version_num >= PUBLISHES_GENERATED
            && stored.next().is_some()
        {
            // S8's steps decide whether a generated column will be in the identity,
            // also of a table that is `FULL` now. The start after them reports this.
            continue;
        }
        // Once the steps have taken a list away, only the setting sends the
        // generated columns that it named. It helps no `FULL` table with a virtual
        // one: Postgres refuses that one's changes before the steps and after.
        let helps = !info.full || info.generated(Generated::Virtual).next().is_none();
        let first = match sends || !helps {
            true => None,
            false => info.unsent_identity(info.full, version_num),
        };
        published.problems.push(CheckError::Filtered {
            publication: publication.to_string(),
            table: table.clone(),
            what,
            first,
        });
    }
    Ok(published)
}

/// S12 for each of `tables` that the publication leaves out, or S10 for all of
/// them, which is given apart. `shapes` holds what the models read of a table,
/// unless each of its models is refused.
///
/// From Postgres 18 on, a table takes no `UPDATE` and no `DELETE` once a
/// publication has it that leaves out a generated column of its replica identity:
/// any column of a table that is `REPLICA IDENTITY FULL` already, and otherwise the
/// key's. The steps must not lead there.
///
/// On every version the same happens to a table without a replica identity. So S12
/// waits while one of `standing`, the problems found before, is about its key, unless
/// it is `FULL` and stays so. That problem refuses the start, and S10 comes only when
/// there is none.
pub fn check_left_out(
    tables: &[TableInfo],
    shapes: &[TableShape],
    publication: &str,
    published: &Published,
    standing: &[CheckError],
    slot: &str,
    version_num: u32,
) -> (Vec<CheckError>, Option<CheckError>) {
    let mut problems = Vec::new();
    let mut harmed = HarmedTables::default();
    let left_out = |info: &&TableInfo| published.left_out.contains(&info.table);
    for info in tables.iter().filter(left_out) {
        let hidden = info.generated(Generated::Virtual).next();
        let hidden = hidden.filter(|_| info.full && version_num >= PUBLISHES_GENERATED);
        if let Some(column) = &hidden {
            // What its models read decides. Where that is not known, the table's or
            // its models' own problem is reported, and this one at the start after
            // that.
            let Some(shape) = shapes.iter().find(|shape| shape.table == info.table) else {
                continue;
            };
            let large = large_columns(info, shape);
            if !large.is_empty() {
                problems.push(never_full(info, large, Unfit::Virtual(column.clone())));
                continue;
            }
        }
        // the step for a virtual one gives it the default identity: its key
        let full = info.full && hidden.is_none();
        if !full && awaits_key(&info.table, standing) {
            continue;
        }
        if hidden.is_some() {
            harmed.with_virtual.push(info.table.clone());
        }
        let sends = published.stored_generated == Some(true);
        let unsent = match sends {
            true => None,
            false => info.unsent_identity(full, version_num),
        };
        match &unsent {
            Some(unsent) if unsent.full => harmed.full.push(info.table.clone()),
            Some(_) => harmed.keys.push(info.table.clone()),
            None => {}
        }
        if published.stored_generated.is_some() {
            problems.push(CheckError::NotPublished {
                publication: publication.to_string(),
                table: info.table.clone(),
                first: Box::new(BeforePublishing {
                    default_identity: hidden,
                    generated: unsent,
                }),
            });
        }
    }
    let missing = published.stored_generated.is_none();
    let missing = missing.then(|| CheckError::NoPublication {
        publication: publication.to_string(),
        tables: tables.iter().map(|info| info.table.clone()).collect(),
        harmed: Box::new(harmed),
        slot: slot.to_string(),
    });
    (problems, missing)
}

/// Whether S8 or S24 is among `problems` for this table: it has no key yet that
/// Postgres takes for its replica identity.
fn awaits_key(table: &TableName, problems: &[CheckError]) -> bool {
    problems.iter().any(|problem| match problem {
        CheckError::NoKey { table: its }
        | CheckError::IdentityNothing { table: its }
        | CheckError::IdentityIndexGone { table: its, .. }
        | CheckError::DeferrableKey { table: its, .. } => its == table,
        _ => false,
    })
}

/// S12's query: for each of the tables `oids`, which are ordinary tables and
/// not partitions, its oid and whether publication `name` (an SQL literal)
/// includes it.
fn published_sql(name: &str, oids: &str, version_num: u32) -> String {
    format!(
        "select c.oid, {} from pg_catalog.pg_publication p, pg_catalog.pg_class c \
         where p.pubname = {name} and c.oid in ({oids})",
        includes(version_num)
    )
}

/// The SQL condition that publication `p` includes table `c`, which is an
/// ordinary one and not a partition. It reads the catalogs as psql's `\d` does,
/// and never `pg_publication_tables`: that view looks the publication up by name
/// through this session's catalog cache, and pgoutput then finds it there
/// while decoding changes made before the publication existed, so on
/// Postgres 14 to 17 it skips them instead of failing as it should.
fn includes(version_num: u32) -> String {
    let listed = "select 1 from pg_catalog.pg_publication_rel r \
                  where r.prpubid = p.oid and r.prrelid = c.oid";
    // A publication of all tables or of a schema includes only the tables
    // Postgres can publish: not unlogged, temporary, or system tables.
    let publishable = "pg_catalog.pg_relation_is_publishable(c.oid)";
    // From 19 a publication of all tables can leave tables out with EXCEPT,
    // which pg_publication_rel records with prexcept
    let (all, explicit) = if version_num >= 190000 {
        (format!(" and not exists ({listed})"), " and not r.prexcept")
    } else {
        (String::new(), "")
    };
    // schema publications exist from 15
    let schema = if version_num >= 150000 {
        format!(
            " or ({publishable} and exists (select 1 from pg_catalog.pg_publication_namespace s \
             where s.pnpubid = p.oid and s.pnnspid = c.relnamespace))"
        )
    } else {
        String::new()
    };
    format!("(p.puballtables and {publishable}{all}) or exists ({listed}{explicit}){schema}")
}

/// The tables as models see them. Those without a key are left out: S8 says
/// what to do, and a model over one cannot be checked before that is done.
pub fn catalog(
    tables: &[TableInfo],
    missing: Vec<MissingTable>,
    database: &str,
    publication: &str,
    published: &Published,
    (collations, encoding): (Vec<CollationRules>, String),
    version_num: u32,
) -> Catalog {
    let column = |column: &CatalogColumn| SourceColumn {
        id: column.number.into(),
        spec: column.spec(),
        uses: column.uses(),
        casts_to_text: column.casts_to_text,
        own_type: column.own_type.clone(),
        unreadable: unpublished(
            column.generated,
            publication,
            published.stored_generated,
            version_num,
        ),
    };
    Catalog {
        database: database.to_string(),
        tables: tables
            .iter()
            .filter(|table| !table.key.is_empty())
            .map(|table| SourceTable {
                id: table.oid.into(),
                name: table.table.clone(),
                columns: table.columns.iter().map(column).collect(),
                key: table.key.clone(),
            })
            .collect(),
        missing,
        collations,
        encoding,
    }
}

/// Why the stream does not bring a column, when it does not: the rest of a
/// sentence that starts with the column's name. `stored` is whether the
/// publication publishes stored generated columns, if there is a publication.
fn unpublished(
    generated: Generated,
    publication: &str,
    stored: Option<bool>,
    version_num: u32,
) -> Option<String> {
    let why = format!(
        "is a generated column that publication {publication} does not publish; leave it out"
    );
    match generated {
        Generated::No => None,
        Generated::Stored if version_num >= PUBLISHES_GENERATED => match stored {
            Some(false) => Some(format!(
                "{why}, or publish it: ALTER PUBLICATION {} SET ({PUBLISH_GENERATED})",
                quote_ident(publication)
            )),
            // without a publication there is S10, and the new one may publish it
            Some(true) | None => None,
        },
        Generated::Stored | Generated::Virtual => Some(why),
    }
}

/// S9: a table that is not `REPLICA IDENTITY FULL` has no column in its shape,
/// the columns its models read, that can hold large values. `shapes` are those of
/// `tables`, in the same order. The steps must leave the application able to
/// write, so what they depend on is asked for, but only once a table needs them.
pub async fn check_large_values(
    client: &mut ReplicationClient,
    tables: &[TableInfo],
    shapes: &[TableShape],
    publication: &str,
    published: &Published,
    slot: &str,
    version_num: u32,
) -> Result<Vec<CheckError>, CheckError> {
    let large = |(info, shape): (&TableInfo, &TableShape)| {
        let columns = large_columns(info, shape);
        (!info.full && !columns.is_empty()).then(|| (info.clone(), columns))
    };
    let (tables, columns): (Vec<TableInfo>, Vec<_>) =
        tables.iter().zip(shapes).filter_map(large).unzip();
    if tables.is_empty() {
        return Ok(Vec::new());
    }
    let oids = oids(&tables);
    let adoptable = select(client, TABLES, &adoptable_sql(&oids)).await?;
    let others = others_sql(&sql_literal(publication), &oids, version_num);
    let others = select(client, PUBLICATION, &others).await?;

    let mut problems = Vec::with_capacity(tables.len());
    for (info, columns) in tables.into_iter().zip(columns) {
        let mut unfit = info
            .generated(Generated::Virtual)
            .next()
            .map(Unfit::Virtual);
        let mut unsent = Vec::new();
        if version_num >= PUBLISHES_GENERATED {
            unsent.extend(info.generated(Generated::Stored));
        }
        let mut other = Vec::new();
        for row in &others {
            let row = Row::new(row, PUBLICATION);
            if row.parse::<u32>(0)? != info.oid {
                continue;
            }
            let name = row.text(1)?.to_string();
            let sends = row.flag(3)?;
            if row.flag(2)? {
                unfit = unfit.or(Some(Unfit::ColumnList {
                    publication: name,
                    unsent: !unsent.is_empty() && !sends,
                }));
            } else if !sends {
                other.push(name);
            }
        }
        if let Some(why) = unfit {
            problems.push(never_full(&info, columns, why));
            continue;
        }
        // without a publication there is S10, which makes one that sends them
        let own = published.stored_generated == Some(false);
        let generated = (!unsent.is_empty() && (own || !other.is_empty())).then(|| Unsent {
            columns: unsent,
            publication: own.then(|| publication.to_string()),
            others: other,
        });
        let key = match &info.identity_index {
            None => None,
            Some(index) => match row_of(&adoptable, info.oid, TABLES)? {
                Some(row) if row.flag(1)? => Some(NewPrimaryKey::Index(index.clone())),
                _ => Some(NewPrimaryKey::Columns(info.key.clone())),
            },
        };
        let whole = published.column_lists.contains(&info.table);
        let first = BeforeFull {
            generated,
            whole: whole.then(|| publication.to_string()),
            key,
        };
        problems.push(CheckError::LargeValues {
            table: info.table,
            columns,
            first: Box::new(first),
            slot: slot.to_string(),
        });
    }
    Ok(problems)
}

/// The columns its models read of a table that can hold large values.
fn large_columns(info: &TableInfo, shape: &TableShape) -> Vec<String> {
    let read = |column: &&CatalogColumn| shape.columns.iter().any(|c| c.name == column.name);
    let large = info.columns.iter().filter(|column| column.large);
    large.filter(read).map(|c| c.name.clone()).collect()
}

/// S9 for a table that must not be published with the `FULL` its `columns` need.
fn never_full(info: &TableInfo, columns: Vec<String>, why: Unfit) -> CheckError {
    let key = info.key.iter().filter(|name| columns.contains(name));
    CheckError::NeverFull {
        table: info.table.clone(),
        key: key.cloned().collect(),
        columns,
        why: Box::new(why),
        full: info.full,
    }
}

/// For each of the tables `oids` whose replica identity names an index: its oid,
/// and whether `ADD PRIMARY KEY USING INDEX` takes that index. Postgres refuses
/// one that a constraint owns, one that does not sort its columns as their types
/// do, and one with `NULLS NOT DISTINCT`. An index's definition names a sort
/// order, a collation, or an operator class only where it is not the default.
fn adoptable_sql(oids: &str) -> String {
    format!(
        "select i.indrelid, coalesce(d.def !~ ' NULLS NOT DISTINCT' \
           and pg_catalog.strpos(d.def, ' USING btree (' || d.columns || ')') > 0, false) \
           and not exists (select 1 from pg_catalog.pg_constraint k \
             where k.conrelid = i.indrelid and k.conindid = i.indexrelid \
             and k.contype in ('p', 'u', 'x')) \
         from pg_catalog.pg_index i \
         cross join lateral (select pg_catalog.pg_get_indexdef(i.indexrelid) as def, \
           (select pg_catalog.string_agg(pg_catalog.quote_ident(a.attname), ', ' order by k.place) \
            from pg_catalog.unnest(i.indkey::pg_catalog.int2[]) with ordinality k (number, place) \
            join pg_catalog.pg_attribute a on a.attrelid = i.indrelid and a.attnum = k.number \
            where k.place <= i.indnkeyatts) as columns) d \
         where i.indrelid in ({oids}) and i.indisreplident"
    )
}

/// The other publications than `name` (an SQL literal) that send updates or
/// deletes of the tables `oids`: the table's oid, the publication's name, whether
/// it has a column list for the table, and whether it publishes stored generated
/// columns. Postgres refuses updates and deletes on a table that is `REPLICA
/// IDENTITY FULL` while one of them has any column list for it, or leaves out a
/// generated column. Before 15 there are no column lists.
fn others_sql(name: &str, oids: &str, version_num: u32) -> String {
    let columns = match version_num {
        150000.. => {
            "exists (select 1 from pg_catalog.pg_publication_rel l \
             where l.prpubid = p.oid and l.prrelid = c.oid and l.prattrs is not null)"
        }
        _ => "false",
    };
    // before 18 none does, and it does no harm
    let generated = match version_num {
        PUBLISHES_GENERATED.. => "p.pubgencols = 's'",
        _ => "true",
    };
    format!(
        "select c.oid, p.pubname, {columns}, {generated} \
         from pg_catalog.pg_publication p, pg_catalog.pg_class c \
         where p.pubname <> {name} and (p.pubupdate or p.pubdelete) \
         and c.oid in ({oids}) and ({}) order by p.pubname",
        includes(version_num)
    )
}

/// S14 to S17: the slot exists, is a pgoutput slot in `database`, is not in
/// use, and is not invalidated. Returns its `confirmed_flush_lsn`.
pub async fn check_slot(
    client: &mut ReplicationClient,
    slot: &str,
    database: &str,
    version_num: u32,
) -> Result<Position, CheckError> {
    // `conflicting` exists from 16; 17 adds `invalidation_reason`
    let invalidated = match version_num {
        170000.. => "wal_status = 'lost' or invalidation_reason is not null",
        160000.. => "wal_status = 'lost' or conflicting",
        _ => "wal_status = 'lost'",
    };
    let rows = select(
        client,
        SLOT,
        &format!(
            "select slot_type, plugin, database, active, active_pid, \
             coalesce({invalidated}, false), confirmed_flush_lsn \
             from pg_catalog.pg_replication_slots where slot_name = {}",
            sql_literal(slot)
        ),
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(CheckError::NoSlot {
            slot: slot.to_string(),
        });
    };
    let row = Row::new(row, SLOT);
    let wrong = |problem: String| CheckError::WrongSlot {
        slot: slot.to_string(),
        database: database.to_string(),
        problem,
    };
    match row.text(0)? {
        "logical" => {}
        kind => return Err(wrong(format!("is a {kind} slot"))),
    }
    match row.text(1)? {
        "pgoutput" => {}
        plugin => return Err(wrong(format!("uses the {plugin} plugin"))),
    }
    let owner = row.text(2)?;
    if owner != database {
        return Err(wrong(format!("belongs to database {owner}")));
    }
    if row.flag(3)?
        && let Some(pid) = row.get(4)?
    {
        return Err(CheckError::SlotInUse {
            slot: slot.to_string(),
            pid: parse(pid, SLOT)?,
        });
    }
    if row.flag(5)? {
        return Err(CheckError::SlotInvalidated {
            slot: slot.to_string(),
        });
    }
    // A logical slot gets its confirmed position when it is created; only
    // a slot still being created, and so in use, has none.
    match row.get(6)? {
        Some(confirmed) => lsn::parse(confirmed).ok_or_else(|| unexpected(confirmed, SLOT)),
        None => Err(CheckError::Query {
            purpose: SLOT,
            reason: format!(
                "replication slot {slot} has no confirmed_flush_lsn yet; try again once it is created"
            ),
        }),
    }
}

/// S18, S19, and S26: the role can read each table, no row-level security hides
/// rows from it, and it may name the operators that compare each key. The reader
/// turns `row_security` off, so a policy that applies to the role makes a read
/// fail rather than come back short; this says so up front. `user` only goes
/// into messages.
pub async fn check_readable(
    client: &mut ReplicationClient,
    tables: &[TableInfo],
    user: &str,
) -> Result<(), CheckError> {
    // A policy applies to the role unless it is a superuser, has BYPASSRLS,
    // or owns the table without FORCE ROW LEVEL SECURITY.
    let rows = select(
        client,
        TABLES,
        &format!(
            "select c.oid, pg_catalog.has_schema_privilege(c.relnamespace, 'USAGE'), \
             pg_catalog.has_table_privilege(c.oid, 'SELECT'), \
             c.relrowsecurity and not r.rolsuper and not r.rolbypassrls \
             and (c.relforcerowsecurity or not pg_catalog.pg_has_role(c.relowner, 'USAGE')) \
             from pg_catalog.pg_class c, pg_catalog.pg_roles r \
             where c.oid in ({}) and r.rolname = current_user",
            oids(tables)
        ),
    )
    .await?;
    let usable = usable_schemas(client, tables).await?;
    let mut problems = Vec::new();
    for info in tables {
        let TableInfo { table, oid, .. } = info;
        let row = row_of(&rows, *oid, TABLES)?.ok_or_else(|| CheckError::Query {
            purpose: TABLES,
            reason: format!("the server's answer has no row for {table}"),
        })?;
        let (usage, select) = (row.flag(1)?, row.flag(2)?);
        if !usage || !select {
            problems.push(CheckError::CannotRead {
                table: table.clone(),
                user: user.to_string(),
                usage: !usage,
                select: !select,
            });
        } else if row.flag(3)? {
            problems.push(CheckError::RowSecurity {
                table: table.clone(),
                user: user.to_string(),
            });
        }
        let mut reported = BTreeSet::new();
        for (column, schema) in key_operator_schemas(info) {
            if !usable.contains(schema) && reported.insert(schema) {
                problems.push(CheckError::OperatorsHidden {
                    table: table.clone(),
                    user: user.to_string(),
                    schema: schema.into(),
                    column: column.into(),
                });
            }
        }
    }
    CheckError::from_problems(Vec::new(), problems)
}

/// Each schema that holds operators of a key column, with the column, in key
/// order. `pg_catalog` is left out: every role can use it.
fn key_operator_schemas(info: &TableInfo) -> impl Iterator<Item = (&str, &str)> {
    let key = info.key.iter();
    key.filter_map(|name| info.columns.iter().find(|column| column.name == *name))
        .flat_map(|column| {
            let schemas = column.operator_schemas.iter();
            schemas.map(|schema| (column.name.as_str(), schema.as_str()))
        })
        .filter(|(_, schema)| *schema != "pg_catalog")
}

/// Those of the keys' operator schemas that the role has `USAGE` on.
async fn usable_schemas(
    client: &mut ReplicationClient,
    tables: &[TableInfo],
) -> Result<BTreeSet<String>, CheckError> {
    let schemas: BTreeSet<&str> = tables
        .iter()
        .flat_map(key_operator_schemas)
        .map(|(_, schema)| schema)
        .collect();
    if schemas.is_empty() {
        return Ok(BTreeSet::new());
    }
    let schemas: Vec<String> = schemas.into_iter().map(sql_literal).collect();
    let rows = select(
        client,
        TABLES,
        &format!(
            "select nspname from pg_catalog.pg_namespace \
             where nspname in ({}) and pg_catalog.has_schema_privilege(oid, 'USAGE')",
            schemas.join(", ")
        ),
    )
    .await?;
    let name = |row| Ok(Row::new(row, TABLES).text(0)?.to_string());
    rows.iter().map(name).collect()
}

/// Which server, database, and encoding this is, for comparing with the
/// destination's. `system_id` is the one `IDENTIFY_SYSTEM` gave.
pub async fn server_instance(
    client: &mut ReplicationClient,
    system_id: &str,
) -> Result<ServerInstance, CheckError> {
    let rows = select(
        client,
        SERVER,
        "select pg_postmaster_start_time()::text, current_database(), current_setting('server_encoding')",
    )
    .await?;
    let Some(row) = rows.first() else {
        return Err(CheckError::Query {
            purpose: SERVER,
            reason: "the server's answer has no row".to_string(),
        });
    };
    let row = Row::new(row, SERVER);
    Ok(ServerInstance {
        system_id: system_id.to_string(),
        started_at: row.text(0)?.to_string(),
        database: row.text(1)?.to_string(),
        encoding: row.text(2)?.to_string(),
    })
}

/// The rows of `sql`, a catalog query for `purpose`.
pub(super) async fn select(
    client: &mut ReplicationClient,
    purpose: &'static str,
    sql: &str,
) -> Result<Vec<QueryRow>, CheckError> {
    client
        .simple_query(sql)
        .await
        .map_err(|error| CheckError::Query {
            purpose,
            reason: error.to_string(),
        })
}

/// The one of `rows` whose column 0 is `oid`.
fn row_of<'a>(
    rows: &'a [QueryRow],
    oid: u32,
    purpose: &'static str,
) -> Result<Option<Row<'a>>, CheckError> {
    for row in rows {
        let row = Row::new(row, purpose);
        if row.parse::<u32>(0)? == oid {
            return Ok(Some(row));
        }
    }
    Ok(None)
}

/// `text`, a value of a catalog query for `purpose`, as a `T`.
fn parse<T: FromStr>(text: &str, purpose: &'static str) -> Result<T, CheckError> {
    text.parse().map_err(|_| unexpected(text, purpose))
}

fn unexpected(text: &str, purpose: &'static str) -> CheckError {
    CheckError::Query {
        purpose,
        reason: format!("the server answered {text:?}, which is not a value of the expected type"),
    }
}

/// One row of a catalog query's answer, which is in text format.
pub(super) struct Row<'a> {
    values: &'a QueryRow,
    purpose: &'static str,
}

impl<'a> Row<'a> {
    pub(super) fn new(values: &'a QueryRow, purpose: &'static str) -> Row<'a> {
        Row { values, purpose }
    }

    /// Column `i`, or `None` when it is NULL.
    pub(super) fn get(&self, i: usize) -> Result<Option<&'a str>, CheckError> {
        let malformed = |reason: String| CheckError::Query {
            purpose: self.purpose,
            reason,
        };
        match self.values.get(i) {
            None => Err(malformed(format!("the server's answer has no column {i}"))),
            Some(None) => Ok(None),
            Some(Some(bytes)) => std::str::from_utf8(bytes)
                .map(Some)
                .map_err(|_| malformed(format!("column {i} of the server's answer is not UTF-8"))),
        }
    }

    /// Column `i`, which must not be NULL.
    pub(super) fn text(&self, i: usize) -> Result<&'a str, CheckError> {
        self.get(i)?.ok_or_else(|| CheckError::Query {
            purpose: self.purpose,
            reason: format!("column {i} of the server's answer is NULL"),
        })
    }

    /// Column `i`, a boolean (`t` or `f`).
    pub(super) fn flag(&self, i: usize) -> Result<bool, CheckError> {
        match self.text(i)? {
            "t" => Ok(true),
            "f" => Ok(false),
            other => Err(unexpected(other, self.purpose)),
        }
    }

    /// Column `i`, parsed.
    pub(super) fn parse<T: FromStr>(&self, i: usize) -> Result<T, CheckError> {
        parse(self.text(i)?, self.purpose)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at() -> Endpoint {
        Endpoint {
            user: "u".into(),
            host: "h".into(),
            port: 5432,
            database: "d".into(),
        }
    }

    #[test]
    fn versions_below_14_are_refused() {
        let at = at();
        assert!(check_version(140000, &at, "14.0").is_ok());
        assert!(check_version(180001, &at, "18.1").is_ok());
        assert_eq!(
            check_version(130012, &at, "13.12").unwrap_err().to_string(),
            "u@h:5432/d runs Postgres 13.12; slip-stream needs Postgres 14 or later"
        );
    }

    #[test]
    fn sql_literals_read_the_same_whatever_standard_conforming_strings_is() {
        assert_eq!(sql_literal("orders"), "'orders'");
        // a quote is doubled
        assert_eq!(sql_literal("o'brien''s"), "'o''brien''''s'");
        // a backslash makes an escape string, with the backslash doubled
        assert_eq!(sql_literal(r"back\slash"), r"E'back\\slash'");
        assert_eq!(sql_literal(r"\\"), r"E'\\\\'");
        // both: each is doubled
        assert_eq!(sql_literal(r"o'b\c"), r"E'o''b\\c'");
        assert_eq!(sql_literal(r"\'"), r"E'\\'''");
    }

    #[test]
    fn s12_reads_the_catalogs_for_each_version() {
        assert_eq!(
            published_sql("'p'", "42, 43", 140000),
            "select c.oid, (p.puballtables and pg_catalog.pg_relation_is_publishable(c.oid)) \
             or exists (select 1 from pg_catalog.pg_publication_rel r \
             where r.prpubid = p.oid and r.prrelid = c.oid) \
             from pg_catalog.pg_publication p, pg_catalog.pg_class c \
             where p.pubname = 'p' and c.oid in (42, 43)"
        );
        for version_num in [140000, 150000, 180000, 190000] {
            let sql = published_sql("'p'", "42", version_num);
            // the view would cache the publication in the session
            assert!(!sql.contains("publication_tables"), "{sql}");
            assert_eq!(
                sql.contains("pg_publication_namespace"),
                version_num >= 150000,
                "{sql}"
            );
            assert_eq!(sql.contains("prexcept"), version_num >= 190000, "{sql}");
        }
        assert!(published_sql("'p'", "42", 190000).contains(
            "(p.puballtables and pg_catalog.pg_relation_is_publishable(c.oid) and not exists ("
        ));
    }

    #[test]
    fn every_message_reads_as_specified() {
        let orders = TableName::parse("public.orders").unwrap();
        let spaced = TableName::parse("Sales.Order Lines").unwrap();
        let cases: Vec<(CheckError, &str)> = vec![
            (
                CheckError::CannotRead {
                    table: orders.clone(),
                    user: "replicator".into(),
                    usage: true,
                    select: true,
                },
                "role replicator cannot read public.orders, and slip-stream copies the table's rows before it streams changes: it lacks USAGE on schema public and SELECT on the table\n  GRANT USAGE ON SCHEMA public TO replicator;\n  GRANT SELECT ON TABLE public.orders TO replicator;",
            ),
            (
                CheckError::CannotRead {
                    table: TableName::parse("app.orders").unwrap(),
                    user: "replicator".into(),
                    usage: true,
                    select: false,
                },
                "role replicator cannot read app.orders, and slip-stream copies the table's rows before it streams changes: it lacks USAGE on schema app\n  GRANT USAGE ON SCHEMA app TO replicator;",
            ),
            (
                CheckError::CannotRead {
                    table: orders.clone(),
                    user: "replicator".into(),
                    usage: false,
                    select: true,
                },
                "role replicator cannot read public.orders, and slip-stream copies the table's rows before it streams changes: it lacks SELECT on the table\n  GRANT SELECT ON TABLE public.orders TO replicator;",
            ),
            (
                CheckError::RowSecurity {
                    table: orders.clone(),
                    user: "replicator".into(),
                },
                "public.orders has row-level security that applies to role replicator, so copying its rows would miss the rows its policies hide. A superuser can let the role bypass it:\n  ALTER ROLE replicator BYPASSRLS;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
            ),
            (
                CheckError::OperatorsHidden {
                    table: spaced.clone(),
                    user: "Rep".into(),
                    schema: "My Types".into(),
                    column: "Line No".into(),
                },
                "Rep may not use schema My Types, which holds the operators that compare key column Line No of Sales.Order Lines\n  GRANT USAGE ON SCHEMA \"My Types\" TO \"Rep\";",
            ),
            (
                CheckError::CannotConnect {
                    at: at(),
                    reason: "io error: refused".into(),
                },
                "cannot connect to u@h:5432/d: io error: refused",
            ),
            (
                CheckError::LoginRejected {
                    at: at(),
                    reason: "password authentication failed for user \"u\"".into(),
                },
                "u@h:5432/d rejected the login: password authentication failed for user \"u\"",
            ),
            (
                CheckError::NoReplicationRole {
                    at: at(),
                    user: "u".into(),
                },
                "role u cannot open a replication connection to u@h:5432/d\n  ALTER ROLE u WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
            ),
            (
                CheckError::NoReplicationRole {
                    at: at(),
                    user: "App User".into(),
                },
                "role App User cannot open a replication connection to u@h:5432/d\n  ALTER ROLE \"App User\" WITH REPLICATION;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md",
            ),
            (
                CheckError::ServerTooOld {
                    at: at(),
                    version: "13.12".into(),
                },
                "u@h:5432/d runs Postgres 13.12; slip-stream needs Postgres 14 or later",
            ),
            (
                CheckError::WalLevel {
                    at: at(),
                    value: "replica".into(),
                },
                "u@h:5432/d has wal_level = replica; slip-stream needs wal_level = logical, which takes a server restart",
            ),
            (
                CheckError::NotATable {
                    table: orders.clone(),
                    kind: "materialized view",
                },
                "public.orders is a materialized view; slip-stream follows ordinary tables only",
            ),
            (
                CheckError::NoKey {
                    table: spaced.clone(),
                },
                "Sales.Order Lines has no key: it needs a primary key, or a replica identity that names a unique index\n  ALTER TABLE \"Sales\".\"Order Lines\" ADD PRIMARY KEY (<columns>);\n  or: ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY USING INDEX <unique index>;",
            ),
            (
                CheckError::IdentityNothing {
                    table: orders.clone(),
                },
                "public.orders has REPLICA IDENTITY NOTHING, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.orders REPLICA IDENTITY DEFAULT;",
            ),
            (
                CheckError::IdentityIndexGone {
                    table: orders.clone(),
                    primary: true,
                },
                "public.orders has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.orders REPLICA IDENTITY DEFAULT;",
            ),
            (
                CheckError::IdentityIndexGone {
                    table: spaced.clone(),
                    primary: false,
                },
                "Sales.Order Lines has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY DEFAULT;\n  ALTER TABLE \"Sales\".\"Order Lines\" ADD PRIMARY KEY (<columns>);",
            ),
            (
                CheckError::LargeValues {
                    table: orders.clone(),
                    columns: vec!["note".into(), "body".into()],
                    first: Box::default(),
                    slot: "s".into(),
                },
                "public.orders has columns that can hold large values (note, body); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  ALTER TABLE public.orders REPLICA IDENTITY FULL;\n  If slot s already exists, drop and recreate it after this change.",
            ),
            (
                CheckError::LargeValues {
                    table: spaced.clone(),
                    columns: vec!["note".into()],
                    first: Box::new(BeforeFull {
                        generated: None,
                        whole: None,
                        key: Some(NewPrimaryKey::Index("Order Lines_key".into())),
                    }),
                    slot: "s".into(),
                },
                "Sales.Order Lines has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  ALTER TABLE \"Sales\".\"Order Lines\" ADD PRIMARY KEY USING INDEX \"Order Lines_key\";\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY FULL;\n  If slot s already exists, drop and recreate it after this change.",
            ),
            (
                CheckError::LargeValues {
                    table: spaced.clone(),
                    columns: vec!["note".into()],
                    first: Box::new(BeforeFull {
                        generated: Some(Unsent {
                            columns: vec!["g".into(), "h".into()],
                            publication: Some("P one".into()),
                            others: vec!["cdc".into(), "Bi".into()],
                        }),
                        whole: None,
                        key: Some(NewPrimaryKey::Columns(vec!["Line No".into(), "id".into()])),
                    }),
                    slot: "s".into(),
                },
                "Sales.Order Lines has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  ALTER PUBLICATION \"P one\" SET (publish_generated_columns = stored);\n  ALTER PUBLICATION cdc SET (publish_generated_columns = stored);\n  ALTER PUBLICATION \"Bi\" SET (publish_generated_columns = stored);\n  ALTER TABLE \"Sales\".\"Order Lines\" ADD PRIMARY KEY (\"Line No\", id);\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY FULL;\n  Keep this order: once the table is FULL, Postgres refuses every UPDATE and DELETE on it while a publication that has it leaves out a generated column (g, h).\n  Other programs may read P one, cdc, Bi: check first that they can take the generated columns.\n  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n  If slot s already exists, drop and recreate it after this change.",
            ),
            (
                CheckError::LargeValues {
                    table: orders.clone(),
                    columns: vec!["note".into()],
                    first: Box::new(BeforeFull {
                        whole: Some("P one".into()),
                        ..BeforeFull::default()
                    }),
                    slot: "s".into(),
                },
                "public.orders has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  BEGIN;\n  ALTER PUBLICATION \"P one\" DROP TABLE public.orders;\n  ALTER PUBLICATION \"P one\" ADD TABLE public.orders;\n  COMMIT;\n  ALTER TABLE public.orders REPLICA IDENTITY FULL;\n  Keep this order: once the table is FULL, Postgres refuses every UPDATE and DELETE on it while a publication that has it gives it a column list.\n  Run BEGIN to COMMIT as one transaction: a change made between DROP and ADD would otherwise never be sent.\n  If slot s already exists, drop and recreate it after this change.",
            ),
            (
                CheckError::LargeValues {
                    table: orders.clone(),
                    columns: vec!["note".into()],
                    first: Box::new(BeforeFull {
                        generated: Some(Unsent {
                            columns: vec!["g".into()],
                            publication: Some("p".into()),
                            others: Vec::new(),
                        }),
                        whole: Some("p".into()),
                        key: None,
                    }),
                    slot: "s".into(),
                },
                "public.orders has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  ALTER PUBLICATION p SET (publish_generated_columns = stored);\n  BEGIN;\n  ALTER PUBLICATION p DROP TABLE public.orders;\n  ALTER PUBLICATION p ADD TABLE public.orders;\n  COMMIT;\n  ALTER TABLE public.orders REPLICA IDENTITY FULL;\n  Keep this order: once the table is FULL, Postgres refuses every UPDATE and DELETE on it while a publication that has it gives it a column list or leaves out a generated column (g).\n  Run BEGIN to COMMIT as one transaction: a change made between DROP and ADD would otherwise never be sent.\n  Other programs may read p: check first that they can take the generated columns.\n  If slot s already exists, drop and recreate it after this change.",
            ),
            (
                CheckError::NeverFull {
                    table: orders.clone(),
                    columns: vec!["code".into(), "note".into()],
                    key: vec!["code".into()],
                    why: Box::new(Unfit::ColumnList {
                        publication: "cdc".into(),
                        unsent: false,
                    }),
                    full: false,
                },
                "public.orders has columns that can hold large values (code, note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL. This one cannot have that: publication cdc has a column list for it, so Postgres would then refuse every UPDATE and DELETE on it.\n  Its key has code, which a model cannot leave out. To follow this table, have publication cdc publish it without a column list.",
            ),
            (
                CheckError::NeverFull {
                    table: orders.clone(),
                    columns: vec!["note".into()],
                    key: Vec::new(),
                    why: Box::new(Unfit::ColumnList {
                        publication: "cdc".into(),
                        unsent: true,
                    }),
                    full: false,
                },
                "public.orders has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL. This one cannot have that: publication cdc has a column list for it, so Postgres would then refuse every UPDATE and DELETE on it.\n  Leave note out of the models that read this table, or set publish_generated_columns = stored on publication cdc, then have it publish the table without a column list.\n  Other programs may read cdc: check first that they can take the generated columns.",
            ),
            (
                CheckError::NoPublication {
                    publication: "p".into(),
                    tables: vec![spaced.clone(), orders.clone()],
                    harmed: Box::new(HarmedTables {
                        full: vec![spaced.clone()],
                        keys: vec![orders.clone()],
                        with_virtual: vec![spaced.clone(), orders.clone()],
                    }),
                    slot: "s".into(),
                },
                "publication p does not exist\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY DEFAULT;\n  ALTER TABLE public.orders REPLICA IDENTITY DEFAULT;\n  CREATE PUBLICATION p FOR TABLE \"Sales\".\"Order Lines\", public.orders WITH (publish_generated_columns = stored);\n  Without that setting, Postgres would refuse every UPDATE and DELETE on these tables, which are REPLICA IDENTITY FULL and have generated columns: Sales.Order Lines.\n  Without that setting, Postgres would refuse every UPDATE and DELETE on these tables, whose keys have generated columns: public.orders.\n  Keep this order: Postgres would refuse every UPDATE and DELETE on these tables, which are REPLICA IDENTITY FULL and have virtual generated columns, once they are published: Sales.Order Lines, public.orders.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n  If slot s already exists, drop and recreate it after creating the publication.",
            ),
            (
                CheckError::NoPublication {
                    publication: "p".into(),
                    tables: vec![spaced.clone(), orders.clone()],
                    harmed: Box::default(),
                    slot: "s".into(),
                },
                "publication p does not exist\n  CREATE PUBLICATION p FOR TABLE \"Sales\".\"Order Lines\", public.orders;\n  If slot s already exists, drop and recreate it after creating the publication.",
            ),
            (
                CheckError::PublishOps {
                    publication: "p".into(),
                    missing: vec!["delete", "truncate"],
                },
                "publication p does not publish delete, truncate\n  First check every table in it. Once it publishes updates and deletes, Postgres refuses them on a table that has no replica identity, whose row filter or column list does not fit that identity, or, from Postgres 18, whose identity has a generated column that the publication leaves out. With REPLICA IDENTITY FULL the identity is every column, and no column list fits.\n  Other programs that read this publication will then get delete, truncate too: check first that they can take it.\n  ALTER PUBLICATION p SET (publish = 'insert, update, delete, truncate');\n  Or give slip-stream a publication of its own: name a new one in `publication`, and the next start prints the SQL for it.",
            ),
            (
                CheckError::PublishOps {
                    publication: "p".into(),
                    missing: vec!["truncate"],
                },
                "publication p does not publish truncate\n  Other programs that read this publication will then get truncate too: check first that they can take it.\n  ALTER PUBLICATION p SET (publish = 'insert, update, delete, truncate');\n  Or give slip-stream a publication of its own: name a new one in `publication`, and the next start prints the SQL for it.",
            ),
            (
                CheckError::NotPublished {
                    publication: "p".into(),
                    table: orders.clone(),
                    first: Box::default(),
                },
                "publication p does not include public.orders\n  ALTER PUBLICATION p ADD TABLE public.orders;",
            ),
            (
                CheckError::Filtered {
                    publication: "p".into(),
                    table: orders.clone(),
                    what: "a row filter and a column list",
                    first: None,
                },
                "publication p has a row filter and a column list for public.orders; slip-stream needs the whole table, without a row filter or a column list\n  BEGIN;\n  ALTER PUBLICATION p DROP TABLE public.orders;\n  ALTER PUBLICATION p ADD TABLE public.orders;\n  COMMIT;\n  Run BEGIN to COMMIT as one transaction: a change made between DROP and ADD would otherwise never be sent.\n  If slip-stream has copied the table already, start over after these steps (docs/postgres-destination-setup.md, \"Starting over\"): changes made while the publication had a row filter and a column list may be missing from the copy.",
            ),
            (
                CheckError::Filtered {
                    publication: "p".into(),
                    table: orders.clone(),
                    what: "a column list",
                    first: Some(UnsentIdentity {
                        columns: vec!["g".into()],
                        full: false,
                    }),
                },
                "publication p has a column list for public.orders; slip-stream needs the whole table, without a row filter or a column list\n  ALTER PUBLICATION p SET (publish_generated_columns = stored);\n  BEGIN;\n  ALTER PUBLICATION p DROP TABLE public.orders;\n  ALTER PUBLICATION p ADD TABLE public.orders;\n  COMMIT;\n  Keep this order: Postgres refuses every UPDATE and DELETE on the table while a publication that has it leaves out a generated column of its key (g).\n  Run BEGIN to COMMIT as one transaction: a change made between DROP and ADD would otherwise never be sent.\n  Other programs may read p: check first that they can take the generated columns.\n  If slip-stream has copied the table already, start over after these steps (docs/postgres-destination-setup.md, \"Starting over\"): changes made while the publication had a column list may be missing from the copy.",
            ),
            (
                CheckError::Filtered {
                    publication: "p".into(),
                    table: orders.clone(),
                    what: "a row filter",
                    first: Some(UnsentIdentity {
                        columns: vec!["g".into()],
                        full: true,
                    }),
                },
                "publication p has a row filter for public.orders; slip-stream needs the whole table, without a row filter or a column list\n  ALTER PUBLICATION p SET (publish_generated_columns = stored);\n  BEGIN;\n  ALTER PUBLICATION p DROP TABLE public.orders;\n  ALTER PUBLICATION p ADD TABLE public.orders;\n  COMMIT;\n  Keep this order: the table is REPLICA IDENTITY FULL, and Postgres refuses every UPDATE and DELETE on it while a publication that has it leaves out a generated column (g).\n  Run BEGIN to COMMIT as one transaction: a change made between DROP and ADD would otherwise never be sent.\n  Other programs may read p: check first that they can take the generated columns.\n  If slip-stream has copied the table already, start over after these steps (docs/postgres-destination-setup.md, \"Starting over\"): changes made while the publication had a row filter may be missing from the copy.",
            ),
            (
                CheckError::NotPublished {
                    publication: "user".into(),
                    table: orders.clone(),
                    first: Box::default(),
                },
                "publication user does not include public.orders\n  ALTER PUBLICATION \"user\" ADD TABLE public.orders;",
            ),
            (
                CheckError::NotPublished {
                    publication: "user".into(),
                    table: spaced.clone(),
                    first: Box::new(BeforePublishing {
                        default_identity: None,
                        generated: Some(UnsentIdentity {
                            columns: vec!["g".into(), "h".into()],
                            full: true,
                        }),
                    }),
                },
                "publication user does not include Sales.Order Lines\n  ALTER PUBLICATION \"user\" SET (publish_generated_columns = stored);\n  ALTER PUBLICATION \"user\" ADD TABLE \"Sales\".\"Order Lines\";\n  Keep this order: the table is REPLICA IDENTITY FULL, and Postgres refuses every UPDATE and DELETE on it while a publication that has it leaves out a generated column (g, h).\n  Other programs may read user: check first that they can take the generated columns.",
            ),
            (
                CheckError::NotPublished {
                    publication: "p".into(),
                    table: spaced.clone(),
                    first: Box::new(BeforePublishing {
                        default_identity: Some("v".into()),
                        generated: None,
                    }),
                },
                "publication p does not include Sales.Order Lines\n  ALTER TABLE \"Sales\".\"Order Lines\" REPLICA IDENTITY DEFAULT;\n  ALTER PUBLICATION p ADD TABLE \"Sales\".\"Order Lines\";\n  Keep this order: the table is REPLICA IDENTITY FULL, and no publication can publish its virtual generated column v, so Postgres would refuse every UPDATE and DELETE on it.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.",
            ),
            (
                CheckError::NotPublished {
                    publication: "p".into(),
                    table: orders.clone(),
                    first: Box::new(BeforePublishing {
                        default_identity: None,
                        generated: Some(UnsentIdentity {
                            columns: vec!["g".into()],
                            full: false,
                        }),
                    }),
                },
                "publication p does not include public.orders\n  ALTER PUBLICATION p SET (publish_generated_columns = stored);\n  ALTER PUBLICATION p ADD TABLE public.orders;\n  Keep this order: Postgres refuses every UPDATE and DELETE on the table while a publication that has it leaves out a generated column of its key (g).\n  Other programs may read p: check first that they can take the generated columns.",
            ),
            (
                CheckError::NotPublished {
                    publication: "p".into(),
                    table: orders.clone(),
                    first: Box::new(BeforePublishing {
                        default_identity: Some("v".into()),
                        generated: Some(UnsentIdentity {
                            columns: vec!["g".into()],
                            full: false,
                        }),
                    }),
                },
                "publication p does not include public.orders\n  ALTER TABLE public.orders REPLICA IDENTITY DEFAULT;\n  ALTER PUBLICATION p SET (publish_generated_columns = stored);\n  ALTER PUBLICATION p ADD TABLE public.orders;\n  Keep this order: the table is REPLICA IDENTITY FULL, and no publication can publish its virtual generated column v, so Postgres would refuse every UPDATE and DELETE on it.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n  Keep this order: Postgres refuses every UPDATE and DELETE on the table while a publication that has it leaves out a generated column of its key (g).\n  Other programs may read p: check first that they can take the generated columns.",
            ),
            (
                CheckError::NoSlot { slot: "s".into() },
                "replication slot s does not exist\n  SELECT pg_create_logical_replication_slot('s', 'pgoutput');",
            ),
            (
                CheckError::WrongSlot {
                    slot: "s".into(),
                    database: "slip".into(),
                    problem: "uses the test_decoding plugin".into(),
                },
                "replication slot s uses the test_decoding plugin; slip-stream needs a logical slot using pgoutput in database slip",
            ),
            (
                CheckError::SlotInUse {
                    slot: "s".into(),
                    pid: 4242,
                },
                "replication slot s is in use by process 4242",
            ),
            (
                CheckError::SlotInvalidated { slot: "s".into() },
                "replication slot s has been invalidated, so the changes it held are lost. The usual cause is max_slot_wal_keep_size. Start over with a new slot.",
            ),
            (
                CheckError::Inherited {
                    table: spaced.clone(),
                    children: vec!["\"Sales\".\"Old Lines\"".into(), "public.old".into()],
                },
                "Sales.Order Lines has tables that inherit from it (\"Sales\".\"Old Lines\", public.old). In Postgres a model over it includes their rows, and slip-stream follows only the table itself\n  ALTER TABLE \"Sales\".\"Old Lines\" NO INHERIT \"Sales\".\"Order Lines\";\n  ALTER TABLE public.old NO INHERIT \"Sales\".\"Order Lines\";",
            ),
            (
                CheckError::DeferrableKey {
                    table: spaced.clone(),
                    constraint: "Lines_pkey".into(),
                    columns: vec!["id".into(), "Line No".into()],
                },
                "Sales.Order Lines has a deferrable primary key, which slip-stream cannot follow: within one statement two rows can have the same key, and the changes no longer say which one is left\n  ALTER TABLE \"Sales\".\"Order Lines\" DROP CONSTRAINT \"Lines_pkey\", ADD PRIMARY KEY (id, \"Line No\");\n  ADD PRIMARY KEY builds an index, and locks the table meanwhile.",
            ),
            (
                CheckError::TableLocked {
                    model: "big_orders".into(),
                    table: spaced.clone(),
                    application_name: "slip-stream".into(),
                    limit: Duration::from_secs(10),
                },
                "model big_orders: another session holds a lock on Sales.Order Lines, as ALTER TABLE and TRUNCATE do, so Postgres could not say what the model means within 10 s. Wait until that session is done. To see which session it is and what it runs, on the source:\n  SELECT a.pid, a.application_name, a.state, a.wait_event, l.mode, l.granted, a.query FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a USING (pid) WHERE l.relation = '\"Sales\".\"Order Lines\"'::regclass;\nA commit waits for a synchronous standby while it holds its locks. If synchronous_standby_names covers slip-stream's own connection (application_name slip-stream), as '*' does, that session may be waiting for slip-stream itself. Then leave slip-stream out of that setting on the source:\n  SHOW synchronous_standby_names;\n  ALTER SYSTEM SET synchronous_standby_names = '<the standbys, without slip-stream>';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.",
            ),
            (
                CheckError::Query {
                    purpose: "wal_level",
                    reason: "server error: boom".into(),
                },
                "cannot check wal_level: server error: boom",
            ),
        ];
        let mut starting_over = 0;
        for (error, expected) in cases {
            assert_eq!(error.to_string(), expected);
            if error.starts_over() {
                assert!(
                    matches!(error, CheckError::SlotInvalidated { .. }),
                    "{error:?}"
                );
                starting_over += 1;
            }
        }
        assert_eq!(starting_over, 1);
    }

    #[test]
    fn problems_count_models_and_tables_and_list_what_is_wrong_with_each() {
        let orders = || TableName::parse("public.orders").unwrap();
        let bills = || TableName::parse("billing.orders").unwrap();
        let no_key = |table| CheckError::NoKey { table };
        let not_published = |table| CheckError::NotPublished {
            publication: "p".into(),
            table,
            first: Box::default(),
        };
        let problem = |file: &str, line| ModelProblem {
            path: format!("/m/{file}.sql").into(),
            line,
            message: "no".into(),
        };
        let shown = |models, tables| {
            let error = CheckError::from_problems(models, tables).unwrap_err();
            error.to_string()
        };
        assert!(CheckError::from_problems(Vec::new(), Vec::new()).is_ok());
        // one table's only problem reads as it does by itself
        assert_eq!(
            shown(vec![], vec![no_key(orders())]),
            no_key(orders()).to_string()
        );
        assert_eq!(
            shown(vec![problem("a", 1)], vec![]),
            "1 model has problems\n  /m/a.sql line 1: no"
        );
        // one model's two problems, and one table's
        let steps = "\n    ALTER PUBLICATION p ADD TABLE";
        let identity = "REPLICA IDENTITY USING INDEX <unique index>;";
        let lacks = "it needs a primary key, or a replica identity that names a unique index";
        assert_eq!(
            shown(
                vec![problem("a", 1), problem("a", 2)],
                vec![no_key(orders()), not_published(orders())]
            ),
            format!(
                "1 model has problems\n  /m/a.sql line 1: no\n  /m/a.sql line 2: no\n1 table has problems\n  public.orders has no key: {lacks}\n    ALTER TABLE public.orders ADD PRIMARY KEY (<columns>);\n    or: ALTER TABLE public.orders {identity}\n  publication p does not include public.orders{steps} public.orders;"
            )
        );
        // two of each: the tables in name order, each with its own problems
        assert_eq!(
            shown(
                vec![problem("a", 1), problem("b", 3)],
                vec![
                    no_key(orders()),
                    not_published(orders()),
                    not_published(bills())
                ]
            ),
            format!(
                "2 models have problems\n  /m/a.sql line 1: no\n  /m/b.sql line 3: no\n2 tables have problems\n  publication p does not include billing.orders{steps} billing.orders;\n  public.orders has no key: {lacks}\n    ALTER TABLE public.orders ADD PRIMARY KEY (<columns>);\n    or: ALTER TABLE public.orders {identity}\n  publication p does not include public.orders{steps} public.orders;"
            )
        );
        assert_eq!(
            shown(
                vec![],
                vec![not_published(orders()), not_published(bills())]
            ),
            format!(
                "2 tables have problems\n  publication p does not include billing.orders{steps} billing.orders;\n  publication p does not include public.orders{steps} public.orders;"
            )
        );
    }

    /// A column of the type with this oid, which is not a domain.
    fn column(type_oid: u32) -> CatalogColumn {
        CatalogColumn {
            number: 1,
            name: "c".into(),
            type_oid,
            type_mod: -1,
            declared: "whatever".into(),
            builtin: true,
            large: false,
            base_type_oid: type_oid,
            base_type_mod: -1,
            composite: false,
            is_enum: false,
            casts_to_text: true,
            own_type: None,
            collation: None,
            generated: Generated::No,
            operators: KeyOperators::default(),
            operator_schemas: Vec::new(),
        }
    }

    #[test]
    fn what_a_model_may_do_with_a_column_follows_the_type_under_its_domains() {
        let collation = Collation {
            id: 100,
            is_default: true,
            deterministic: true,
        };
        let text = |type_oid| CatalogColumn {
            collation: Some(collation),
            ..column(type_oid)
        };
        for oid in [21, 23, 20, 16] {
            assert_eq!(column(oid).uses(), Uses::All, "{oid}");
        }
        for oid in [25, 1043] {
            assert_eq!(text(oid).uses(), Uses::Text(collation), "{oid}");
        }
        assert_eq!(text(1042).uses(), Uses::Text(collation));
        // numeric, real, double precision, date, timestamp, timestamptz, uuid
        for oid in [1700, 700, 701, 1082, 1114, 1184, 2950] {
            assert_eq!(column(oid).uses(), Uses::All, "{oid}");
        }
        let label = CatalogColumn {
            is_enum: true,
            ..column(16700)
        };
        assert_eq!(
            (label.uses(), label.spec().kind),
            (Uses::All, ValueKind::Enum)
        );
        // name, jsonb, time, interval, and an array of integers
        for column in [
            text(19),
            column(3802),
            column(1083),
            column(1186),
            column(1007),
        ] {
            assert_eq!(column.uses(), Uses::NullTest, "{}", column.type_oid);
        }
        // domains over an integer and over text
        for (base, uses) in [(23, Uses::All), (25, Uses::Text(collation))] {
            let domain = CatalogColumn {
                base_type_oid: base,
                ..text(16500)
            };
            assert_eq!(domain.uses(), uses, "{base}");
        }
        // a composite type, and a domain over it
        for declared in [16600, 16601] {
            let composite = CatalogColumn {
                base_type_oid: 16600,
                composite: true,
                ..column(declared)
            };
            assert_eq!(composite.uses(), Uses::Nothing, "{declared}");
        }
    }

    #[test]
    fn a_numeric_has_the_size_that_its_modifier_packs() {
        let size = |precision: i32, scale: i32| {
            let numeric = CatalogColumn {
                base_type_mod: ((precision << 16) | (scale & 0x7FF)) + 4,
                ..column(1700)
            };
            numeric.spec().size.map(|size| (size.precision, size.scale))
        };
        assert_eq!(size(10, 2), Some((10, 2)));
        assert_eq!(size(38, 0), Some((38, 0)));
        assert_eq!(size(3, -2), Some((5, 0)));
        assert_eq!(size(2, 4), Some((4, 4)));
        assert_eq!(size(1000, 0), None);
        assert_eq!(column(1700).spec().size, None);
        // The length of a varchar is no such size.
        let varchar = CatalogColumn {
            base_type_mod: 14,
            ..column(1043)
        };
        assert_eq!(varchar.spec().size, None);
    }

    #[test]
    fn a_generated_column_is_unreadable_unless_it_is_published() {
        let why = |generated, stored, version| unpublished(generated, "p", stored, version);
        let leave_out =
            "is a generated column that publication p does not publish; leave it out".to_string();
        let publish = format!(
            "{leave_out}, or publish it: ALTER PUBLICATION p SET (publish_generated_columns = stored)"
        );
        for version in [140000, 180000] {
            assert_eq!(why(Generated::No, Some(false), version), None);
            let answer = why(Generated::Virtual, Some(true), version);
            assert_eq!(answer.as_ref(), Some(&leave_out), "{version}");
        }
        let stored = |published, version| why(Generated::Stored, published, version);
        assert_eq!(stored(Some(false), 170000), Some(leave_out));
        assert_eq!(stored(Some(false), 180000), Some(publish));
        assert_eq!(stored(Some(true), 180000), None);
        // nobody knows before the publication is made
        assert_eq!(stored(None, 180000), None);
        // the step quotes the name, and the sentence does not
        let quoted = unpublished(Generated::Stored, "user", Some(false), 190000).unwrap();
        assert!(quoted.contains("that publication user does"), "{quoted}");
        assert!(
            quoted.contains("ALTER PUBLICATION \"user\" SET"),
            "{quoted}"
        );
    }
}
