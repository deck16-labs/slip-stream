//! Every problem the Postgres destination can report, and the checks that
//! need no server.

use std::fmt;

use super::sql::{CopyColumn, OWN_TABLES, PROGRESS, TABLES, hidden_name};
use crate::config::names::quote_ident;
use crate::model::{ModelsChanged, TableChanged};
use crate::pg::{Endpoint, ServerInstance};
use crate::position::Position;

/// How to start over after a problem the copies cannot recover from: what to
/// drop in the destination, and what to do to the source's slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartOver {
    pub schema: String,
    /// The models whose copies the schema holds.
    pub models: Vec<String>,
    /// The types slip-stream made there.
    pub types: Vec<String>,
    pub slot: Option<String>,
}

impl fmt::Display for StartOver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = quote_ident(&self.schema);
        // a copy has one of its two names
        let copies = self
            .models
            .iter()
            .flat_map(|model| [model.clone(), hidden_name(model)]);
        let tables: Vec<String> = copies
            .chain(OWN_TABLES.map(String::from))
            .map(|table| format!("{s}.{}", quote_ident(&table)))
            .collect();
        write!(
            f,
            "\n  To start over, in the destination:\n    DROP TABLE IF EXISTS {};",
            tables.join(", ")
        )?;
        if !self.types.is_empty() {
            let types: Vec<String> = self
                .types
                .iter()
                .map(|name| format!("{s}.{}", quote_ident(name)))
                .collect();
            write!(f, "\n    DROP TYPE IF EXISTS {};", types.join(", "))?;
        }
        write!(f, "\n  and ")?;
        match &self.slot {
            Some(slot) => write!(
                f,
                "on the source:\n    SELECT pg_drop_replication_slot('{slot}');\n    SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');"
            ),
            None => write!(f, "drop and recreate the source's replication slot."),
        }
    }
}

/// A problem with the destination, worded for the person who must fix it.
#[derive(Debug)]
pub enum DestError {
    CannotConnect {
        at: Box<Endpoint>,
        reason: String,
    },
    LoginRejected {
        at: Box<Endpoint>,
        reason: String,
    },
    ServerTooOld {
        at: Box<Endpoint>,
        version: String,
    },
    ReadOnly {
        at: Box<Endpoint>,
        standby: bool,
    },
    Locked {
        at: Box<Endpoint>,
        schema: String,
    },
    CannotCreateSchema {
        at: Box<Endpoint>,
        schema: String,
    },
    SchemaNotOurs {
        at: Box<Endpoint>,
        schema: String,
        objects: Vec<String>,
        more: bool,
    },
    MissingPrivileges {
        at: Box<Endpoint>,
        schema: String,
        missing: Vec<String>,
        schema_grant: bool,
        table_grant: bool,
    },
    SameDatabase {
        at: Box<Endpoint>,
    },
    Encoding {
        at: Box<Endpoint>,
        source: String,
        destination: String,
    },
    OtherStream {
        schema: String,
        field: String,
        copy_value: String,
        source_value: String,
    },
    Timeline {
        recorded: u32,
        source: u32,
        start_over: Box<StartOver>,
    },
    SourceBehind {
        head: Position,
        position: Position,
        start_over: Box<StartOver>,
    },
    SlotPastCopy {
        confirmed: Position,
        position: Position,
        start_over: Box<StartOver>,
    },
    SlotReplaced {
        confirmed: Position,
        position: Position,
        start_over: Box<StartOver>,
    },
    CopyMissing {
        missing: String,
        start_over: Box<StartOver>,
    },
    CopyDiffers {
        /// Which of the copy's two names it has, as `CopyMissing` words it.
        copy: String,
        model: String,
        difference: String,
        start_over: Box<StartOver>,
    },
    ProgressUnreadable {
        detail: String,
        start_over: Box<StartOver>,
    },
    TablesUnreadable {
        detail: String,
        start_over: Box<StartOver>,
    },
    /// D19
    FromEarlierSlice {
        version: i32,
        start_over: Box<StartOver>,
    },
    /// D20
    ModelsChanged {
        changed: ModelsChanged,
        start_over: Box<StartOver>,
    },
    /// D21
    TableChanged {
        changed: TableChanged,
        start_over: Box<StartOver>,
    },
    /// D22
    ExtensionMissing {
        at: Box<Endpoint>,
        /// A model, and the column it selects that needs it.
        model: String,
        column: String,
        /// Whether the model can select the column's text instead.
        casts_to_text: bool,
        /// The type, and the extension it belongs to.
        name: String,
        extension: String,
    },
    /// D23
    TypeChanged {
        source_type: String,
        difference: String,
        start_over: Box<StartOver>,
    },
    /// The destination refused a value of the source.
    ValueRefused {
        at: Box<Endpoint>,
        during: &'static str,
        /// The SQLSTATE.
        code: String,
        /// The server's own words. They quote the value, so no message has them.
        reason: String,
        /// Whether a copy has types of the source's own, which may have changed there.
        /// Connecting again adds the labels that an enum has got, and finds any other
        /// change.
        may_be_outdated: bool,
    },
    Failed {
        at: Box<Endpoint>,
        during: &'static str,
        reason: String,
    },
}

impl fmt::Display for DestError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DestError::CannotConnect { at, reason } => {
                write!(f, "cannot connect to the destination {at}: {reason}")
            }
            DestError::LoginRejected { at, reason } => {
                write!(f, "the destination {at} rejected the login: {reason}")
            }
            DestError::ServerTooOld { at, version } => write!(
                f,
                "the destination {at} runs Postgres {version}; slip-stream needs Postgres 14 or later"
            ),
            DestError::ReadOnly { at, standby: true } => write!(
                f,
                "the destination {at} is a standby, which cannot be written to: point slip-stream at the primary"
            ),
            DestError::ReadOnly { at, standby: false } => write!(
                f,
                "the destination {at} is read-only: default_transaction_read_only is on for its database or role"
            ),
            DestError::Locked { at, schema } => write!(
                f,
                "another slip-stream process is writing to schema {schema} in the destination {at}"
            ),
            DestError::CannotCreateSchema { at, schema } => {
                let user = quote_ident(&at.user);
                let database = quote_ident(&at.database);
                let quoted = quote_ident(schema);
                write!(
                    f,
                    "schema {schema} does not exist in the destination {at}, and role {} cannot create it. Let the role create schemas:\n  GRANT CREATE ON DATABASE {database} TO {user};\n  or have an administrator create the schema for it:\n  CREATE SCHEMA {quoted} AUTHORIZATION {user};",
                    at.user
                )
            }
            DestError::SchemaNotOurs {
                at,
                schema,
                objects,
                more,
            } => write!(
                f,
                "schema {schema} in the destination {at} holds objects slip-stream did not create: {}{}. slip-stream writes only to a schema that is new, empty, or its own: name another one in `schema`",
                objects.join(", "),
                if *more { ", and more" } else { "" }
            ),
            DestError::MissingPrivileges {
                at,
                schema,
                missing,
                schema_grant,
                table_grant,
            } => {
                let user = quote_ident(&at.user);
                let quoted = quote_ident(schema);
                write!(
                    f,
                    "role {} lacks privileges slip-stream needs in schema {schema} of the destination {at}: {}",
                    at.user,
                    missing.join(", ")
                )?;
                if *schema_grant {
                    write!(f, "\n  GRANT USAGE, CREATE ON SCHEMA {quoted} TO {user};")?;
                }
                if *table_grant {
                    write!(
                        f,
                        "\n  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA {quoted} TO {user};"
                    )?;
                }
                Ok(())
            }
            DestError::SameDatabase { at } => write!(
                f,
                "the destination {at} is the source database: slip-stream never writes to the source. Use another database for the destination; one on the same server is fine"
            ),
            DestError::Encoding {
                at,
                source,
                destination,
            } => write!(
                f,
                "the destination {at} has encoding {destination}, which cannot hold every value the source's encoding {source} can: use a destination database with encoding UTF8"
            ),
            DestError::OtherStream {
                schema,
                field,
                copy_value,
                source_value,
            } => write!(
                f,
                "{schema}.{PROGRESS} was written for {field} {copy_value}, but the source has {field} {source_value}"
            ),
            DestError::Timeline {
                recorded,
                source,
                start_over,
            } => write!(
                f,
                "the source is on timeline {source}, but the copy in schema {} was written on timeline {recorded}: the source failed over or was restored, and the copy may hold changes the source no longer has.{start_over}",
                start_over.schema
            ),
            DestError::SourceBehind {
                head,
                position,
                start_over,
            } => write!(
                f,
                "the source's WAL ends at {head}, before the copy's position {position} in schema {}: the source has lost changes the copy holds, for example in a restore.{start_over}",
                start_over.schema
            ),
            DestError::SlotPastCopy {
                confirmed,
                position,
                start_over,
            } => write!(
                f,
                "the source's slot has confirmed position {confirmed}, past the copy's position {position} in schema {}: the changes in between are missing from the copy.{start_over}",
                start_over.schema
            ),
            DestError::SlotReplaced {
                confirmed,
                position,
                start_over,
            } => write!(
                f,
                "the source's slot has confirmed position {confirmed}, behind the copy's position {position} in schema {}, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.{start_over}",
                start_over.schema
            ),
            DestError::CopyMissing {
                missing,
                start_over,
            } => write!(
                f,
                "schema {} has {PROGRESS}, but {missing} is gone: someone dropped it.{start_over}",
                start_over.schema
            ),
            DestError::CopyDiffers {
                copy,
                model,
                difference,
                start_over,
            } => write!(
                f,
                "{copy} does not match model {model}: {difference}.{start_over}"
            ),
            DestError::ProgressUnreadable { detail, start_over } => write!(
                f,
                "{}.{PROGRESS} does not hold the one row slip-stream wrote: {detail}.{start_over}",
                start_over.schema
            ),
            DestError::TablesUnreadable { detail, start_over } => write!(
                f,
                "{}.{TABLES} does not hold the rows slip-stream wrote: {detail}.{start_over}",
                start_over.schema
            ),
            DestError::FromEarlierSlice {
                version,
                start_over,
            } => {
                let lacks = match version {
                    3 => {
                        "kept enums, domains, and other types of the source's own as text, so its columns do not have the types they should"
                    }
                    1 => {
                        "did not copy the rows the table already held, so the copy is missing every row that has not changed since its slot was made"
                    }
                    _ => {
                        "copied one table and recorded no models, so slip-stream cannot tell what its copy should hold"
                    }
                };
                write!(
                    f,
                    "{}.{PROGRESS} was written by an earlier slip-stream (format version {version}), which {lacks}.{start_over}",
                    start_over.schema
                )
            }
            DestError::ModelsChanged {
                changed,
                start_over,
            } => write!(
                f,
                "the models are not the ones the copies in schema {} were made from:{changed}\n  Put the model files back as they were, or start over.{start_over}",
                start_over.schema
            ),
            DestError::TableChanged {
                changed,
                start_over,
            } => write!(
                f,
                "{changed}. The copies may hold rows that no longer match.{start_over}"
            ),
            DestError::ExtensionMissing {
                at,
                model,
                column,
                casts_to_text,
                name,
                extension,
            } => {
                let instead = match casts_to_text {
                    true => format!("have the model select {}::text", quote_ident(column)),
                    false => "leave the column out of the model".to_string(),
                };
                write!(
                    f,
                    "column {column}, which model {model} selects, needs the type {name} from the extension {extension}, which the destination {at} does not have. Install it there:\n  CREATE EXTENSION {};\n  or {instead}",
                    quote_ident(extension)
                )
            }
            DestError::TypeChanged {
                source_type,
                difference,
                start_over,
            } => write!(
                f,
                "the type {source_type} changed on the source since the copies in schema {} were made: {difference}. The copies may hold values that no longer match.{start_over}",
                start_over.schema
            ),
            DestError::ValueRefused {
                at, during, code, ..
            } => write!(
                f,
                "the destination {at} failed {during}: it refuses a value of the source as one of its column's type (SQLSTATE {code})"
            ),
            DestError::Failed { at, during, reason } => {
                write!(f, "the destination {at} failed {during}: {reason}")
            }
        }
    }
}

impl std::error::Error for DestError {}

/// D3: the destination must run Postgres 14 or later.
pub fn check_version(version_num: u32, at: &Endpoint, version: &str) -> Result<(), DestError> {
    if version_num < 140000 {
        return Err(DestError::ServerTooOld {
            at: Box::new(at.clone()),
            version: version.to_string(),
        });
    }
    Ok(())
}

/// D9: the destination is not the source's own database (a clone has the same
/// system identifier but another start time). D10: its encoding can hold
/// whatever the source's can.
pub fn compare_servers(
    source: &ServerInstance,
    dest: &ServerInstance,
    at: &Endpoint,
) -> Result<(), DestError> {
    if source.system_id == dest.system_id
        && source.started_at == dest.started_at
        && source.database == dest.database
    {
        return Err(DestError::SameDatabase {
            at: Box::new(at.clone()),
        });
    }
    if dest.encoding != "UTF8" && dest.encoding != source.encoding {
        return Err(DestError::Encoding {
            at: Box::new(at.clone()),
            source: source.encoding.clone(),
            destination: dest.encoding.clone(),
        });
    }
    Ok(())
}

/// What the slot check needs to know. `recorded` means `confirmed` is in
/// `_slip_stream_confirmed`; `oldest` is the least of `slot_start` and that
/// table's positions.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct SlotCheck {
    pub position: Position,
    pub slot_start: Position,
    pub confirmed: Position,
    pub head: Position,
    pub recorded: bool,
    pub oldest: Position,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotFault {
    /// D13
    SourceBehind,
    /// D14
    SlotPast,
    /// D15
    SlotReplaced,
}

pub fn check_slot(c: &SlotCheck) -> Result<(), SlotFault> {
    if c.head < c.position {
        return Err(SlotFault::SourceBehind);
    }
    if c.confirmed > c.position {
        return Err(SlotFault::SlotPast);
    }
    if c.confirmed < c.position
        && c.confirmed != c.slot_start
        && !c.recorded
        && c.confirmed >= c.oldest
    {
        return Err(SlotFault::SlotReplaced);
    }
    Ok(())
}

/// The first way a copy's columns or key differ from its model's.
pub fn first_difference(
    copy: &[CopyColumn],
    copy_key: &[String],
    model: &[CopyColumn],
    model_key: &[String],
) -> Option<String> {
    for i in 0..copy.len().max(model.len()) {
        match (copy.get(i), model.get(i)) {
            (Some(c), Some(m)) if c.name != m.name => {
                return Some(format!(
                    "column {} is {} in the copy but {} in the model",
                    i + 1,
                    c.name,
                    m.name
                ));
            }
            (Some(c), Some(m)) if c.sql_type != m.sql_type => {
                return Some(format!(
                    "column {} is {} in the copy but {} in the model",
                    c.name, c.sql_type, m.sql_type
                ));
            }
            (Some(c), None) => {
                return Some(format!(
                    "the copy has column {}, which the model does not",
                    c.name
                ));
            }
            (None, Some(m)) => {
                return Some(format!(
                    "the model has column {}, which the copy does not",
                    m.name
                ));
            }
            _ => {}
        }
    }
    if copy_key != model_key {
        return Some(format!(
            "the copy's primary key is ({}) but the model's key is ({})",
            copy_key.join(", "),
            model_key.join(", ")
        ));
    }
    None
}

/// The 32-bit FNV-1a hash of `text`.
pub fn fnv1a(text: &str) -> u32 {
    text.bytes().fold(0x811C_9DC5, |h, b| {
        (h ^ u32::from(b)).wrapping_mul(0x0100_0193)
    })
}

/// The advisory lock's key: "slip" and a hash of the schema's name.
pub fn lock_key(schema: &str) -> (i32, i32) {
    (0x736C_6970, fnv1a(schema) as i32)
}

#[cfg(test)]
mod tests {
    use super::super::sql::CopyColumn;
    use super::*;
    use crate::pg::{Endpoint, ServerInstance};
    use crate::position::Position;

    fn at() -> Endpoint {
        Endpoint {
            user: "postgres".into(),
            host: "db".into(),
            port: 5432,
            database: "search".into(),
        }
    }

    fn start_over() -> StartOver {
        StartOver {
            schema: "search".into(),
            models: vec!["Order Lines".into(), "orders".into()],
            types: Vec::new(),
            slot: Some("slot_a".into()),
        }
    }

    const DROP: &str = "\n  To start over, in the destination:\n    DROP TABLE IF EXISTS search.\"Order Lines\", search.\"_slip_stream_fill_Order Lines_7bf0ae0c\", search.orders, search._slip_stream_fill_orders_325e96ec, search._slip_stream_progress, search._slip_stream_tables, search._slip_stream_models, search._slip_stream_types, search._slip_stream_confirmed;\n  and on the source:\n    SELECT pg_drop_replication_slot('slot_a');\n    SELECT pg_create_logical_replication_slot('slot_a', 'pgoutput');";

    #[test]
    fn every_destination_problem_says_what_to_fix() {
        let s = |t: &str| t.to_string();
        assert_eq!(
            DestError::CannotConnect {
                at: at().into(),
                reason: s("timed out")
            }
            .to_string(),
            "cannot connect to the destination postgres@db:5432/search: timed out"
        );
        assert_eq!(
            DestError::LoginRejected {
                at: at().into(),
                reason: s("bad password")
            }
            .to_string(),
            "the destination postgres@db:5432/search rejected the login: bad password"
        );
        assert_eq!(
            DestError::ServerTooOld {
                at: at().into(),
                version: s("13.12")
            }
            .to_string(),
            "the destination postgres@db:5432/search runs Postgres 13.12; slip-stream needs Postgres 14 or later"
        );
        assert_eq!(
            DestError::ReadOnly {
                at: at().into(),
                standby: true
            }
            .to_string(),
            "the destination postgres@db:5432/search is a standby, which cannot be written to: point slip-stream at the primary"
        );
        assert_eq!(
            DestError::ReadOnly {
                at: at().into(),
                standby: false
            }
            .to_string(),
            "the destination postgres@db:5432/search is read-only: default_transaction_read_only is on for its database or role"
        );
        assert_eq!(
            DestError::Locked {
                at: at().into(),
                schema: s("search")
            }
            .to_string(),
            "another slip-stream process is writing to schema search in the destination postgres@db:5432/search"
        );
        assert_eq!(
            DestError::CannotCreateSchema {
                at: at().into(),
                schema: s("search")
            }
            .to_string(),
            "schema search does not exist in the destination postgres@db:5432/search, and role postgres cannot create it. Let the role create schemas:\n  GRANT CREATE ON DATABASE search TO postgres;\n  or have an administrator create the schema for it:\n  CREATE SCHEMA search AUTHORIZATION postgres;"
        );
        assert_eq!(
            DestError::SchemaNotOurs {
                at: at().into(),
                schema: s("search"),
                objects: vec![s("a"), s("b")],
                more: false
            }
            .to_string(),
            "schema search in the destination postgres@db:5432/search holds objects slip-stream did not create: a, b. slip-stream writes only to a schema that is new, empty, or its own: name another one in `schema`"
        );
        assert_eq!(
            DestError::SchemaNotOurs {
                at: at().into(),
                schema: s("search"),
                objects: vec![s("a")],
                more: true
            }
            .to_string(),
            "schema search in the destination postgres@db:5432/search holds objects slip-stream did not create: a, and more. slip-stream writes only to a schema that is new, empty, or its own: name another one in `schema`"
        );
        let missing = vec![s("USAGE on the schema"), s("SELECT on orders")];
        let head = "role postgres lacks privileges slip-stream needs in schema search of the destination postgres@db:5432/search: USAGE on the schema, SELECT on orders";
        let schema_grant = "\n  GRANT USAGE, CREATE ON SCHEMA search TO postgres;";
        let table_grant = "\n  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA search TO postgres;";
        let d8 = |schema_grant, table_grant| {
            DestError::MissingPrivileges {
                at: at().into(),
                schema: s("search"),
                missing: missing.clone(),
                schema_grant,
                table_grant,
            }
            .to_string()
        };
        assert_eq!(d8(false, false), head);
        assert_eq!(d8(true, false), format!("{head}{schema_grant}"));
        assert_eq!(d8(false, true), format!("{head}{table_grant}"));
        assert_eq!(d8(true, true), format!("{head}{schema_grant}{table_grant}"));
        assert_eq!(
            DestError::SameDatabase { at: at().into() }.to_string(),
            "the destination postgres@db:5432/search is the source database: slip-stream never writes to the source. Use another database for the destination; one on the same server is fine"
        );
        assert_eq!(
            DestError::Encoding {
                at: at().into(),
                source: s("UTF8"),
                destination: s("LATIN1")
            }
            .to_string(),
            "the destination postgres@db:5432/search has encoding LATIN1, which cannot hold every value the source's encoding UTF8 can: use a destination database with encoding UTF8"
        );
        assert_eq!(
            DestError::OtherStream {
                schema: s("search"),
                field: s("slot"),
                copy_value: s("slot_b"),
                source_value: s("slot_a")
            }
            .to_string(),
            "search._slip_stream_progress was written for slot slot_b, but the source has slot slot_a"
        );
        assert_eq!(
            DestError::Timeline {
                recorded: 1,
                source: 2,
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "the source is on timeline 2, but the copy in schema search was written on timeline 1: the source failed over or was restored, and the copy may hold changes the source no longer has.{DROP}"
            )
        );
        assert_eq!(
            DestError::SourceBehind {
                head: Position(0x10),
                position: Position(0x20),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "the source's WAL ends at 0/10, before the copy's position 0/20 in schema search: the source has lost changes the copy holds, for example in a restore.{DROP}"
            )
        );
        assert_eq!(
            DestError::SlotPastCopy {
                confirmed: Position(0x30),
                position: Position(0x20),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "the source's slot has confirmed position 0/30, past the copy's position 0/20 in schema search: the changes in between are missing from the copy.{DROP}"
            )
        );
        assert_eq!(
            DestError::SlotReplaced {
                confirmed: Position(0x10),
                position: Position(0x20),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "the source's slot has confirmed position 0/10, behind the copy's position 0/20 in schema search, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.{DROP}"
            )
        );
        assert_eq!(
            DestError::CopyMissing {
                missing: s("the copy search.orders"),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "schema search has _slip_stream_progress, but the copy search.orders is gone: someone dropped it.{DROP}"
            )
        );
        assert_eq!(
            DestError::CopyMissing {
                missing: s("search._slip_stream_confirmed"),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "schema search has _slip_stream_progress, but search._slip_stream_confirmed is gone: someone dropped it.{DROP}"
            )
        );
        assert_eq!(
            DestError::CopyDiffers {
                copy: s("the copy search.orders"),
                model: s("orders"),
                difference: s("column 2 is a in the copy but b in the model"),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "the copy search.orders does not match model orders: column 2 is a in the copy but b in the model.{DROP}"
            )
        );
        assert_eq!(
            DestError::ProgressUnreadable {
                detail: s("it has 2 rows"),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "search._slip_stream_progress does not hold the one row slip-stream wrote: it has 2 rows.{DROP}"
            )
        );
        assert_eq!(
            DestError::TablesUnreadable {
                detail: s("it has no row for public.orders"),
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "search._slip_stream_tables does not hold the rows slip-stream wrote: it has no row for public.orders.{DROP}"
            )
        );
        assert_eq!(
            DestError::FromEarlierSlice {
                version: 1,
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "search._slip_stream_progress was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the copy is missing every row that has not changed since its slot was made.{DROP}"
            )
        );
        assert_eq!(
            DestError::FromEarlierSlice {
                version: 2,
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "search._slip_stream_progress was written by an earlier slip-stream (format version 2), which copied one table and recorded no models, so slip-stream cannot tell what its copy should hold.{DROP}"
            )
        );
        assert_eq!(
            DestError::ModelsChanged {
                changed: ModelsChanged {
                    edited: vec![s("Order Lines")],
                    added: vec![s("b"), s("c")],
                    removed: vec![s("orders")],
                },
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "the models are not the ones the copies in schema search were made from:\n  edited: Order Lines\n  added: b, c\n  removed: orders\n  Put the model files back as they were, or start over.{DROP}"
            )
        );
        assert_eq!(
            DestError::TableChanged {
                changed: TableChanged {
                    table: s("public.orders"),
                    difference: s("column `n` was integer and is now bigint"),
                },
                start_over: start_over().into()
            }
            .to_string(),
            format!(
                "public.orders changed on the source since the copies were made: column `n` was integer and is now bigint. The copies may hold rows that no longer match.{DROP}"
            )
        );
        assert_eq!(
            DestError::Failed {
                at: at().into(),
                during: "the copy",
                reason: s("boom")
            }
            .to_string(),
            "the destination postgres@db:5432/search failed the copy: boom"
        );
        // StartOver without a slot
        let no_slot = StartOver {
            schema: "search".into(),
            types: Vec::new(),
            models: vec!["orders".into()],
            slot: None,
        };
        assert_eq!(
            no_slot.to_string(),
            "\n  To start over, in the destination:\n    DROP TABLE IF EXISTS search.orders, search._slip_stream_fill_orders_325e96ec, search._slip_stream_progress, search._slip_stream_tables, search._slip_stream_models, search._slip_stream_types, search._slip_stream_confirmed;\n  and drop and recreate the source's replication slot."
        );
    }

    fn base() -> SlotCheck {
        SlotCheck {
            position: Position(0x500),
            slot_start: Position(0x100),
            confirmed: Position(0x500),
            head: Position(0x900),
            recorded: false,
            oldest: Position(0x100),
        }
    }

    #[test]
    fn the_slot_must_sit_where_slip_stream_left_it() {
        let with = |f: &dyn Fn(&mut SlotCheck)| {
            let mut c = base();
            f(&mut c);
            check_slot(&c)
        };
        assert_eq!(with(&|_| {}), Ok(()));
        assert_eq!(
            with(&|c| c.confirmed = Position(0x600)),
            Err(SlotFault::SlotPast)
        );
        assert_eq!(
            with(&|c| c.confirmed = Position(0x300)),
            Err(SlotFault::SlotReplaced)
        );
        assert_eq!(
            with(&|c| {
                c.confirmed = Position(0x300);
                c.recorded = true
            }),
            Ok(())
        );
        assert_eq!(with(&|c| c.confirmed = Position(0x100)), Ok(()));
        assert_eq!(with(&|c| c.confirmed = Position(0x80)), Ok(()));
        assert_eq!(
            with(&|c| c.head = Position(0x400)),
            Err(SlotFault::SourceBehind)
        );
    }

    fn instance(
        system_id: &str,
        started_at: &str,
        database: &str,
        encoding: &str,
    ) -> ServerInstance {
        ServerInstance {
            system_id: system_id.into(),
            started_at: started_at.into(),
            database: database.into(),
            encoding: encoding.into(),
        }
    }

    #[test]
    fn the_source_database_and_narrow_encodings_are_refused() {
        let src = instance("1", "t0", "db", "UTF8");
        assert!(matches!(
            compare_servers(&src, &src.clone(), &at()),
            Err(DestError::SameDatabase { .. })
        ));
        let clone = instance("1", "t1", "db", "UTF8");
        assert!(compare_servers(&src, &clone, &at()).is_ok());
        let latin = instance("2", "t0", "db", "LATIN1");
        match compare_servers(&src, &latin, &at()) {
            Err(DestError::Encoding {
                source,
                destination,
                ..
            }) => {
                assert_eq!((source.as_str(), destination.as_str()), ("UTF8", "LATIN1"));
            }
            other => panic!("{other:?}"),
        }
        let latin_src = instance("1", "t0", "db", "LATIN1");
        assert!(compare_servers(&latin_src, &instance("2", "t0", "db", "UTF8"), &at()).is_ok());
        assert!(compare_servers(&latin_src, &latin, &at()).is_ok());
    }

    #[test]
    fn the_version_check_needs_14() {
        match check_version(130012, &at(), "13.12") {
            Err(DestError::ServerTooOld { version, .. }) => assert_eq!(version, "13.12"),
            other => panic!("{other:?}"),
        }
        assert!(check_version(140000, &at(), "14.0").is_ok());
    }

    fn col(name: &str, ty: &str) -> CopyColumn {
        CopyColumn {
            name: name.into(),
            sql_type: ty.into(),
            equals: "=".into(),
        }
    }

    fn keys(k: &[&str]) -> Vec<String> {
        k.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn differences_name_the_first_column_that_differs() {
        let id = || col("id", "integer");
        let diff = |c: &[CopyColumn], ck: &[&str], s: &[CopyColumn], sk: &[&str]| {
            first_difference(c, &keys(ck), s, &keys(sk))
        };
        assert_eq!(diff(&[id()], &["id"], &[id()], &["id"]), None);
        assert_eq!(
            diff(
                &[id(), col("a", "text")],
                &["id"],
                &[id(), col("b", "text")],
                &["id"]
            )
            .as_deref(),
            Some("column 2 is a in the copy but b in the model")
        );
        assert_eq!(
            diff(
                &[id(), col("a", "text")],
                &["id"],
                &[id(), col("a", "integer")],
                &["id"]
            )
            .as_deref(),
            Some("column a is text in the copy but integer in the model")
        );
        assert_eq!(
            diff(&[id(), col("a", "text")], &["id"], &[id()], &["id"]).as_deref(),
            Some("the copy has column a, which the model does not")
        );
        assert_eq!(
            diff(&[id()], &["id"], &[id(), col("a", "text")], &["id"]).as_deref(),
            Some("the model has column a, which the copy does not")
        );
        assert_eq!(
            diff(
                &[id(), col("a", "text")],
                &["id", "a"],
                &[id(), col("a", "text")],
                &["id"]
            )
            .as_deref(),
            Some("the copy's primary key is (id, a) but the model's key is (id)")
        );
    }

    #[test]
    fn the_lock_key_is_slip_and_the_schemas_hash() {
        assert_eq!(lock_key("search"), (1936484720, -2144130903));
    }
}
