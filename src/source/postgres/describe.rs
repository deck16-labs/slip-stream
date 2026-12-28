//! What the source's own Postgres reads each model as: the backstop for a gap
//! in our checks. Each model's SQL is prepared, which parses it and names its
//! columns and their types, and it is never run.

use std::sync::Arc;
use std::time::Duration;

use tokio_postgres::Client;
use tokio_postgres::error::{ErrorPosition, SqlState};

use super::checks::{CatalogColumn, CheckError, TableInfo};
use crate::change::{SourceType, ValueKind};
use crate::model::{CheckedModel, Expr, ModelProblem, Output};
use crate::pg::reason;

/// What the query of a model's columns and their types is for.
const MODELS: &str = "the models";

/// An output column as the server describes it.
pub struct Described {
    pub name: String,
    /// The server reports a domain as the type under it.
    pub type_oid: u32,
    /// The type as `format_type` writes it.
    pub declared: String,
}

/// How the server's reading differs from ours, by output line.
pub fn difference(
    model: &CheckedModel,
    table: &TableInfo,
    described: &[Described],
) -> Option<(usize, String)> {
    let outputs = &model.outputs;
    if described.len() != outputs.len() {
        let columns = match described.len() {
            1 => "1 column".to_string(),
            count => format!("{count} columns"),
        };
        let line = outputs.first().map_or(1, |output| output.line);
        let ours = outputs.len();
        return Some((
            line,
            format!(
                "Postgres gives it {columns}, but slip-stream reads it as {ours}, so it will not run the model"
            ),
        ));
    }
    for (number, (output, server)) in (1..).zip(outputs.iter().zip(described)) {
        let name = &output.spec.name;
        if server.name != *name {
            let theirs = &server.name;
            return Some((
                output.line,
                format!(
                    "Postgres names column {number} `{theirs}`, but slip-stream reads it as `{name}`, so it will not run the model"
                ),
            ));
        }
        let (fits, ours) = match plain_column(output, table) {
            Some(column) => (
                server.type_oid == column.base_type_oid,
                &column.declared[..],
            ),
            None => {
                let enums: Vec<u32> = table
                    .columns
                    .iter()
                    .filter(|column| column.is_enum)
                    .map(|column| column.base_type_oid)
                    .collect();
                let (oids, ours): (&[u32], _) = match output.spec.kind {
                    ValueKind::Int16 => (&[21], "smallint"),
                    ValueKind::Int32 => (&[23], "integer"),
                    ValueKind::Int64 => (&[20], "bigint"),
                    ValueKind::Boolean => (&[16], "boolean"),
                    // text, character varying
                    ValueKind::Text => (&[25, 1043], "text"),
                    ValueKind::Char => (&[1042], "character"),
                    // A label comes from a column, or is compared with one.
                    ValueKind::Enum => (&enums, "an enum"),
                    ValueKind::Uuid => (&[2950], "uuid"),
                    ValueKind::Numeric => (&[1700], "numeric"),
                    ValueKind::Float32 => (&[700], "real"),
                    ValueKind::Float64 => (&[701], "double precision"),
                    ValueKind::Date => (&[1082], "date"),
                    ValueKind::Timestamp => (&[1114], "timestamp without time zone"),
                    ValueKind::TimestampTz => (&[1184], "timestamp with time zone"),
                    // A model can only select these, as the column that they are.
                    ValueKind::Time | ValueKind::Bytes | ValueKind::Json | ValueKind::Other => {
                        (&[], "the type of a column")
                    }
                };
                (oids.contains(&server.type_oid), ours)
            }
        };
        if !fits {
            let theirs = &server.declared;
            return Some((
                output.line,
                format!(
                    "Postgres gives column `{name}` the type {theirs}, but slip-stream reads it as {ours}, so it will not run the model"
                ),
            ));
        }
    }
    None
}

/// The table's column that an output is, when it is nothing else: then it
/// keeps that column's declared type.
fn plain_column<'a>(output: &Output, table: &'a TableInfo) -> Option<&'a CatalogColumn> {
    let Expr::Column(name) = &output.expr else {
        return None;
    };
    output.spec.source_type.as_ref()?;
    table.columns.iter().find(|column| column.name == *name)
}

/// The line of the character at `position`, the first of `sql` being 1.
fn line_at(sql: &str, position: u32) -> usize {
    let before = sql.chars().take(position.saturating_sub(1) as usize);
    1 + before.filter(|&c| c == '\n').count()
}

/// How long preparing a model may wait for a lock on its table.
const LOCK_WAIT: Duration = Duration::from_secs(10);

/// What a model is read under: its bare names mean `public`'s, and a backslash
/// in its texts is one. Only for asking about the models: some values, such as a
/// `regclass`, are written according to the `search_path`, and the fill must
/// write them as the stream does, under the role's own. Preparing takes a lock
/// on the table, which a commit that waits for slip-stream may hold, so no wait
/// for it is endless.
fn settings() -> String {
    format!(
        "set search_path = public; set standard_conforming_strings = on; set lock_timeout = {}",
        LOCK_WAIT.as_millis()
    )
}
const RESET: &str = "reset search_path; reset standard_conforming_strings; reset lock_timeout";

/// Prepares every model, and gives computed columns the types the server
/// reports. Every model is asked about before any problem is reported, but a
/// table that stays locked ends it at once (S25). `application_name` is that of
/// slip-stream's sessions, which the message names.
pub async fn describe(
    client: &Client,
    models: &mut [CheckedModel],
    tables: &[TableInfo],
    application_name: &str,
) -> Result<(), CheckError> {
    client
        .batch_execute(&settings())
        .await
        .map_err(|error| failed(&error))?;
    let asked = ask_each(client, models, tables, application_name).await;
    let reset = client.batch_execute(RESET).await;
    let problems = asked?;
    reset.map_err(|error| failed(&error))?;
    CheckError::from_problems(problems, Vec::new())
}

/// What is wrong with each model, as the server reads it.
async fn ask_each(
    client: &Client,
    models: &mut [CheckedModel],
    tables: &[TableInfo],
    application_name: &str,
) -> Result<Vec<ModelProblem>, CheckError> {
    let mut problems = Vec::new();
    for model in models {
        let table = tables.iter().find(|table| table.table == model.table);
        let table = table.expect("a checked model's table was checked");
        let found = match ask(client, &model.sql).await? {
            Answer::Locked => {
                return Err(CheckError::TableLocked {
                    model: model.name.clone(),
                    table: model.table.clone(),
                    application_name: application_name.to_string(),
                    limit: LOCK_WAIT,
                });
            }
            Answer::Refused { line, message } => {
                Some((line, format!("Postgres refuses it: {message}")))
            }
            Answer::Columns(described) => {
                let found = difference(model, table, &described);
                if found.is_none() {
                    give_types(model, table, described);
                }
                found
            }
        };
        if let Some((line, message)) = found {
            problems.push(ModelProblem {
                path: model.path.clone(),
                line,
                message,
            });
        }
    }
    Ok(problems)
}

/// What the server says of a model's SQL.
enum Answer {
    Columns(Vec<Described>),
    Refused {
        line: usize,
        message: String,
    },
    /// Its table stayed locked for `LOCK_WAIT`.
    Locked,
}

/// Prepares `sql`, which runs nothing. The statement is closed when it is
/// dropped, at the end of this.
async fn ask(client: &Client, sql: &str) -> Result<Answer, CheckError> {
    let statement = match client.prepare(sql).await {
        Ok(statement) => statement,
        Err(error) if error.code() == Some(&SqlState::LOCK_NOT_AVAILABLE) => {
            return Ok(Answer::Locked);
        }
        Err(error) => return refusal(sql, &error).ok_or_else(|| failed(&error)),
    };
    let columns = statement.columns();
    let oids: Vec<u32> = columns.iter().map(|c| c.type_().oid()).collect();
    let modifiers: Vec<i32> = columns.iter().map(|c| c.type_modifier()).collect();
    let declared = client
        .query(
            "select pg_catalog.format_type(type, modifier) \
             from rows from (pg_catalog.unnest($1::oid[]), pg_catalog.unnest($2::int4[])) \
             with ordinality as of_column (type, modifier, number) order by number",
            &[&oids, &modifiers],
        )
        .await
        .map_err(|error| failed(&error))?;
    let described = columns.iter().zip(declared).map(|(column, row)| {
        Ok(Described {
            name: column.name().to_string(),
            type_oid: column.type_().oid(),
            declared: row.try_get(0)?,
        })
    });
    let described: Result<_, tokio_postgres::Error> = described.collect();
    Ok(Answer::Columns(described.map_err(|error| failed(&error))?))
}

/// The model's fault, when an error is one: a syntax error or a broken access
/// rule (class 42), or a data exception (class 22), such as a character that
/// the server's encoding lacks. No row is read, so the message holds only what
/// is in the model.
fn refusal(sql: &str, error: &tokio_postgres::Error) -> Option<Answer> {
    let db = error.as_db_error()?;
    let code = db.code().code();
    if !(code.starts_with("42") || code.starts_with("22")) {
        return None;
    }
    let line = match db.position() {
        Some(ErrorPosition::Original(position)) => line_at(sql, *position),
        Some(ErrorPosition::Internal { .. }) | None => 1,
    };
    Some(Answer::Refused {
        line,
        message: db.message().to_string(),
    })
}

fn failed(error: &tokio_postgres::Error) -> CheckError {
    CheckError::Query {
        purpose: MODELS,
        reason: reason(error),
    }
}

/// Gives each computed column the type the server reports. An enum is that of the
/// column it comes from: no other type of the source's own can be computed.
fn give_types(model: &mut CheckedModel, table: &TableInfo, described: Vec<Described>) {
    for (output, server) in model.outputs.iter_mut().zip(described) {
        if plain_column(output, table).is_none() {
            let mut columns = table.columns.iter();
            let of_enum = columns.find(|c| c.is_enum && c.base_type_oid == server.type_oid);
            output.own_type = of_enum
                .and_then(|column| column.own_type.as_ref())
                .map(|tree| Arc::new(tree.without_domains().clone()));
            output.spec.source_type = Some(SourceType {
                system: "postgres".to_string(),
                name: server.declared,
                builtin: of_enum.is_none(),
            });
        }
    }
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::*;
    use crate::change::ColumnSpec;
    use crate::config::TableName;
    use crate::source::postgres::checks::Generated;

    fn table_name() -> TableName {
        TableName {
            schema: "public".into(),
            name: "t".into(),
        }
    }

    /// `name`, declared as `declared`, over the type `base`.
    fn column(name: &str, type_oid: u32, declared: &str, base: u32) -> CatalogColumn {
        CatalogColumn {
            number: 1,
            name: name.into(),
            type_oid,
            type_mod: -1,
            declared: declared.into(),
            builtin: type_oid < 10_000,
            large: false,
            base_type_oid: base,
            base_type_mod: -1,
            composite: false,
            is_enum: false,
            casts_to_text: true,
            own_type: None,
            collation: None,
            generated: Generated::No,
            operators: Default::default(),
            operator_schemas: Vec::new(),
        }
    }

    fn table() -> TableInfo {
        TableInfo {
            table: table_name(),
            oid: 1,
            columns: vec![
                column("id", 20, "bigint", 20),
                column("n", 23, "integer", 23),
                column("code", 1043, "character varying(10)", 1043),
                column("small", 90_000, "positive", 23),
            ],
            key: vec!["id".into()],
            identity_index: None,
            full: false,
            children: Vec::new(),
            estimated_rows: None,
        }
    }

    /// The output `name`, on line `line`, that is column `of` of the table.
    fn plain(name: &str, of: &str, line: usize) -> Output {
        let table = table();
        let column = table.columns.iter().find(|c| c.name == of).unwrap();
        Output {
            spec: ColumnSpec {
                name: name.into(),
                ..column.spec()
            },
            expr: Expr::Column(of.into()),
            line,
            own_type: None,
            casts_to_text: false,
        }
    }

    fn computed(name: &str, kind: ValueKind, line: usize) -> Output {
        Output {
            spec: ColumnSpec {
                name: name.into(),
                kind,
                size: None,
                source_type: None,
            },
            expr: Expr::Null(kind),
            line,
            own_type: None,
            casts_to_text: false,
        }
    }

    fn model(outputs: Vec<Output>) -> CheckedModel {
        CheckedModel {
            name: "m".into(),
            path: PathBuf::from("m.sql"),
            sql: String::new(),
            table: table_name(),
            outputs,
            conditions: Vec::new(),
            key: vec![0],
        }
    }

    fn described(name: &str, type_oid: u32, declared: &str) -> Described {
        Described {
            name: name.into(),
            type_oid,
            declared: declared.into(),
        }
    }

    fn found(output: Output, described: Described) -> Option<(usize, String)> {
        difference(&model(vec![output]), &table(), &[described])
    }

    #[test]
    fn a_plain_column_of_another_type_is_a_difference() {
        assert_eq!(
            found(plain("x", "n", 3), described("x", 20, "bigint")),
            Some((
                3,
                "Postgres gives column `x` the type bigint, but slip-stream reads it as integer, so it will not run the model".into()
            ))
        );
    }

    #[test]
    fn a_computed_column_must_have_its_kinds_type() {
        let kinds = [
            (ValueKind::Int16, 21, "smallint"),
            (ValueKind::Int32, 23, "integer"),
            (ValueKind::Int64, 20, "bigint"),
            (ValueKind::Boolean, 16, "boolean"),
            (ValueKind::Text, 25, "text"),
        ];
        for (kind, oid, name) in kinds {
            let same = described("x", oid, name);
            assert_eq!(found(computed("x", kind, 2), same), None, "{kind:?}");
            assert_eq!(
                found(computed("x", kind, 2), described("x", 1700, "numeric")),
                Some((
                    2,
                    format!(
                        "Postgres gives column `x` the type numeric, but slip-stream reads it as {name}, so it will not run the model"
                    )
                )),
                "{kind:?}"
            );
        }
    }

    #[test]
    fn varchar_for_a_text_is_no_difference() {
        let varchar = described("x", 1043, "character varying(10)");
        assert_eq!(found(computed("x", ValueKind::Text, 1), varchar), None);
    }

    #[test]
    fn a_domain_is_compared_as_the_type_under_it() {
        assert_eq!(
            found(
                plain("small", "small", 1),
                described("small", 23, "integer")
            ),
            None
        );
    }

    #[test]
    fn another_name_is_a_difference() {
        let model = model(vec![
            plain("id", "id", 1),
            plain("n", "n", 2),
            plain("b", "code", 4),
        ]);
        let described = [
            described("id", 20, "bigint"),
            described("n", 23, "integer"),
            described("a", 1043, "character varying(10)"),
        ];
        assert_eq!(
            difference(&model, &table(), &described),
            Some((
                4,
                "Postgres names column 3 `a`, but slip-stream reads it as `b`, so it will not run the model".into()
            ))
        );
    }

    #[test]
    fn another_number_of_columns_is_a_difference() {
        let model = model(vec![plain("id", "id", 2), plain("n", "n", 2)]);
        let one = [described("id", 20, "bigint")];
        assert_eq!(
            difference(&model, &table(), &one),
            Some((
                2,
                "Postgres gives it 1 column, but slip-stream reads it as 2, so it will not run the model".into()
            ))
        );
        let three = [
            described("id", 20, "bigint"),
            described("n", 23, "integer"),
            described("more", 23, "integer"),
        ];
        assert_eq!(
            difference(&model, &table(), &three),
            Some((
                2,
                "Postgres gives it 3 columns, but slip-stream reads it as 2, so it will not run the model".into()
            ))
        );
    }

    #[test]
    fn a_line_is_counted_in_characters() {
        let sql = "select 'é',\n'ü' as y,\n  oops";
        // é and ü are two bytes each
        let at = sql.chars().position(|c| c == 'o').unwrap() as u32 + 1;
        assert_eq!(line_at(sql, at), 3);
        assert_eq!(line_at(sql, 1), 1);
    }
}
