//! Encoding and parsing of the change file's lines. Pure: no files, no Postgres.

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::Value;

use crate::change::{ChangeBatch, Op, ValueRef};
use crate::model::{
    Plan, RecordedModel, RecordedTable, columns_from_json, columns_to_json, key_from_json,
};
use crate::pairing::PairingId;
use crate::position::Position;
use crate::source::StreamNames;
use crate::written;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Header {
    /// The stream the file is of. Every version has them.
    pub names: StreamNames,
    pub made: Made,
}

/// What a header says besides its stream's names.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Made {
    /// Version 4, the one that is written.
    Now {
        pairing: PairingId,
        /// The source tables and the models the file was made from.
        tables: Vec<RecordedTable>,
        models: Vec<RecordedModel>,
    },
    /// By an earlier slip-stream, in this version. 3 kept no state file; 2 followed one
    /// table; and 1 also did not copy the rows the table already held.
    Earlier(u32),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Line {
    Change,
    Commit(Position),
    Progress(Position),
    /// The fill's rows of `table` up to the key `after` are in the file:
    /// `table_rows` of this table, and `rows_read` of every table so far.
    FillRows {
        table: String,
        after: Value,
        rows_read: u64,
        table_rows: u64,
    },
    /// Every row of `table` is in the file.
    Table {
        table: String,
        rows_read: u64,
    },
    /// Every row is in the file, as the table was at some time up to here.
    FillDone(Position),
}

fn string(s: &str, out: &mut Vec<u8>) {
    // Writing into a Vec cannot fail.
    let _ = serde_json::to_writer(&mut *out, s);
}

fn value(v: ValueRef<'_>, out: &mut Vec<u8>) {
    match v {
        ValueRef::Null => out.extend_from_slice(b"null"),
        ValueRef::Int(n) => out.extend_from_slice(n.to_string().as_bytes()),
        ValueRef::Bool(true) => out.extend_from_slice(b"true"),
        ValueRef::Bool(false) => out.extend_from_slice(b"false"),
        value => string(&written::write(&value).expect("it is not NULL"), out),
    }
}

fn change_prefix(model: &str, op: &str, out: &mut Vec<u8>) {
    out.extend_from_slice(b"{\"model\":");
    string(model, out);
    out.extend_from_slice(b",\"op\":\"");
    out.extend_from_slice(op.as_bytes());
    out.push(b'"');
}

pub fn write_change(model: &str, batch: &ChangeBatch, row: usize, out: &mut Vec<u8>) {
    let upsert = batch.op(row) != Op::Delete;
    change_prefix(model, if upsert { "upsert" } else { "delete" }, out);
    let columns = batch.columns();
    out.extend_from_slice(b",\"key\":{");
    for (i, column) in batch.key().into_iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        string(columns[column], out);
        out.push(b':');
        value(batch.value(column, row), out);
    }
    out.push(b'}');
    if upsert {
        out.extend_from_slice(b",\"row\":{");
        for (column, name) in columns.iter().enumerate() {
            if column > 0 {
                out.push(b',');
            }
            string(name, out);
            out.push(b':');
            value(batch.value(column, row), out);
        }
        out.push(b'}');
    }
    out.extend_from_slice(b"}\n");
}

pub fn write_truncate(model: &str, out: &mut Vec<u8>) {
    change_prefix(model, "truncate", out);
    out.extend_from_slice(b"}\n");
}

pub fn write_commit(end: Position, committed_at: SystemTime, out: &mut Vec<u8>) {
    let end = end.to_hex();
    out.extend_from_slice(format!("{{\"commit\":\"{end}\",\"committed_at\":\"").as_bytes());
    out.extend_from_slice(rfc3339_micros(committed_at).as_bytes());
    out.extend_from_slice(b"\"}\n");
}

pub fn write_progress(position: Position, out: &mut Vec<u8>) {
    let position = position.to_hex();
    out.extend_from_slice(format!("{{\"progress\":\"{position}\"}}\n").as_bytes());
}

pub fn write_fill_rows(
    table: &str,
    after: &Value,
    rows_read: u64,
    table_rows: u64,
    out: &mut Vec<u8>,
) {
    out.extend_from_slice(b"{\"fill\":\"rows\",");
    name_field("table", table, out);
    out.extend_from_slice(
        format!(",\"after\":{after},\"rows_read\":{rows_read},\"table_rows\":{table_rows}}}\n")
            .as_bytes(),
    );
}

pub fn write_fill_table(table: &str, rows_read: u64, out: &mut Vec<u8>) {
    out.extend_from_slice(b"{\"fill\":\"table\",");
    name_field("table", table, out);
    out.extend_from_slice(format!(",\"rows_read\":{rows_read}}}\n").as_bytes());
}

pub fn write_fill_done(end: Position, out: &mut Vec<u8>) {
    let end = end.to_hex();
    out.extend_from_slice(format!("{{\"fill\":\"done\",\"end\":\"{end}\"}}\n").as_bytes());
}

fn name_field(name: &str, v: &str, out: &mut Vec<u8>) {
    string(name, out);
    out.push(b':');
    string(v, out);
}

/// `items` as a JSON array, each written by `item`.
fn array<T>(items: &[T], out: &mut Vec<u8>, item: impl Fn(&T, &mut Vec<u8>)) {
    out.push(b'[');
    for (i, value) in items.iter().enumerate() {
        if i > 0 {
            out.push(b',');
        }
        item(value, out);
    }
    out.push(b']');
}

fn recorded_table(table: &RecordedTable, out: &mut Vec<u8>) {
    out.push(b'{');
    name_field("table", &table.table, out);
    out.extend_from_slice(format!(",\"id\":{},\"key\":", table.id).as_bytes());
    array(&table.key, out, |name, out| string(name, out));
    out.extend_from_slice(b",\"columns\":");
    out.extend_from_slice(columns_to_json(&table.columns).as_bytes());
    out.push(b'}');
}

fn recorded_model(model: &RecordedModel, out: &mut Vec<u8>) {
    out.push(b'{');
    name_field("model", &model.name, out);
    out.push(b',');
    name_field("table", &model.table, out);
    out.push(b',');
    name_field("sql", &model.sql, out);
    out.push(b'}');
}

pub fn write_header(pairing: PairingId, names: &StreamNames, plan: &Plan, out: &mut Vec<u8>) {
    out.extend_from_slice(b"{\"slip_stream\":\"changes\",\"version\":4,");
    name_field("pairing", &pairing.to_hex(), out);
    for (name, v) in &names.0 {
        out.push(b',');
        name_field(name, v, out);
    }
    out.extend_from_slice(b",\"tables\":");
    array(&plan.recorded_tables(), out, recorded_table);
    out.extend_from_slice(b",\"models\":");
    array(&plan.recorded_models(), out, recorded_model);
    out.extend_from_slice(b"}\n");
}

/// Reads an entry of the header's `tables`.
fn table_from_json(value: &Value) -> Option<RecordedTable> {
    Some(RecordedTable {
        table: value.get("table")?.as_str()?.to_string(),
        id: value.get("id")?.as_i64()?,
        key: key_from_json(value.get("key")?)?,
        columns: columns_from_json(value.get("columns")?)?,
    })
}

/// Reads an entry of the header's `models`.
fn model_from_json(value: &Value) -> Option<RecordedModel> {
    let text = |name| Some(value.get(name)?.as_str()?.to_string());
    Some(RecordedModel {
        name: text("model")?,
        table: text("table")?,
        sql: text("sql")?,
    })
}

/// The members of a JSON object in file order, which `serde_json::Map` does not
/// keep. `None` unless `line` is one valid JSON object.
fn members(line: &[u8]) -> Option<Vec<(String, Value)>> {
    // Validates the whole line first, so the scan below can trust the syntax.
    if !matches!(
        serde_json::from_slice::<Value>(line).ok()?,
        Value::Object(_)
    ) {
        return None;
    }
    fn skip(rest: &[u8], past: &[u8]) -> usize {
        rest.iter()
            .position(|b| !b.is_ascii_whitespace() && !past.contains(b))
            .unwrap_or(rest.len())
    }
    fn next(rest: &[u8]) -> Option<(Value, usize)> {
        let mut it = serde_json::Deserializer::from_slice(rest).into_iter::<Value>();
        let v = it.next()?.ok()?;
        Some((v, it.byte_offset()))
    }
    let mut rest = &line[skip(line, b"{")..];
    let mut out = Vec::new();
    while rest.first() == Some(&b'"') {
        let (Value::String(key), n) = next(rest)? else {
            return None;
        };
        rest = &rest[n..];
        rest = &rest[skip(rest, b":")..];
        let (v, n) = next(rest)?;
        rest = &rest[n..];
        rest = &rest[skip(rest, b",")..];
        out.push((key, v));
    }
    Some(out)
}

/// Reads a header of any version, the earlier ones for their names.
pub fn parse_header(line: &[u8]) -> Option<Header> {
    let members = members(line)?;
    let mut marker = false;
    let mut version = None;
    let mut pairing = None;
    let mut names = Vec::new();
    let mut tables: Option<Vec<RecordedTable>> = None;
    let mut models: Option<Vec<RecordedModel>> = None;
    for (key, v) in members {
        match (key.as_str(), v) {
            ("slip_stream", Value::String(s)) => marker = s == "changes",
            ("version", v) => version = v.as_u64().filter(|v| (1..=4).contains(v)),
            ("pairing", Value::String(s)) => pairing = Some(PairingId::from_hex(&s)?),
            ("tables", Value::Array(entries)) => {
                tables = entries.iter().map(table_from_json).collect();
            }
            ("models", Value::Array(entries)) => {
                models = entries.iter().map(model_from_json).collect();
            }
            // Only the earlier versions have it.
            ("slot_start", _) => {}
            (_, Value::String(s)) => names.push((key, s)),
            _ => {}
        }
    }
    if !marker {
        return None;
    }
    let made = match version? {
        4 => Made::Now {
            pairing: pairing?,
            tables: tables?,
            models: models?,
        },
        earlier => Made::Earlier(earlier as u32),
    };
    Some(Header {
        names: StreamNames(names),
        made,
    })
}

pub fn parse_line(line: &[u8]) -> Option<Line> {
    let Value::Object(map) = serde_json::from_slice(line).ok()? else {
        return None;
    };
    let position = |key: &str| Position::from_hex(map.get(key)?.as_str()?);
    if map.contains_key("commit") {
        return position("commit").map(Line::Commit);
    }
    if map.contains_key("progress") {
        return position("progress").map(Line::Progress);
    }
    if let Some(fill) = map.get("fill") {
        let table = || Some(map.get("table")?.as_str()?.to_string());
        let rows_read = || map.get("rows_read")?.as_u64();
        return match fill.as_str()? {
            "rows" => Some(Line::FillRows {
                table: table()?,
                after: map.get("after")?.clone(),
                rows_read: rows_read()?,
                table_rows: map.get("table_rows")?.as_u64()?,
            }),
            "table" => Some(Line::Table {
                table: table()?,
                rows_read: rows_read()?,
            }),
            "done" => position("end").map(Line::FillDone),
            _ => None,
        };
    }
    (map.get("model")?.is_string() && map.get("op")?.is_string()).then_some(Line::Change)
}

/// UTC, microsecond precision, from Unix microseconds (days-to-civil).
pub fn rfc3339_micros(t: SystemTime) -> String {
    let micros: i128 = match t.duration_since(UNIX_EPOCH) {
        Ok(d) => d.as_micros() as i128,
        Err(e) => -(e.duration().as_micros() as i128),
    };
    let secs = micros.div_euclid(1_000_000);
    let frac = micros.rem_euclid(1_000_000);
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    // Howard Hinnant's civil_from_days.
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i128::from(month <= 2);
    format!(
        "{year:04}-{month:02}-{day:02}T{:02}:{:02}:{:02}.{frac:06}Z",
        rem / 3_600,
        rem % 3_600 / 60,
        rem % 60
    )
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::{Duration, UNIX_EPOCH};

    use serde_json::json;

    use super::*;
    use crate::change::{ChangeBatchBuilder, ColumnSpec, Op, ValueKind, ValueRef};
    use crate::config::TableName;
    use crate::model::{RecordedColumn, plan_over};
    use crate::source::TableShape;

    fn table() -> TableName {
        TableName::parse("public.orders").unwrap()
    }

    fn spec(name: &str, kind: ValueKind) -> ColumnSpec {
        ColumnSpec {
            name: name.to_string(),
            kind,
            size: None,
            source_type: None,
        }
    }

    /// One model, `sql`, over public.orders, which has `id` and `note`.
    fn plan(sql: &str) -> Arc<Plan> {
        let shape = TableShape {
            table: table(),
            columns: vec![spec("id", ValueKind::Int64), spec("note", ValueKind::Text)],
            key: vec![0],
        };
        plan_over(vec![shape], &[("paid_orders", sql)])
    }

    fn names(names: &[(&str, &str)]) -> StreamNames {
        let names = names.iter();
        let names = names.map(|(name, value)| (name.to_string(), value.to_string()));
        StreamNames(names.collect())
    }

    /// 000102030405060708090a0b0c0d0e0f
    fn pairing() -> PairingId {
        PairingId::from_bytes(std::array::from_fn(|i| i as u8))
    }

    fn text(f: impl FnOnce(&mut Vec<u8>)) -> String {
        let mut out = Vec::new();
        f(&mut out);
        String::from_utf8(out).unwrap()
    }

    #[test]
    fn upserts_deletes_and_truncates_match_the_spec() {
        let cols = [
            spec("id", ValueKind::Int64),
            spec("customer_id", ValueKind::Int32),
            spec("total", ValueKind::Text),
            spec("note", ValueKind::Text),
        ];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(
            Op::Upsert,
            &[
                ValueRef::Int(42),
                ValueRef::Int(7),
                ValueRef::Text("129.50"),
                ValueRef::Null,
            ],
        );
        b.push(
            Op::Delete,
            &[
                ValueRef::Int(17),
                ValueRef::Null,
                ValueRef::Null,
                ValueRef::Null,
            ],
        );
        // An insert is written as an upsert.
        b.push(
            Op::Insert,
            &[
                ValueRef::Int(42),
                ValueRef::Int(7),
                ValueRef::Text("129.50"),
                ValueRef::Null,
            ],
        );
        let batch = b.finish(&table());
        assert_eq!(
            text(|o| write_change("paid_orders", &batch, 2, o)),
            text(|o| write_change("paid_orders", &batch, 0, o))
        );
        assert_eq!(
            text(|o| write_change("paid_orders", &batch, 0, o)),
            "{\"model\":\"paid_orders\",\"op\":\"upsert\",\"key\":{\"id\":42},\"row\":{\"id\":42,\"customer_id\":7,\"total\":\"129.50\",\"note\":null}}\n"
        );
        assert_eq!(
            text(|o| write_change("paid_orders", &batch, 1, o)),
            "{\"model\":\"paid_orders\",\"op\":\"delete\",\"key\":{\"id\":17}}\n"
        );
        assert_eq!(
            text(|o| write_truncate("paid_orders", o)),
            "{\"model\":\"paid_orders\",\"op\":\"truncate\"}\n"
        );
        for line in [
            text(|o| write_change("paid_orders", &batch, 0, o)),
            text(|o| write_change("paid_orders", &batch, 1, o)),
            text(|o| write_truncate("paid_orders", o)),
        ] {
            assert_eq!(parse_line(line.as_bytes()), Some(Line::Change), "{line}");
        }
    }

    #[test]
    fn markers_and_the_header_match_the_spec() {
        let at = UNIX_EPOCH + Duration::from_micros(1_796_824_991_204_517);
        assert_eq!(
            text(|o| write_commit(Position(0x16B3748), at, o)),
            "{\"commit\":\"000000000000000000000000016b3748\",\"committed_at\":\"2026-12-09T14:03:11.204517Z\"}\n"
        );
        assert_eq!(
            text(|o| write_progress(Position(0x16C0000), o)),
            "{\"progress\":\"000000000000000000000000016c0000\"}\n"
        );
        let names = names(&[
            ("system_id", "7381234567890123456"),
            ("database", "app"),
            ("slot", "slip_stream_app"),
        ]);
        let plan = plan("select id from orders");
        let line = text(|o| write_header(pairing(), &names, &plan, o));
        assert_eq!(
            line,
            "{\"slip_stream\":\"changes\",\"version\":4,\"pairing\":\"000102030405060708090a0b0c0d0e0f\",\"system_id\":\"7381234567890123456\",\"database\":\"app\",\"slot\":\"slip_stream_app\",\"tables\":[{\"table\":\"public.orders\",\"id\":1,\"key\":[\"id\"],\"columns\":[{\"name\":\"id\",\"type\":\"bigint\",\"id\":1}]}],\"models\":[{\"model\":\"paid_orders\",\"table\":\"public.orders\",\"sql\":\"select id from orders\"}]}\n"
        );
        let tables = plan.recorded_tables();
        assert_eq!(
            tables[0].columns,
            [RecordedColumn {
                name: "id".into(),
                source_type: "bigint".into(),
                id: 1,
            }]
        );
        let made = Made::Now {
            pairing: pairing(),
            tables,
            models: plan.recorded_models(),
        };
        assert_eq!(parse_header(line.as_bytes()), Some(Header { names, made }));
    }

    #[test]
    fn fill_lines_are_written_and_read_back() {
        let after = json!({"id": 3072});
        let line = text(|o| write_fill_rows("public.orders", &after, 4096, 3072, o));
        assert_eq!(
            line,
            "{\"fill\":\"rows\",\"table\":\"public.orders\",\"after\":{\"id\":3072},\"rows_read\":4096,\"table_rows\":3072}\n"
        );
        assert_eq!(
            parse_line(line.as_bytes()),
            Some(Line::FillRows {
                table: "public.orders".into(),
                after,
                rows_read: 4096,
                table_rows: 3072
            })
        );

        // A name that SQL quotes is quoted in the JSON string too.
        let line = text(|o| write_fill_table("public.\"Order Lines\"", 4000, o));
        assert_eq!(
            line,
            "{\"fill\":\"table\",\"table\":\"public.\\\"Order Lines\\\"\",\"rows_read\":4000}\n"
        );
        assert_eq!(
            parse_line(line.as_bytes()),
            Some(Line::Table {
                table: "public.\"Order Lines\"".into(),
                rows_read: 4000
            })
        );

        let line = text(|o| write_fill_done(Position(0x16C4000), o));
        assert_eq!(
            line,
            "{\"fill\":\"done\",\"end\":\"000000000000000000000000016c4000\"}\n"
        );
        assert_eq!(
            parse_line(line.as_bytes()),
            Some(Line::FillDone(Position(0x16C4000)))
        );

        for other in [
            &b"{\"fill\":\"other\"}"[..],
            b"{\"fill\":5}",
            b"{\"fill\":\"rows\",\"table\":\"t\",\"after\":{\"id\":1},\"table_rows\":1}",
            b"{\"fill\":\"rows\",\"table\":\"t\",\"after\":{\"id\":1},\"rows_read\":1}",
            b"{\"fill\":\"rows\",\"table\":\"t\",\"rows_read\":1,\"table_rows\":1}",
            b"{\"fill\":\"rows\",\"after\":{\"id\":1},\"rows_read\":1,\"table_rows\":1}",
            b"{\"fill\":\"table\",\"rows_read\":1}",
            b"{\"fill\":\"table\",\"table\":\"t\"}",
            b"{\"fill\":\"done\"}",
            b"{\"fill\":\"done\",\"end\":\"0/16C4000\"}",
            // a fill marker is never a change, whatever else it says
            b"{\"fill\":\"other\",\"model\":\"m\",\"op\":\"truncate\"}",
        ] {
            let shown = String::from_utf8_lossy(other);
            assert_eq!(parse_line(other), None, "{shown}");
        }
    }

    #[test]
    fn headers_of_every_version_parse_and_no_other() {
        // As each slip-stream wrote them.
        let names_of = |line: &str| parse_header(line.as_bytes()).unwrap();
        for version in [1, 2] {
            let line = format!(
                "{{\"slip_stream\":\"changes\",\"version\":{version},\"system_id\":\"7555\",\"timeline\":1,\"database\":\"app\",\"table\":\"public.orders\",\"slot\":\"a\",\"slot_start\":\"0/5\"}}"
            );
            let header = Header {
                names: names(&[
                    ("system_id", "7555"),
                    ("database", "app"),
                    ("table", "public.orders"),
                    ("slot", "a"),
                ]),
                made: Made::Earlier(version),
            };
            assert_eq!(names_of(&line), header);
        }
        let line = "{\"slip_stream\":\"changes\",\"version\":3,\"system_id\":\"7555\",\"timeline\":1,\"database\":\"app\",\"slot\":\"a\",\"slot_start\":\"0/5\",\"tables\":[{\"table\":\"public.orders\",\"id\":1,\"key\":[\"id\"],\"columns\":[]}],\"models\":[{\"model\":\"m\",\"table\":\"public.orders\",\"sql\":\"select id from orders\"}]}";
        let header = Header {
            names: names(&[("system_id", "7555"), ("database", "app"), ("slot", "a")]),
            made: Made::Earlier(3),
        };
        assert_eq!(names_of(line), header);

        let parses = |version: &str, records: &str| {
            let line = format!("{{\"slip_stream\":\"changes\",\"version\":{version}{records}}}");
            parse_header(line.as_bytes()).is_some()
        };
        let whole = format!(
            ",\"pairing\":\"{}\",\"tables\":[],\"models\":[]",
            pairing().to_hex()
        );
        assert!(parses("4", &whole));
        for other in ["0", "5", "-1", "1.5", "\"4\"", "null", "4294967300"] {
            assert!(!parses(other, &whole), "{other}");
        }
        // Version 4 has the three, each entry whole.
        for (part, instead) in [
            ("\"pairing\"", "\"other\""),
            ("000102", "0X0102"),
            ("\"tables\"", "\"other\""),
            ("\"models\"", "\"other\""),
            ("\"tables\":[]", "\"tables\":{}"),
            (
                "\"tables\":[]",
                "\"tables\":[{\"table\":\"public.a\",\"key\":[\"id\"],\"columns\":[]}]",
            ),
            (
                "\"models\":[]",
                "\"models\":[{\"model\":\"m\",\"table\":\"public.a\"}]",
            ),
        ] {
            let records = whole.replace(part, instead);
            assert_ne!(records, whole);
            assert!(!parses("4", &records), "{records}");
        }
    }

    #[test]
    fn special_characters_stay_on_one_valid_line() {
        let name = "we\"ird\nname";
        let value = "line1\nline2 \"q\" \\ é 😀";
        let cols = [spec("id", ValueKind::Int64), spec(name, ValueKind::Text)];
        let mut b = ChangeBatchBuilder::new(&cols, &[0]);
        b.push(Op::Upsert, &[ValueRef::Int(1), ValueRef::Text(value)]);
        let batch = b.finish(&table());
        let line = text(|o| write_change(name, &batch, 0, o));
        assert_eq!(line.matches('\n').count(), 1);
        assert!(line.ends_with('\n'));
        let parsed: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(parsed["model"], name);
        assert_eq!(parsed["row"][name], value);
        assert_eq!(parse_line(line.as_bytes()), Some(Line::Change));

        let names = names(&[("system_id", "1"), ("database", name)]);
        // A model's SQL with quotes and line breaks, on the header's one line.
        let sql = "select id,\n  note as \"Say \"\"hi\"\"\" -- it's a \\ note\r\nfrom orders\n";
        let plan = plan(sql);
        let header = text(|o| write_header(pairing(), &names, &plan, o));
        assert_eq!(header.matches('\n').count(), 1);
        assert!(!header.contains('\r'), "{header}");
        let parsed = parse_header(header.as_bytes()).unwrap();
        assert_eq!(parsed.names, names);
        let Made::Now { models, .. } = parsed.made else {
            panic!("{parsed:?}");
        };
        assert_eq!(models[0].sql, sql);
    }

    #[test]
    fn parse_line_classifies_and_rejects() {
        assert_eq!(
            parse_line(b"{\"model\":\"paid_orders\",\"op\":\"truncate\"}\n"),
            Some(Line::Change)
        );
        assert_eq!(
            parse_line(
                b"{\"commit\":\"000000000000000000000000016b3748\",\"committed_at\":\"2026-12-09T14:03:11.204517Z\"}\n"
            ),
            Some(Line::Commit(Position(0x16B3748)))
        );
        assert_eq!(
            parse_line(b"{\"progress\":\"000000000000000000000000016c0000\"}"),
            Some(Line::Progress(Position(0x16C0000)))
        );
        assert_eq!(parse_line(b"\0\0\0"), None);
        assert_eq!(parse_line(b"{\"commit\":"), None);
        assert_eq!(parse_line(b"{}"), None);
        assert_eq!(parse_line(b"{\"commit\":\"nope\"}"), None);
        assert_eq!(parse_line(b"{\"commit\":\"0/16B3748\"}"), None);
        assert_eq!(parse_line(b"{\"commit\":5}"), None);
        assert_eq!(parse_line(b"{\"model\":\"m\"}"), None);
        assert_eq!(parse_line(b"{\"table\":\"t\",\"op\":\"truncate\"}"), None);
        assert_eq!(parse_line(b"[1]"), None);
        assert_eq!(parse_line(&[0xff, 0xfe, b'{']), None);
        assert_eq!(parse_header(&[0xff, 0xfe]), None);
        assert_eq!(
            parse_header(b"{\"slip_stream\":\"changes\",\"version\":4}"),
            None
        );
        assert_eq!(parse_header(b"{\"slip_stream\":\"changes\""), None);
    }

    #[test]
    fn rfc3339_handles_epoch_leap_days_and_micros() {
        let at = |us: u64| UNIX_EPOCH + Duration::from_micros(us);
        assert_eq!(rfc3339_micros(at(0)), "1970-01-01T00:00:00.000000Z");
        assert_eq!(
            rfc3339_micros(at(951_782_400_000_000)),
            "2000-02-29T00:00:00.000000Z"
        );
        assert_eq!(
            rfc3339_micros(at(4_102_444_799_999_999)),
            "2099-12-31T23:59:59.999999Z"
        );
    }
}
