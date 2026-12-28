//! End-to-end runs of the binary, streaming from a throwaway Postgres into a
//! change file. Each test has its own table, publication, and slot (created
//! last) on the shared server, and drops its slot at the end.

mod support;

use std::fs;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::process::Output;
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use slip_stream::engine::Timings;
use slip_stream::position::Position;
use slip_stream::run::run_pipeline;
use support::copy::source_rows;
use support::pg::PgServer;
use support::stream::{
    HeldReads, Slot, StreamFixture, Writer, confirmed_flush_lsn, replay, wait_confirmed, wait_for,
    wait_slot_inactive,
};
use support::*;

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

fn sql(server: &PgServer, text: &str) {
    server.admin().batch_execute(text).unwrap();
}

/// Runs `setup`, which creates table `name`, then publication `name` for
/// it, then slot `name`; returns the slot and a fixture for all three.
fn table(server: &PgServer, name: &str, setup: &str) -> (Slot, StreamFixture) {
    sql(server, setup);
    sql(
        server,
        &format!("create publication {name} for table {name}"),
    );
    let slot = Slot::logical(server, name);
    (slot, StreamFixture::new(server, name, name, name))
}

/// Asserts exit code 0, no error, and no secrets; returns stderr.
fn clean_exit(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
    stderr
}

/// Asserts exit code 1 and no secrets; returns stderr.
fn failed(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    stderr
}

fn is_commit(line: &Value) -> bool {
    line.get("commit").is_some()
}

fn commits(lines: &[Value]) -> usize {
    lines.iter().filter(|line| is_commit(line)).count()
}

/// Where the fill ended, once it has.
fn fill_end(lines: &[Value]) -> Option<Position> {
    let done = lines.iter().find(|line| line["fill"] == "done")?;
    Some(done["end"].as_str().unwrap().parse().unwrap())
}

fn is_filled(lines: &[Value]) -> bool {
    fill_end(lines).is_some()
}

/// The lines after the fill's.
fn streamed(lines: &[Value]) -> &[Value] {
    let done = lines.iter().position(|line| line["fill"] == "done");
    &lines[done.expect("the fill is done") + 1..]
}

/// The position of the last commit or progress marker in the file. Until the
/// stream has passed the fill's end, a progress marker can come at any time,
/// so only the file of a run that has stopped has a last one.
fn last_in_file(f: &StreamFixture) -> Position {
    let text = fs::read_to_string(f.changes_path()).unwrap();
    let lines: Vec<Value> = text
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    last_marker(&lines)
}

/// The position of the last commit or progress marker among `lines`.
fn last_marker(lines: &[Value]) -> Position {
    lines
        .iter()
        .rev()
        .find_map(|line| line.get("commit").or_else(|| line.get("progress")))
        .expect("a marker")
        .as_str()
        .unwrap()
        .parse()
        .unwrap()
}

/// Whether `text` is a UTC time with microseconds, like
/// `2026-12-09T14:03:11.204517Z`.
fn is_utc_micros(text: &str) -> bool {
    let bytes = text.as_bytes();
    bytes.len() == 27
        && bytes.iter().enumerate().all(|(i, &b)| match i {
            4 | 7 => b == b'-',
            10 => b == b'T',
            13 | 16 => b == b':',
            19 => b == b'.',
            26 => b == b'Z',
            _ => b.is_ascii_digit(),
        })
}

/// The file's header line.
fn header_line(f: &StreamFixture) -> String {
    let text = fs::read_to_string(f.changes_path()).unwrap();
    text.lines().next().unwrap().to_string()
}

/// The file's lines after the header, as written, with each commit marker
/// replaced by `commit` once its form is checked. Marker positions must
/// strictly increase. Progress markers must sit between transactions, and
/// fill markers before every other marker. Both are left out: how many a run
/// writes depends on timing.
fn lines(f: &StreamFixture) -> Vec<String> {
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(text.ends_with('\n'), "an unfinished last line: {text}");
    let mut out = Vec::new();
    let mut last: Option<Position> = None;
    let mut between = true;
    let mut marker = |value: &Value, key: &str| {
        let position: Position = value[key].as_str().unwrap().parse().unwrap();
        assert!(
            last.is_none_or(|last| position > last),
            "marker {position} is not past the one before it: {text}"
        );
        last = Some(position);
    };
    let mut filling = true;
    for line in text.lines().skip(1) {
        let value: Value = serde_json::from_str(line).unwrap();
        if value.get("fill").is_some() {
            assert!(filling, "a fill marker after the stream began: {text}");
            between = true;
        } else if is_commit(&value) {
            filling = false;
            marker(&value, "commit");
            let at = value["committed_at"].as_str().unwrap();
            assert!(is_utc_micros(at), "{line}");
            assert_eq!(value.as_object().unwrap().len(), 2, "{line}");
            out.push("commit".to_string());
            between = true;
        } else if value.get("progress").is_some() {
            assert!(between, "a progress marker inside a transaction: {text}");
            filling = false;
            marker(&value, "progress");
            assert_eq!(value.as_object().unwrap().len(), 1, "{line}");
        } else {
            out.push(line.to_string());
            between = false;
        }
    }
    out
}

/// The header's `tables` and `models` for one whole table keyed by `id`, given
/// as `schema.table`.
fn records(server: &PgServer, table: &str) -> (String, String) {
    let (schema, name) = table.split_once('.').expect("schema.table");
    let columns = server
        .admin()
        .query(
            "select c.oid::bigint, a.attname::text, \
             pg_catalog.format_type(a.atttypid, a.atttypmod), a.attnum::bigint \
             from pg_catalog.pg_class c \
             join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             join pg_catalog.pg_attribute a on a.attrelid = c.oid \
             where n.nspname = $1 and c.relname = $2 and a.attnum > 0 and not a.attisdropped \
             order by a.attnum",
            &[&schema, &name],
        )
        .unwrap();
    let oid: i64 = columns[0].get(0);
    let columns: Vec<String> = columns
        .iter()
        .map(|column| {
            format!(
                "{{\"name\":{},\"type\":{},\"id\":{}}}",
                json!(column.get::<_, String>(1)),
                json!(column.get::<_, String>(2)),
                column.get::<_, i64>(3)
            )
        })
        .collect();
    let table = format!(
        "{{\"table\":\"{table}\",\"id\":{oid},\"key\":[\"id\"],\"columns\":[{}]}}",
        columns.join(",")
    );
    let model = format!(
        "{{\"model\":\"{name}\",\"table\":\"{schema}.{name}\",\"sql\":\"select * from {schema}.{name}\"}}"
    );
    (table, model)
}

/// A header slip-stream would write for `table` and `slot` on `server`.
fn header(
    server: &PgServer,
    table: &str,
    slot: &str,
    timeline: u32,
    slot_start: Position,
) -> String {
    let (tables, models) = records(server, table);
    format!(
        "{{\"slip_stream\":\"changes\",\"version\":3,\"system_id\":\"{}\",\"timeline\":{timeline},\"database\":\"slip\",\"slot\":\"{slot}\",\"slot_start\":\"{slot_start}\",\"tables\":[{tables}],\"models\":[{models}]}}\n",
        server.system_id()
    )
}

fn server_version(server: &PgServer) -> String {
    server
        .admin()
        .query_one("show server_version", &[])
        .unwrap()
        .get(0)
}

#[test]
fn each_kind_of_change_reaches_the_file() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_kinds",
        // no column for large values, so the default replica identity will do
        "create table e2e_kinds (id bigint primary key, n int)",
    );
    let slot_start = confirmed_flush_lsn(server, "e2e_kinds");
    for statement in [
        "insert into e2e_kinds values (1, 10)",
        "update e2e_kinds set n = 11 where id = 1",
        "update e2e_kinds set id = 2 where id = 1",
        "delete from e2e_kinds where id = 2",
        "insert into e2e_kinds values (3, null)",
        "truncate e2e_kinds",
    ] {
        sql(server, statement);
    }

    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 6, TIMEOUT);
    let out = running.stop();
    let stderr = clean_exit(&out);

    // the table is empty by the start, so the fill copies nothing
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_kinds","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            "commit",
            r#"{"model":"e2e_kinds","op":"upsert","key":{"id":1},"row":{"id":1,"n":11}}"#,
            "commit",
            r#"{"model":"e2e_kinds","op":"delete","key":{"id":1}}"#,
            r#"{"model":"e2e_kinds","op":"upsert","key":{"id":2},"row":{"id":2,"n":11}}"#,
            "commit",
            r#"{"model":"e2e_kinds","op":"delete","key":{"id":2}}"#,
            "commit",
            r#"{"model":"e2e_kinds","op":"upsert","key":{"id":3},"row":{"id":3,"n":null}}"#,
            "commit",
            r#"{"model":"e2e_kinds","op":"truncate"}"#,
            "commit",
        ]
    );
    assert_eq!(
        format!("{}\n", header_line(&f)),
        header(server, "public.e2e_kinds", "e2e_kinds", 1, slot_start)
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&format!("loaded {}\n", f.config_path().display())),
        "{stdout}"
    );
    // what depends on the shared server's other tests and on timing
    let stderr: Vec<String> = stderr
        .lines()
        .map(|line| {
            for (start, end) in [
                ("info: the slot holds ", " of WAL; "),
                ("info: copied 0 rows in ", " s; "),
            ] {
                let rest = line.strip_prefix(start);
                if let Some((_, rest)) = rest.and_then(|rest| rest.split_once(end)) {
                    return format!("{start}..{end}{rest}");
                }
            }
            line.to_string()
        })
        .collect();
    assert_eq!(
        stderr,
        [
            format!(
                "info: connected to postgres@127.0.0.1:{}/slip (Postgres {})",
                server.port,
                server_version(server)
            ),
            "info: source checks passed for public.e2e_kinds, publication e2e_kinds, slot e2e_kinds".to_string(),
            format!("info: starting at the source's confirmed position {slot_start}"),
            "info: copying the rows of public.e2e_kinds, table 1 of 1: its row count is unknown until it is analyzed".to_string(),
            "info: the slot holds .. of WAL; max_slot_wal_keep_size is -1, so the source keeps the slot's WAL on its disk until the catch-up passes it, and its free disk space is the limit".to_string(),
            format!(
                "info: copied 0 rows in .. s; the fill ended at {}",
                fill_end(&found).unwrap()
            ),
            format!("info: stopped cleanly at {}", last_in_file(&f)),
        ]
    );
}

#[test]
fn typed_and_text_values_are_written_as_specified() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_types",
        "create table e2e_types (id bigint primary key, s smallint, i int, b boolean,
             n numeric, ts timestamptz, j jsonb, by bytea, t text);
         alter table e2e_types replica identity full;",
    );
    let text = "line1\nline2 \"q\" \\ é 😀";
    server
        .admin()
        .execute(
            r#"insert into e2e_types values ($1, -32768, 2147483647, true, 12.50,
                   '2026-01-02 03:04:05.123456+00', '{"a": [1, "x"]}', '\x0102', $2)"#,
            &[&i64::MAX, &text],
        )
        .unwrap();
    sql(
        server,
        "insert into e2e_types values (-9223372036854775808, 0, -1, false, -0.001, null, 'null', '\\x', '')",
    );
    sql(server, "insert into e2e_types (id) values (0)");

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 3, TIMEOUT);
    clean_exit(&running.stop());

    let first = r#"{"model":"e2e_types","op":"upsert","key":{"id":9223372036854775807},"row":{"id":9223372036854775807,"s":-32768,"i":2147483647,"b":true,"n":"12.50","ts":"2026-01-02 03:04:05.123456+00","j":"{\"a\": [1, \"x\"]}","by":"\\x0102","t":"line1\nline2 \"q\" \\ é 😀"}}"#;
    let second = r#"{"model":"e2e_types","op":"upsert","key":{"id":-9223372036854775808},"row":{"id":-9223372036854775808,"s":0,"i":-1,"b":false,"n":"-0.001","ts":null,"j":"null","by":"\\x","t":""}}"#;
    let third = r#"{"model":"e2e_types","op":"upsert","key":{"id":0},"row":{"id":0,"s":null,"i":null,"b":null,"n":null,"ts":null,"j":null,"by":null,"t":null}}"#;
    // the fill copies them in key order, and the stream brings the inserts:
    // both write a value the same way
    assert_eq!(
        lines(&f),
        [
            second, third, first, first, "commit", second, "commit", third, "commit",
        ]
    );
    // the text comes back exactly
    let first: Value = serde_json::from_str(first).unwrap();
    assert_eq!(first["row"]["t"], text);
}

#[test]
fn unchanged_large_values_are_filled_from_the_old_row() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_toast",
        "create table e2e_toast (id bigint primary key, n int, big text);
         alter table e2e_toast replica identity full;
         alter table e2e_toast alter column big set storage external;",
    );
    sql(
        server,
        "insert into e2e_toast values (1, 1, repeat('x', 5000))",
    );
    // leaves the large value out of the new row
    sql(server, "update e2e_toast set n = 2 where id = 1");

    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    clean_exit(&running.stop());

    let big = "x".repeat(5000);
    let updated = json!({"model": "e2e_toast", "op": "upsert", "key": {"id": 1},
                         "row": {"id": 1, "n": 2, "big": big}});
    // the fill's row, then the insert and the update
    assert_eq!(found[0], updated);
    assert_eq!(streamed(&found)[2], updated);
    assert_eq!(lines(&f).len(), 5);
}

#[test]
fn interleaved_transactions_arrive_in_commit_order() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_interleaved",
        "create table e2e_interleaved (id bigint primary key)",
    );
    let mut a = server.admin();
    let mut a = a.transaction().unwrap();
    a.execute("insert into e2e_interleaved values (1)", &[])
        .unwrap();
    sql(server, "insert into e2e_interleaved values (2)");
    a.commit().unwrap();

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
            // the fill, in key order
            r#"{"model":"e2e_interleaved","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            r#"{"model":"e2e_interleaved","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
            // the stream, in commit order
            r#"{"model":"e2e_interleaved","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
            "commit",
            r#"{"model":"e2e_interleaved","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            "commit",
        ]
    );
}

#[test]
fn rolled_back_and_other_tables_never_appear() {
    let server = PgServer::shared();
    sql(
        server,
        "create table e2e_rollback (id bigint primary key);
         create table e2e_rollback_other (id bigint primary key);
         create publication e2e_rollback for table e2e_rollback, e2e_rollback_other;",
    );
    let _slot = Slot::logical(server, "e2e_rollback");
    let f = StreamFixture::new(server, "e2e_rollback", "e2e_rollback", "e2e_rollback");
    let mut admin = server.admin();
    let mut rolled_back = admin.transaction().unwrap();
    rolled_back
        .execute("insert into e2e_rollback values (1)", &[])
        .unwrap();
    rolled_back.rollback().unwrap();
    sql(
        server,
        "insert into e2e_rollback_other values (1);
         update e2e_rollback_other set id = 2;
         delete from e2e_rollback_other;
         truncate e2e_rollback_other;",
    );
    // The one change to the table, after all of that: when it is in the
    // file, everything before it has been read.
    sql(server, "insert into e2e_rollback values (3)");

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_rollback","op":"upsert","key":{"id":3},"row":{"id":3}}"#,
            r#"{"model":"e2e_rollback","op":"upsert","key":{"id":3},"row":{"id":3}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_large_transaction_streams_in_batches() {
    const ROWS: i64 = 50_000;
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_large",
        "create table e2e_large (id bigint primary key, note text);
         alter table e2e_large replica identity full;",
    );
    sql(
        server,
        &format!("insert into e2e_large select g, 'row ' || g from generate_series(1, {ROWS}) g"),
    );

    let running = f.spawn();
    let found = wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());

    // every row twice: from the fill, then from the transaction
    let rows: Vec<&Value> = found
        .iter()
        .filter(|line| line.get("op").is_some())
        .collect();
    assert_eq!(rows.len() as i64, 2 * ROWS);
    assert_eq!(
        *rows[0],
        json!({"model": "e2e_large", "op": "upsert", "key": {"id": 1},
               "row": {"id": 1, "note": "row 1"}})
    );
    for (i, line) in rows.iter().enumerate() {
        let id = i as i64 % ROWS + 1;
        assert!(
            line["op"] == "upsert" && line["key"]["id"] == id && line["row"]["id"] == id,
            "line {} is {line}",
            i + 1
        );
    }
    assert_eq!(lines(&f).len() as i64, 2 * ROWS + 1);
}

#[test]
fn a_stop_and_restart_resume_without_duplicates() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_restart",
        "create table e2e_restart (id bigint primary key)",
    );
    for id in 1..=3 {
        sql(server, &format!("insert into e2e_restart values ({id})"));
    }
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 3, TIMEOUT);
    let stderr = clean_exit(&running.stop());
    let last = last_in_file(&f);
    let header = header_line(&f);
    assert!(
        stderr.ends_with(&format!("info: stopped cleanly at {last}\n")),
        "{stderr}"
    );
    assert_eq!(wait_confirmed(server, "e2e_restart", last), last);

    for id in 4..=5 {
        sql(server, &format!("insert into e2e_restart values ({id})"));
    }
    wait_slot_inactive(server, "e2e_restart");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 5, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(&format!("\ninfo: resuming after {last}\n")),
        "{stderr}"
    );
    let row = |id| {
        format!(
            r#"{{"model":"e2e_restart","op":"upsert","key":{{"id":{id}}},"row":{{"id":{id}}}}}"#
        )
    };
    // the rows the first start found, copied once, then every insert
    let expected: Vec<String> = (1..=3)
        .map(row)
        .chain((1..=5).flat_map(|id| [row(id), "commit".to_string()]))
        .collect();
    assert_eq!(lines(&f), expected);
    assert_eq!(header_line(&f), header);
}

#[test]
fn a_new_file_starts_at_the_slots_position() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_newfile",
        "create table e2e_newfile (id bigint primary key)",
    );
    sql(
        server,
        "insert into e2e_newfile values (1); insert into e2e_newfile values (2);",
    );
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());
    let last = last_in_file(&f);
    assert_eq!(wait_confirmed(server, "e2e_newfile", last), last);

    fs::rename(f.changes_path(), f.path("changes.old.jsonl")).unwrap();
    sql(server, "insert into e2e_newfile values (3)");
    sql(server, "insert into e2e_newfile values (4)");
    wait_slot_inactive(server, "e2e_newfile");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(&format!(
            "\ninfo: starting at the source's confirmed position {last}\n"
        )),
        "{stderr}"
    );
    let header: Value = serde_json::from_str(&header_line(&f)).unwrap();
    assert_eq!(header["slot_start"], last.to_string());
    assert_eq!(
        lines(&f),
        [
            // every row the table holds, then the changes since the slot's
            // position
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":3},"row":{"id":3}}"#,
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":4},"row":{"id":4}}"#,
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":3},"row":{"id":3}}"#,
            "commit",
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":4},"row":{"id":4}}"#,
            "commit",
        ]
    );
}

/// In this process, with a short quiet period.
#[test]
fn a_quiet_tables_slot_moves_forward() {
    let server = PgServer::shared();
    sql(
        server,
        "create table e2e_quiet_unpublished (id bigint generated always as identity)",
    );
    let (_slot, f) = table(
        server,
        "e2e_quiet",
        "create table e2e_quiet (id bigint primary key)",
    );
    sql(server, "insert into e2e_quiet values (1)");
    let pipeline = f.load().unwrap();
    let timings = Timings {
        flush_delay: Duration::from_millis(100),
        quiet: Duration::from_millis(200),
        confirm_every: Duration::from_secs(1),
        ..Timings::default()
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let (stop, stopped) = tokio::sync::oneshot::channel::<()>();
    let run = runtime.spawn(async move {
        let stop = async {
            let _ = stopped.await;
        };
        run_pipeline(&pipeline, timings, stop).await
    });

    // past the fill's end: until then, progress does not wait for the quiet
    // period
    let caught_up = |lines: &[Value]| {
        commits(lines) == 1 && fill_end(lines).is_some_and(|end| last_marker(lines) >= end)
    };
    let found = wait_for(&f, caught_up, TIMEOUT);
    let last = last_marker(&found);
    for _ in 0..3 {
        sql(server, "insert into e2e_quiet_unpublished default values");
    }
    wait_for(&f, |lines| last_marker(lines) > last, TIMEOUT);

    let deadline = Instant::now() + TIMEOUT;
    let confirmed = loop {
        let confirmed = confirmed_flush_lsn(server, "e2e_quiet");
        if confirmed > last || Instant::now() > deadline {
            break confirmed;
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    assert!(
        confirmed > last,
        "the slot stayed at {confirmed}, not past {last}"
    );
    // a position the file recorded
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(
        text.contains(&format!("{{\"progress\":\"{confirmed}\"}}\n")),
        "the slot confirmed {confirmed}, which is not a marker in:\n{text}"
    );

    let _ = stop.send(());
    let result = runtime.block_on(run).unwrap();
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_quiet","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            r#"{"model":"e2e_quiet","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_killed_walsender_exits_1_and_a_restart_resumes() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_killed",
        "create table e2e_killed (id bigint primary key)",
    );
    sql(server, "insert into e2e_killed values (1)");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    sql(
        server,
        "select pg_terminate_backend(active_pid) from pg_replication_slots where slot_name = 'e2e_killed' and active",
    );
    let stderr = failed(&running.wait(TIMEOUT));
    assert!(
        stderr.contains(&format!(
            "\nerror: lost the replication stream from postgres@127.0.0.1:{}/slip: ",
            server.port
        )),
        "{stderr}"
    );

    sql(server, "insert into e2e_killed values (2)");
    wait_slot_inactive(server, "e2e_killed");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    clean_exit(&running.stop());
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_killed","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            r#"{"model":"e2e_killed","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            "commit",
            r#"{"model":"e2e_killed","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_table_whose_name_needs_quoting_streams() {
    let server = PgServer::shared();
    sql(
        server,
        r#"create table "Order Lines" (id bigint primary key, n int);
           create publication e2e_quoted for table "Order Lines";"#,
    );
    let _slot = Slot::logical(server, "e2e_quoted");
    let f = StreamFixture::new(server, "public.Order Lines", "e2e_quoted", "e2e_quoted");
    sql(server, r#"insert into "Order Lines" values (1, 10)"#);

    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(
            "\ninfo: source checks passed for public.Order Lines, publication e2e_quoted, slot e2e_quoted\n"
        ),
        "{stderr}"
    );
    let header: Value = serde_json::from_str(&header_line(&f)).unwrap();
    // which table it is, only the records say
    assert_eq!(header.get("table"), None);
    // they quote a name that is not plain
    assert_eq!(header["tables"][0]["table"], r#"public."Order Lines""#);
    assert_eq!(header["models"][0]["model"], "changes");
    assert_eq!(header["models"][0]["table"], r#"public."Order Lines""#);
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"changes","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            r#"{"model":"changes","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            "commit",
        ]
    );
}

/// The model is `select *`, which has the new column from the next start on.
#[test]
fn a_new_column_is_ignored_while_running() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_newcol",
        "create table e2e_newcol (id bigint primary key, n int)",
    );
    sql(server, "insert into e2e_newcol values (1, 10)");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);

    sql(server, "alter table e2e_newcol add column extra text");
    sql(server, "insert into e2e_newcol values (2, 20, 'x')");
    sql(server, "update e2e_newcol set n = 11 where id = 1");
    wait_for(&f, |lines| commits(lines) == 3, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_newcol","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            r#"{"model":"e2e_newcol","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            "commit",
            r#"{"model":"e2e_newcol","op":"upsert","key":{"id":2},"row":{"id":2,"n":20}}"#,
            "commit",
            r#"{"model":"e2e_newcol","op":"upsert","key":{"id":1},"row":{"id":1,"n":11}}"#,
            "commit",
        ]
    );

    sql(server, "alter table e2e_newcol replica identity full");
    wait_slot_inactive(server, "e2e_newcol");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: public.e2e_newcol changed on the source since the copies were made: the models now read column `extra`, which is new. {path} may hold rows that no longer match. Start over with a new slot and a new change file: recreate slot e2e_newcol on the source, then move {path} aside.\n",
            path = f.changes_path().display()
        )),
        "{stderr}"
    );
}

#[test]
fn a_large_value_left_out_once_full_is_gone_is_r2() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_r2",
        "create table e2e_r2 (id bigint primary key, n int, big text);
         alter table e2e_r2 alter column big set storage external;
         alter table e2e_r2 replica identity full;",
    );
    let running = f.spawn();
    // past the startup checks, which would refuse the table without FULL, and
    // past the fill, which would copy the row as the update leaves it
    wait_for(&f, is_filled, TIMEOUT);

    sql(server, "alter table e2e_r2 replica identity default");
    sql(
        server,
        "insert into e2e_r2 values (1, 1, repeat('x', 5000))",
    );
    // leaves the large value out, and without FULL there is no old row
    sql(server, "update e2e_r2 set n = 2 where id = 1");
    let stderr = failed(&running.wait(TIMEOUT));

    assert!(
        stderr.contains("\nerror: public.e2e_r2: a change at "),
        "{stderr}"
    );
    assert!(
        stderr.ends_with(
            " left out the value of big, and slip-stream has no copy of it, so this change cannot be recovered. Set REPLICA IDENTITY FULL on public.e2e_r2, then start over with a new slot and a new change file.\n"
        ),
        "{stderr}"
    );
    // nothing of the failed change reached the file
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(!text.contains(r#""n":2"#), "{text}");
}

/// The replica identity moves off the key while running. Old rows then carry
/// `ref` and a NULL `id`, so the run stops before it writes any of them.
#[test]
fn a_replica_identity_changed_while_running_is_r4() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_r4",
        "create table e2e_r4 (id int primary key, ref int not null, n int);
         create unique index e2e_r4_ref on e2e_r4 (ref);",
    );
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    sql(server, "insert into e2e_r4 values (1, 1, 1)");
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);

    sql(
        server,
        "alter table e2e_r4 replica identity using index e2e_r4_ref",
    );
    sql(server, "update e2e_r4 set ref = 11, n = -5 where id = 1");
    let stderr = failed(&running.wait(TIMEOUT));

    assert!(
        stderr.ends_with(
            "\nerror: public.e2e_r4: key column id was dropped, renamed, given another type, or left out of the table's replica identity, and slot e2e_r4 holds changes from before and after that. slip-stream cannot follow a change of a table's key.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('e2e_r4');\n    SELECT pg_create_logical_replication_slot('e2e_r4', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.\n"
        ),
        "{stderr}"
    );
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_r4","op":"upsert","key":{"id":1},"row":{"id":1,"ref":1,"n":1}}"#,
            "commit",
        ]
    );
}

/// Postgres 14 to 17 read a slot's changes with the catalog as it was when
/// each change was made, so a publication made after the slot "does not
/// exist" for the changes before it; 18 skips it with a warning instead.
/// On 14 to 17 this also shows that the startup checks leave the
/// publication out of the session's catalog cache: a cached entry would
/// skip the first row silently.
#[test]
fn a_slot_made_before_its_publication() {
    let server = PgServer::shared();
    sql(server, "create table e2e_early (id bigint primary key)");
    let _slot = Slot::logical(server, "e2e_early");
    sql(server, "insert into e2e_early values (1)");
    sql(server, "create publication e2e_early for table e2e_early");
    let f = StreamFixture::new(server, "e2e_early", "e2e_early", "e2e_early");

    let running = f.spawn();
    wait_for(&f, |_| true, TIMEOUT);
    sql(server, "insert into e2e_early values (2)");

    if server.version_num < 180000 {
        let stderr = failed(&running.wait(TIMEOUT));
        assert!(
            stderr.ends_with(
                "\nerror: publication e2e_early does not exist for a change in slot e2e_early: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then recreate the slot:\n  SELECT pg_drop_replication_slot('e2e_early');\n  SELECT pg_create_logical_replication_slot('e2e_early', 'pgoutput');\n  If the change file already has changes, start a new file too.\n"
            ),
            "{stderr}"
        );
    } else {
        let second = |line: &Value| line["op"] == "upsert" && line["key"]["id"] == 2;
        wait_for(
            &f,
            |lines| {
                lines
                    .iter()
                    .position(second)
                    .is_some_and(|i| lines[i..].iter().any(is_commit))
            },
            TIMEOUT,
        );
        clean_exit(&running.stop());
    }
}

/// A source that takes the connection and never answers, so the run is
/// still connecting when the signal comes.
#[test]
fn a_stop_during_startup_exits_0() {
    // The kernel completes the handshake into the backlog; nothing ever
    // reads or answers.
    let silent = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = silent.local_addr().unwrap().port();
    let server = PgServer::shared();
    let mut f = StreamFixture::new(server, "e2e_startup", "e2e_startup", "e2e_startup");
    f.replace(
        &format!("port = {}", server.port),
        &format!("port = {port}"),
    );

    let running = f.spawn();
    // the signals are handled from before the summary
    running.wait_stdout(
        |stdout| stdout.contains("\n  models ") && stdout.ends_with('\n'),
        TIMEOUT,
    );
    let signalled = Instant::now();
    let out = running.stop();
    let took = signalled.elapsed();

    let stderr = clean_exit(&out);
    assert_eq!(stderr, "info: stopped before streaming started\n");
    assert!(took < Duration::from_secs(3), "took {took:?} to stop");
    // locked before connecting, and nothing written
    assert_eq!(fs::read(f.changes_path()).unwrap(), b"");
    drop(silent);
}

#[test]
fn a_foreign_file_is_f1() {
    // Nothing exists on the server: the file is refused before connecting.
    let f = StreamFixture::new(PgServer::shared(), "e2e_f1", "e2e_f1", "e2e_f1");
    fs::write(f.changes_path(), "hello\n").unwrap();
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: {} is not a slip-stream change file; slip-stream will not write to it\n",
            f.changes_path().display()
        )
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), "hello\n");
}

#[test]
fn a_file_for_another_slot_is_f2() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f2",
        "create table e2e_f2 (id bigint primary key)",
    );
    let written = header(
        server,
        "public.e2e_f2",
        "e2e_other",
        1,
        confirmed_flush_lsn(server, "e2e_f2"),
    );
    fs::write(f.changes_path(), &written).unwrap();
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: {} was written for slot e2e_other, but the source has slot e2e_f2\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), written);
}

#[test]
fn a_locked_file_is_f3() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f3",
        "create table e2e_f3 (id bigint primary key)",
    );
    let first = f.spawn();
    wait_for(&f, |_| true, TIMEOUT);

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: {} is in use by another slip-stream process\n",
            f.changes_path().display()
        )
    );
    clean_exit(&first.stop());
}

#[test]
fn a_slot_past_the_file_is_f4() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f4",
        "create table e2e_f4 (id bigint primary key)",
    );
    sql(server, "insert into e2e_f4 values (1)");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());
    let last = last_in_file(&f);

    sql(server, "insert into e2e_f4 values (2)");
    wait_slot_inactive(server, "e2e_f4");
    sql(
        server,
        "select pg_replication_slot_advance('e2e_f4', pg_current_wal_lsn())",
    );
    let confirmed = confirmed_flush_lsn(server, "e2e_f4");
    assert!(confirmed > last, "{confirmed} is not past {last}");
    let written = fs::read(f.changes_path()).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: the source has confirmed position {confirmed}, past the end of {} at {last}; the changes in between are missing from the file\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read(f.changes_path()).unwrap(), written);
}

#[test]
fn an_unwritable_file_is_f5() {
    // Nothing exists on the server: the file is refused before connecting.
    let mut f = StreamFixture::new(PgServer::shared(), "e2e_f5", "e2e_f5", "e2e_f5");
    let folder = f.path("out");
    fs::create_dir(&folder).unwrap();
    let path = folder.join("changes.jsonl");
    let from = format!("path = \"{}\"", f.changes_path().display());
    f.replace(&from, &format!("path = \"{}\"", path.display()));
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o555)).unwrap();
    let out = f.run_binary(TIMEOUT);
    // so the fixture's folder can be removed
    fs::set_permissions(&folder, fs::Permissions::from_mode(0o755)).unwrap();

    let stderr = failed(&out);
    assert!(
        stderr.starts_with(&format!("error: cannot open {}: ", path.display())),
        "{stderr}"
    );
    assert!(stderr.contains("Permission denied"), "{stderr}");
    assert!(!path.exists());
}

#[test]
fn a_replaced_slot_is_f6() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f6",
        "create table e2e_f6 (id bigint primary key)",
    );
    let confirmed = confirmed_flush_lsn(server, "e2e_f6");
    let above = Position(confirmed.0 + 0x1000);
    let written = header(server, "public.e2e_f6", "e2e_f6", 1, Position(1))
        + &format!("{{\"commit\":\"{above}\",\"committed_at\":\"2026-12-09T14:03:11.204517Z\"}}\n");
    fs::write(f.changes_path(), &written).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: the source's confirmed position {confirmed} is behind {} but is not a position the file recorded, so the slot was probably replaced, for example after a restore; continuing would skip changes. Start a new change file.\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), written);
}

#[test]
fn another_timeline_is_f7() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f7",
        "create table e2e_f7 (id bigint primary key)",
    );
    let written = header(
        server,
        "public.e2e_f7",
        "e2e_f7",
        2,
        confirmed_flush_lsn(server, "e2e_f7"),
    );
    fs::write(f.changes_path(), &written).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: the source is on timeline 1, but {} was written on timeline 2: the source failed over or was restored, and the file may hold changes the source no longer has. Start over with a new slot and a new change file.\n",
            f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), written);
}

#[test]
fn the_rows_a_table_already_holds_are_written_first() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_held",
        "create table e2e_held (id bigint primary key, n int);
         insert into e2e_held values (3, 30), (1, 10), (2, null);",
    );
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    sql(server, "update e2e_held set n = 11 where id = 1");
    let found = wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());

    let end = fill_end(&found).unwrap();
    let text = fs::read_to_string(f.changes_path()).unwrap();
    let first: Vec<&str> = text.lines().skip(1).take(6).collect();
    assert_eq!(
        first,
        [
            r#"{"model":"e2e_held","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            r#"{"model":"e2e_held","op":"upsert","key":{"id":2},"row":{"id":2,"n":null}}"#,
            r#"{"model":"e2e_held","op":"upsert","key":{"id":3},"row":{"id":3,"n":30}}"#,
            r#"{"fill":"rows","table":"public.e2e_held","after":{"id":3},"rows_read":3,"table_rows":3}"#,
            r#"{"fill":"table","table":"public.e2e_held","rows_read":3}"#,
            &format!(r#"{{"fill":"done","end":"{end}"}}"#),
        ]
    );
    // the rows are from before the slot, so the stream does not repeat them
    assert_eq!(
        lines(&f)[3..],
        [
            r#"{"model":"e2e_held","op":"upsert","key":{"id":1},"row":{"id":1,"n":11}}"#,
            "commit",
        ]
    );
}

/// Copies a table while a writer changes it, from before the start until the
/// stream has taken over. A truncate empties what the fill copied too, which
/// would hide a gap in it, so one of the two tables is never truncated.
#[test]
fn a_table_written_to_during_the_start_is_copied_without_gaps_or_repeats() {
    const ROWS: i64 = 2000;
    let server = PgServer::shared();
    for (name, truncate) in [("e2e_busy", false), ("e2e_busy_truncated", true)] {
        let (_slot, f) = table(
            server,
            name,
            &format!(
                "create table {name} (id bigint primary key, note text);
                 alter table {name} replica identity full;
                 insert into {name} select g, 'row ' || g from generate_series(1, {ROWS}) g;"
            ),
        );
        let writer = Writer::start(server, name, ROWS, truncate);

        let running = f.spawn();
        wait_for(&f, is_filled, TIMEOUT);
        writer.finish();
        let found = wait_for(
            &f,
            |lines| {
                let last = |line: &Value| line["op"] == "upsert" && line["key"]["id"] == -1;
                is_filled(lines)
                    && streamed(lines)
                        .iter()
                        .position(last)
                        .is_some_and(|i| streamed(lines)[i..].iter().any(is_commit))
            },
            TIMEOUT,
        );
        clean_exit(&running.stop());

        assert_eq!(
            replay(&f.changes_path(), name).0,
            source_rows(server, name, "id, note"),
            "{name}"
        );
        // checks that the markers increase
        lines(&f);
        // the fill reads each key once, in order
        let copied: Vec<i64> = found[..found.len() - streamed(&found).len()]
            .iter()
            .filter_map(|line| line["key"]["id"].as_i64())
            .collect();
        assert!(copied.is_sorted_by(|a, b| a < b), "{name}: {copied:?}");
        assert!(copied.len() > 400, "{name}: {} rows", copied.len());
    }
}

#[test]
fn a_stop_during_the_fill_exits_0_and_the_next_start_resumes() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_stopped",
        "create table e2e_stopped (id bigint primary key);
         insert into e2e_stopped values (1), (2), (3);",
    );
    let mut held = HeldReads::of(server, "e2e_stopped");
    let running = f.spawn();
    held.wait_for_the_fill(TIMEOUT);
    let stderr = clean_exit(&running.stop());
    assert!(
        stderr
            .ends_with("\ninfo: stopped during the fill after 0 rows; the next start resumes it\n"),
        "{stderr}"
    );
    held.release();

    wait_slot_inactive(server, "e2e_stopped");
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    clean_exit(&running.stop());
    let table = source_rows(server, "e2e_stopped", "id");
    assert_eq!(table.len(), 3);
    assert_eq!(replay(&f.changes_path(), "e2e_stopped").0, table);
}

#[test]
fn an_empty_table_is_filled_at_once_and_streams() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_empty",
        "create table e2e_empty (id bigint primary key)",
    );
    let running = f.spawn();
    let found = wait_for(&f, is_filled, TIMEOUT);
    assert_eq!(found[0]["fill"], "table", "{found:?}");
    assert_eq!(found[1]["fill"], "done", "{found:?}");
    sql(server, "insert into e2e_empty values (1)");
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_empty","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
            "commit",
        ]
    );
}

#[test]
fn a_change_file_from_slice_1_2_is_f8() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_f8",
        "create table e2e_f8 (id bigint primary key)",
    );
    let slot_start = confirmed_flush_lsn(server, "e2e_f8");
    let written = header(server, "public.e2e_f8", "e2e_f8", 1, slot_start)
        .replace("\"version\":3", "\"version\":1")
        .replace("\"slot\":", "\"table\":\"public.e2e_f8\",\"slot\":");
    assert!(written.contains("\"version\":1,"), "{written}");
    fs::write(f.changes_path(), &written).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: {path} was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made. Start over with a new slot and a new change file: recreate slot e2e_f8 on the source, then move {path} aside.\n",
            path = f.changes_path().display()
        )),
        "{stderr}"
    );
    assert_eq!(fs::read_to_string(f.changes_path()).unwrap(), written);
}

/// A server of its own, with table `name (id bigint primary key, n int)`, its
/// publication, and its slot, and a fixture for them.
fn own_server(name: &str) -> (PgServer, StreamFixture) {
    let server = PgServer::start(&[], &[]);
    sql(
        &server,
        &format!(
            "create table {name} (id bigint primary key, n int);
             create publication {name} for table {name};"
        ),
    );
    sql(
        &server,
        &format!("select pg_create_logical_replication_slot('{name}', 'pgoutput')"),
    );
    let f = StreamFixture::new(&server, name, name, name);
    (server, f)
}

/// Runs `text` in a session of its own; what it returns gets a message once the
/// commit is through.
fn committing(server: &PgServer, text: &str) -> mpsc::Receiver<()> {
    let (done, through) = mpsc::channel();
    let (mut session, text) = (server.admin(), text.to_string());
    std::thread::spawn(move || {
        // the test may be over, and the server gone, before the commit is through
        if session.batch_execute(&text).is_ok() {
            let _ = done.send(());
        }
    });
    through
}

/// With `*`, a commit on the source waits until slip-stream has confirmed it. So
/// slip-stream must not wait for the commit in turn, before it passes its changes
/// on: not even for the first ones after a start.
#[test]
fn slip_stream_as_a_synchronous_standby_does_not_hold_up_commits() {
    let (server, f) = own_server("e2e_sync");
    server.commits_wait_for("*");
    for (start, changes) in [
        ["insert into e2e_sync values (1, 10)", "truncate e2e_sync"],
        ["truncate e2e_sync", "insert into e2e_sync values (2, 20)"],
        ["update e2e_sync set n = 21", "delete from e2e_sync"],
    ]
    .into_iter()
    .enumerate()
    {
        let running = f.spawn();
        wait_for(&f, is_filled, TIMEOUT);
        // the startup locks the table too, to ask what its model means
        wait_until(
            &server,
            "select exists (select 1 from pg_stat_replication \
             where application_name = 'slip-stream' and state = 'streaming')",
            "slip-stream did not start streaming",
        );
        for (i, change) in changes.into_iter().enumerate() {
            committing(&server, change)
                .recv_timeout(TIMEOUT)
                .unwrap_or_else(|_| panic!("the commit still waits: {change}"));
            wait_for(&f, |lines| commits(lines) > 2 * start + i, TIMEOUT);
        }
        clean_exit(&running.stop());
        wait_slot_inactive(&server, "e2e_sync");
    }
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"e2e_sync","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            "commit",
            r#"{"model":"e2e_sync","op":"truncate"}"#,
            "commit",
            r#"{"model":"e2e_sync","op":"truncate"}"#,
            "commit",
            r#"{"model":"e2e_sync","op":"upsert","key":{"id":2},"row":{"id":2,"n":20}}"#,
            "commit",
            r#"{"model":"e2e_sync","op":"upsert","key":{"id":2},"row":{"id":2,"n":21}}"#,
            "commit",
            r#"{"model":"e2e_sync","op":"delete","key":{"id":2}}"#,
            "commit",
        ]
    );
}

/// Polls until `query` gives true.
fn wait_until(server: &PgServer, query: &str, otherwise: &str) {
    let mut admin = server.admin();
    let deadline = Instant::now() + TIMEOUT;
    while !admin.query_one(query, &[]).unwrap().get::<_, bool>(0) {
        assert!(Instant::now() < deadline, "{otherwise}");
        std::thread::sleep(Duration::from_millis(10));
    }
}

/// Whether some commit waits for a synchronous standby.
const COMMIT_WAITS: &str =
    "select exists (select 1 from pg_stat_activity where wait_event = 'SyncRep')";

/// The commit holds its lock on the table until slip-stream confirms it, and the
/// startup needs a lock there before the stream can start.
#[test]
fn a_start_while_a_truncate_waits_for_slip_stream_is_s25() {
    let (server, f) = own_server("e2e_sync_start");
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    clean_exit(&running.stop());
    wait_slot_inactive(&server, "e2e_sync_start");

    server.commits_wait_for("*");
    let through = committing(&server, "truncate e2e_sync_start");
    wait_until(&server, COMMIT_WAITS, "the commit did not wait");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with("error: model e2e_sync_start: another session holds a lock on public.e2e_sync_start, as ALTER TABLE and TRUNCATE do, so Postgres could not say what the model means within 10 s. Wait until that session is done. To see which session it is and what it runs, on the source:\n  SELECT a.pid, a.application_name, a.state, a.wait_event, l.mode, l.granted, a.query FROM pg_catalog.pg_locks l JOIN pg_catalog.pg_stat_activity a USING (pid) WHERE l.relation = 'public.e2e_sync_start'::regclass;\nA commit waits for a synchronous standby while it holds its locks. If synchronous_standby_names covers slip-stream's own connection (application_name slip-stream), as '*' does, that session may be waiting for slip-stream itself. Then leave slip-stream out of that setting on the source:\n  SHOW synchronous_standby_names;\n  ALTER SYSTEM SET synchronous_standby_names = '<the standbys, without slip-stream>';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.\n"),
        "{stderr}"
    );
    wait_slot_inactive(&server, "e2e_sync_start");

    server.commits_wait_no_more();
    through
        .recv_timeout(TIMEOUT)
        .expect("the commit goes through");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) > 0, TIMEOUT);
    let stderr = clean_exit(&running.stop());
    assert!(stderr.contains("\ninfo: resuming after "), "{stderr}");
    assert_eq!(
        lines(&f),
        [r#"{"model":"e2e_sync_start","op":"truncate"}"#, "commit"]
    );
}

/// Asserts that `error` ended a run because a transaction that locked `table` and
/// wrote to it did not finish within 2 s.
fn assert_unfinished(error: Option<String>, server: &PgServer, table: &str) {
    let error = error.expect("the run ended");
    let (_, rest) = error.split_once("transaction ").unwrap_or_default();
    let xid = rest.split(' ').next().unwrap_or_default();
    assert!(xid.parse::<u32>().is_ok(), "{error}");
    assert_eq!(
        error,
        format!(
            "public.{table}: transaction {xid} on the source postgres@127.0.0.1:{}/slip locked this table, as ALTER TABLE and TRUNCATE do, and wrote rows to it. The stream has them, but after 2 s the transaction is still not finished there. Until it is, slip-stream cannot tell whether the table's columns and key are the same ones, and it does not go on without knowing. A commit waits like this for a synchronous standby. If synchronous_standby_names covers slip-stream's own connection (application_name slip-stream), as '*' does, the commit waits for slip-stream while slip-stream waits for the commit. Leave slip-stream out of that setting on the source:\n  SHOW synchronous_standby_names;\n  ALTER SYSTEM SET synchronous_standby_names = '<the standbys, without slip-stream>';\n  SELECT pg_reload_conf();\n  Managed Postgres services set it in their parameter settings.",
            server.port
        )
    );
}

/// Runs `f`'s pipeline in this process with `timings`, for as long as `limit`;
/// gives the error that ends it. `meanwhile` runs beside it.
fn error_within(
    f: &StreamFixture,
    timings: Timings,
    limit: Duration,
    meanwhile: impl FnOnce(),
) -> Option<String> {
    let pipeline = f.load().unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let run = runtime.spawn(async move {
        let run = run_pipeline(&pipeline, timings, std::future::pending());
        tokio::time::timeout(limit, run).await
    });
    meanwhile();
    let ended = runtime.block_on(run).unwrap().ok()?;
    Some(ended.unwrap_err().to_string())
}

/// The columns may be other ones after such a transaction, and nobody can see
/// them before it has finished, which here takes slip-stream's confirmation.
#[test]
fn an_altered_table_under_a_synchronous_slip_stream_ends_the_run() {
    let (server, f) = own_server("e2e_sync_ddl");
    server.commits_wait_for("*");
    let timings = Timings {
        answer_limit: Duration::from_secs(2),
        ..Timings::default()
    };
    let error = error_within(&f, timings, TIMEOUT, || {
        wait_for(&f, is_filled, TIMEOUT);
        committing(
            &server,
            "alter table e2e_sync_ddl add x int; insert into e2e_sync_ddl values (1, 10, 5)",
        );
    });
    server.commits_wait_no_more();
    assert_unfinished(error, &server, "e2e_sync_ddl");
    assert_eq!(lines(&f), Vec::<String>::new());
}

/// While it catches up, the engine reports every so often, and drops what it
/// asked the source for each time.
#[test]
fn the_limit_holds_while_the_catch_up_reports() {
    let (server, mut f) = own_server("e2e_limit");
    sql(
        &server,
        "create table e2e_limit_z (id bigint primary key);
         alter publication e2e_limit add table e2e_limit_z;",
    );
    f.with_models(&[
        ("first", "select id from e2e_limit"),
        ("last", "select id from e2e_limit_z"),
    ]);
    // for every session but the one that is to wait
    sql(
        &server,
        "alter role postgres set synchronous_commit = local",
    );
    server.commits_wait_for("nobody");
    let timings = Timings {
        answer_limit: Duration::from_secs(2),
        report_every: Duration::from_millis(300),
        ..Timings::default()
    };
    // the first table is filled, and the second is not: what commits now is
    // before the fill's end
    let mut held = HeldReads::of(&server, "public.e2e_limit_z");
    let error = error_within(&f, timings, Duration::from_secs(12), || {
        held.wait_for_the_fill(TIMEOUT);
        committing(
            &server,
            "set synchronous_commit = on; alter table e2e_limit add x int; insert into e2e_limit values (1, 10, 5)",
        );
        let deadline = Instant::now() + TIMEOUT;
        let waiting = "select exists (select 1 from pg_stat_activity where wait_event = 'SyncRep')";
        while !server
            .admin()
            .query_one(waiting, &[])
            .unwrap()
            .get::<_, bool>(0)
        {
            assert!(Instant::now() < deadline, "the commit did not wait");
            std::thread::sleep(Duration::from_millis(10));
        }
        held.release();
    });
    server.commits_wait_no_more();
    assert_unfinished(error, &server, "e2e_limit");
}
