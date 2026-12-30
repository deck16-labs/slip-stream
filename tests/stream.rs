//! End-to-end runs of the binary, streaming from a throwaway Postgres into a
//! change file. Each test has its own table, publication, and slot (created
//! last) on the shared server, and drops its slot at the end.

mod support;

use std::fs;
use std::net::TcpListener;
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Output};
use std::sync::mpsc;
use std::time::{Duration, Instant};

use serde_json::{Value, json};
use slip_stream::engine::Timings;
use slip_stream::pairing::PairingId;
use slip_stream::position::Position;
use slip_stream::run::run_pipeline;
use slip_stream::source::postgres::lsn;
use slip_stream::state::FirstCopy;
use support::copy::source_rows;
use support::pg::PgServer;
use support::stream::{
    HeldReads, Slot, StreamFixture, Writer, confirmed_flush_lsn, open_state, position_in, replay,
    run_sql, wait_confirmed, wait_for, wait_slot_inactive,
};
use support::*;

/// The most any wait takes; a passing test is done long before.
const TIMEOUT: Duration = Duration::from_secs(30);

fn sql(server: &PgServer, text: &str) {
    run_sql(&mut server.admin(), text).unwrap();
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
    position_in(done, "end")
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
    marker(lines).expect("a marker")
}

/// The same, or `None` before the first one.
fn marker(lines: &[Value]) -> Option<Position> {
    let position = |line| position_in(line, "commit").or_else(|| position_in(line, "progress"));
    lines.iter().rev().find_map(position)
}

/// Whether the stream has passed the fill's end, so that the next run has nothing to catch
/// up on. The last commit of a test does not say so: the fill ends where the source's WAL
/// did at that time, and the other tests write to that too.
fn is_caught_up(lines: &[Value]) -> bool {
    fill_end(lines).is_some_and(|end| marker(lines) >= Some(end))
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
        let position = position_in(value, key).unwrap();
        assert!(
            last.is_none_or(|last| position > last),
            "marker {} is not past the one before it: {text}",
            lsn::show(position)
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

/// The header slip-stream writes for `slot` on `server`, whose copies are `copies`.
fn header(server: &PgServer, slot: &str, pairing: PairingId, copies: &str) -> String {
    format!(
        "{{\"slip_stream\":\"changes\",\"version\":4,\"pairing\":\"{}\",\"system_id\":\"{}\",\"database\":\"slip\",\"slot\":\"{slot}\",\"copies\":[{copies}]}}",
        pairing.to_hex(),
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
        "create table e2e_kinds (id bigint primary key, n int)",
    );
    let slot_start = confirmed_flush_lsn(server, "e2e_kinds");

    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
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
    let found = wait_for(&f, |lines| commits(lines) == 6, TIMEOUT);
    let out = running.stop();
    let stderr = clean_exit(&out);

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
    let state = open_state(&f.path("state")).expect("there is a state file");
    assert_eq!(
        header_line(&f),
        header(
            server,
            "e2e_kinds",
            state.saved().pairing,
            r#"{"name":"e2e_kinds","columns":[{"name":"id","type":"bigint"},{"name":"n","type":"integer"}],"key":["id"]}"#
        )
    );
    assert_eq!(state.saved().position, last_in_file(&f));
    let FirstCopy::Written { at, end } = state.saved().first_copy else {
        panic!("{:?}", state.saved().first_copy);
    };
    assert_eq!(fill_end(&found), Some(end));
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&format!("loaded {}\n", f.config_path().display())),
        "{stdout}"
    );
    // what depends on the shared server's other tests and on timing
    let slot = "info: the slot holds .. of WAL; max_slot_wal_keep_size is -1, so the source keeps the slot's WAL on its disk until the catch-up passes it, and its free disk space is the limit";
    let mut read_until = None;
    let stderr: Vec<String> = stderr
        .lines()
        .map(|line| {
            if let Some((line, until)) = line.split_once(" s; catching up to ")
                && line.starts_with("info: read ")
            {
                read_until = Some(lsn::parse(until).unwrap());
                return "info: read 0 rows in .. s; catching up to ..".to_string();
            }
            for (start, end) in [
                ("info: the slot holds ", " of WAL; "),
                ("info: wrote 0 rows in ", " s; "),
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
            format!("info: starting at the source's confirmed position {}", lsn::show(slot_start)),
            "info: reading the rows of public.e2e_kinds, table 1 of 1: its row count is unknown until it is analyzed".to_string(),
            slot.to_string(),
            "info: read 0 rows in .. s; catching up to ..".to_string(),
            format!("info: the mirrors are current at {}; writing the copies", lsn::show(at)),
            slot.to_string(),
            format!("info: wrote 0 rows in .. s; catching up to {}", lsn::show(end)),
            format!("info: stopped cleanly at {}", lsn::show(last_in_file(&f))),
        ]
    );
    let read_until = read_until.unwrap();
    assert!(slot_start <= read_until && read_until <= at && at <= end);
}

#[test]
fn typed_and_text_values_are_written_as_specified() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_types",
        "create table e2e_types (id bigint primary key, s smallint, i int, b boolean,
             n numeric, ts timestamptz, j jsonb, by bytea, t text)",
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
    wait_for(&f, is_filled, TIMEOUT);
    for id in ["9223372036854775807", "-9223372036854775808", "0"] {
        sql(
            server,
            &format!("update e2e_types set i = i where id = {id}"),
        );
    }
    wait_for(&f, |lines| commits(lines) == 3, TIMEOUT);
    clean_exit(&running.stop());

    let first = r#"{"model":"e2e_types","op":"upsert","key":{"id":9223372036854775807},"row":{"id":9223372036854775807,"s":-32768,"i":2147483647,"b":true,"n":"12.50","ts":"2026-01-02 03:04:05.123456+00","j":"{\"a\": [1, \"x\"]}","by":"\\x0102","t":"line1\nline2 \"q\" \\ é 😀"}}"#;
    let second = r#"{"model":"e2e_types","op":"upsert","key":{"id":-9223372036854775808},"row":{"id":-9223372036854775808,"s":0,"i":-1,"b":false,"n":"-0.001","ts":null,"j":"null","by":"\\x","t":""}}"#;
    let third = r#"{"model":"e2e_types","op":"upsert","key":{"id":0},"row":{"id":0,"s":null,"i":null,"b":null,"n":null,"ts":null,"j":null,"by":null,"t":null}}"#;
    // the first copy writes them in key order, as the mirror has them, and the stream
    // brings the updates: both write a value the same way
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

/// A table `{name} (id, n, big)` whose `big` is stored apart. An update that does not change
/// it leaves it out, and no old row comes with it.
fn large_values(server: &PgServer, name: &str) -> (Slot, StreamFixture) {
    table(
        server,
        name,
        &format!(
            "create table {name} (id bigint primary key, n int, big text);
             alter table {name} alter column big set storage external;"
        ),
    )
}

#[test]
fn an_unchanged_large_value_is_filled_from_the_mirror() {
    let server = PgServer::shared();
    let (_slot, f) = large_values(server, "e2e_toast");
    let big = "repeat('x', 5000)";
    sql(
        server,
        &format!("insert into e2e_toast values (1, 1, {big}), (2, 1, {big})"),
    );
    // each leaves the large value out: one that only the mirror gets, and those that the
    // stream brings to the file
    sql(server, "update e2e_toast set n = 2 where id = 1");
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    for change in [
        "update e2e_toast set n = 3 where id = 1",
        "update e2e_toast set id = 10 where id = 1",
        &format!("insert into e2e_toast values (3, 1, {big})"),
        "update e2e_toast set n = 2 where id = 3",
    ] {
        sql(server, change);
    }
    let brought = wait_for(&f, |lines| commits(lines) == 4, TIMEOUT);
    let mut brought = brought.iter().rev();
    let last = brought
        .find_map(|line| position_in(line, "commit"))
        .unwrap();
    // What is confirmed was saved before, and then only the state file has it: here a row
    // that this run got from the stream, and that no first copy read.
    let deadline = Instant::now() + TIMEOUT;
    while confirmed_flush_lsn(server, "e2e_toast") < last {
        assert!(Instant::now() < deadline, "the changes are not confirmed");
        std::thread::sleep(Duration::from_millis(20));
    }
    sql(server, "update e2e_toast set n = 3 where id = 3");
    wait_for(&f, |lines| commits(lines) == 5, TIMEOUT);
    clean_exit(&running.stop());

    // and now for every row
    wait_slot_inactive(server, "e2e_toast");
    for change in [
        "update e2e_toast set n = 4 where id = 10",
        "update e2e_toast set id = 30 where id = 3",
        "update e2e_toast set n = 5 where id = 2",
    ] {
        sql(server, change);
    }
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 8, TIMEOUT);
    clean_exit(&running.stop());

    let upsert = |id: i64, n: i64| {
        let big = "x".repeat(5000);
        format!(
            r#"{{"model":"e2e_toast","op":"upsert","key":{{"id":{id}}},"row":{{"id":{id},"n":{n},"big":"{big}"}}}}"#
        )
    };
    let delete = |id: i64| format!(r#"{{"model":"e2e_toast","op":"delete","key":{{"id":{id}}}}}"#);
    let commit = || "commit".to_string();
    let expected = [
        upsert(1, 2),
        upsert(2, 1),
        upsert(1, 3),
        commit(),
        delete(1),
        upsert(10, 3),
        commit(),
        upsert(3, 1),
        commit(),
        upsert(3, 2),
        commit(),
        upsert(3, 3),
        commit(),
        upsert(10, 4),
        commit(),
        delete(3),
        upsert(30, 3),
        commit(),
        upsert(2, 5),
        commit(),
    ];
    // not `assert_eq!`: it would fill the screen
    assert!(lines(&f) == expected, "the change file has other lines");
}

#[test]
fn interleaved_transactions_arrive_in_commit_order() {
    let server = PgServer::shared();
    let (_slot, f) = table(
        server,
        "e2e_interleaved",
        "create table e2e_interleaved (id bigint primary key)",
    );
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    let mut a = server.admin();
    let mut a = a.transaction().unwrap();
    a.execute("insert into e2e_interleaved values (1)", &[])
        .unwrap();
    sql(server, "insert into e2e_interleaved values (2)");
    a.commit().unwrap();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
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
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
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
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());

    assert_eq!(
        lines(&f),
        [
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
        "create table e2e_large (id bigint primary key, note text)",
    );
    // one that the mirror gets, and one that the stream brings to the file
    let insert = |first: i64| {
        let last = first + ROWS - 1;
        let rows = format!("select g, 'row ' || g from generate_series({first}, {last}) g");
        sql(server, &format!("insert into e2e_large {rows}"));
    };
    insert(1);
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    insert(ROWS + 1);
    let found = wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());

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
        let id = i as i64 + 1;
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
    let found = wait_for(&f, is_caught_up, TIMEOUT);
    assert!(found.last().unwrap().get("progress").is_some(), "{found:?}");
    let stderr = clean_exit(&running.stop());
    let last = last_in_file(&f);
    let header = header_line(&f);
    assert!(
        stderr.ends_with(&format!("info: stopped cleanly at {}\n", lsn::show(last))),
        "{stderr}"
    );
    assert_eq!(wait_confirmed(server, "e2e_restart", last), last);

    for id in 4..=5 {
        sql(server, &format!("insert into e2e_restart values ({id})"));
    }
    wait_slot_inactive(server, "e2e_restart");
    let running = f.spawn();
    wait_for(&f, |lines| commits(lines) == 2, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(&format!("\ninfo: resuming after {}\n", lsn::show(last))),
        "{stderr}"
    );
    let row = |id| {
        format!(
            r#"{{"model":"e2e_restart","op":"upsert","key":{{"id":{id}}},"row":{{"id":{id}}}}}"#
        )
    };
    // the rows the first start found, copied once, then the inserts after that
    let expected: Vec<String> = (1..=3)
        .map(row)
        .chain((4..=5).flat_map(|id| [row(id), "commit".to_string()]))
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
    wait_for(&f, is_caught_up, TIMEOUT);
    clean_exit(&running.stop());
    let last = last_in_file(&f);
    assert_eq!(wait_confirmed(server, "e2e_newfile", last), last);

    // starting over, but for the slot
    fs::rename(f.changes_path(), f.path("changes.old.jsonl")).unwrap();
    fs::remove_file(f.state_path()).unwrap();
    sql(server, "insert into e2e_newfile values (3)");
    sql(server, "update e2e_newfile set id = 4 where id = 1");
    wait_slot_inactive(server, "e2e_newfile");
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    sql(server, "insert into e2e_newfile values (5)");
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(&format!(
            "\ninfo: starting at the source's confirmed position {}\n",
            lsn::show(last)
        )),
        "{stderr}"
    );
    assert_eq!(
        lines(&f),
        [
            // every row the table holds, which has the changes since the slot's position,
            // then the changes since these rows were written
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":3},"row":{"id":3}}"#,
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":4},"row":{"id":4}}"#,
            r#"{"model":"e2e_newfile","op":"upsert","key":{"id":5},"row":{"id":5}}"#,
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
    let found = wait_for(&f, is_caught_up, TIMEOUT);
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
        "the slot stayed at {}, not past {}",
        lsn::show(confirmed),
        lsn::show(last)
    );
    // a position the file recorded
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(
        text.contains(&format!("{{\"progress\":\"{}\"}}\n", confirmed.to_hex())),
        "the slot confirmed {}, which is not a marker in:\n{text}",
        lsn::show(confirmed)
    );

    let _ = stop.send(());
    let result = runtime.block_on(run).unwrap();
    assert!(result.is_ok(), "{result:?}");
    assert_eq!(
        lines(&f),
        [r#"{"model":"e2e_quiet","op":"upsert","key":{"id":1},"row":{"id":1}}"#]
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
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    sql(server, "insert into e2e_killed values (1)");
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
    wait_for(&f, is_filled, TIMEOUT);
    sql(server, r#"insert into "Order Lines" values (2, 20)"#);
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    let stderr = clean_exit(&running.stop());

    assert!(
        stderr.contains(
            "\ninfo: source checks passed for public.Order Lines, publication e2e_quoted, slot e2e_quoted\n"
        ),
        "{stderr}"
    );
    let header: Value = serde_json::from_str(&header_line(&f)).unwrap();
    // it has the copies, and nothing of where they come from
    let members: Vec<&String> = header.as_object().unwrap().keys().collect();
    assert_eq!(
        members,
        [
            "copies",
            "database",
            "pairing",
            "slip_stream",
            "slot",
            "system_id",
            "version"
        ]
    );
    assert_eq!(
        header["copies"],
        serde_json::json!([{
            "name": "changes",
            "columns": [{"name": "id", "type": "bigint"}, {"name": "n", "type": "integer"}],
            "key": ["id"],
        }])
    );
    assert_eq!(
        lines(&f),
        [
            r#"{"model":"changes","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            r#"{"model":"changes","op":"upsert","key":{"id":2},"row":{"id":2,"n":20}}"#,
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
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    sql(server, "insert into e2e_newcol values (1, 10)");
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
            "commit",
            r#"{"model":"e2e_newcol","op":"upsert","key":{"id":2},"row":{"id":2,"n":20}}"#,
            "commit",
            r#"{"model":"e2e_newcol","op":"upsert","key":{"id":1},"row":{"id":1,"n":11}}"#,
            "commit",
        ]
    );

    wait_slot_inactive(server, "e2e_newcol");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: public.e2e_newcol changed on the source since the copies were made: the models now read column `extra`, which is new. The copies may hold rows that no longer match.{steps}\n",
            steps = f.start_over(&f.move_aside(), "e2e_newcol")
        )),
        "{stderr}"
    );
}

/// The publication leaves out inserts for a while, as when its owner changes what it
/// publishes. The steps are followed as they are printed.
#[test]
fn a_change_to_a_row_the_state_never_had_is_r2() {
    let server = PgServer::shared();
    let (_slot, f) = large_values(server, "e2e_r2");
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    for change in [
        "alter publication e2e_r2 set (publish = 'update, delete, truncate')",
        "insert into e2e_r2 values (1, 1, repeat('x', 5000))",
        "alter publication e2e_r2 set (publish = 'insert, update, delete, truncate')",
        "update e2e_r2 set n = 2 where id = 1",
    ] {
        sql(server, change);
    }
    let stderr = failed(&running.wait(TIMEOUT));

    assert!(
        stderr.contains("\nerror: public.e2e_r2: a change in the transaction at 0/"),
        "{stderr}"
    );
    assert!(
        stderr.ends_with(&format!(
            " leaves out a value that did not change, and the state has no such row. So the state does not match the source, for example because the publication left out the table's inserts for a while. See that it sends every change of the table, then start over.{}\n",
            f.start_over(&f.move_aside(), "e2e_r2")
        )),
        "{stderr}"
    );
    // nothing of the failed change reached the file
    let text = fs::read_to_string(f.changes_path()).unwrap();
    assert!(!text.contains(r#""n":2"#), "{text}");

    // a restart finds the same, and what it prints gets past it
    wait_slot_inactive(server, "e2e_r2");
    let again = failed(&f.run_binary(TIMEOUT));
    let error = |stderr: &str| stderr[stderr.find("error: ").unwrap()..].to_string();
    assert_eq!(error(&again), error(&stderr));
    wait_slot_inactive(server, "e2e_r2");
    follow_the_steps(server, &again);
    let running = f.spawn();
    wait_for(&f, is_filled, TIMEOUT);
    sql(server, "update e2e_r2 set n = 3 where id = 1");
    wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
    clean_exit(&running.stop());
    let (rows, _) = replay(&f.changes_path(), "e2e_r2");
    let big = Some("x".repeat(5000));
    let row = vec![Some("1".to_string()), Some("3".to_string()), big];
    assert!(
        rows.into_iter().eq([("1".to_string(), row)]),
        "the file has other rows"
    );
}

/// Runs the commands that `stderr` ends with, as a person who starts over would: those of
/// the shell, and those on the source.
fn follow_the_steps(server: &PgServer, stderr: &str) {
    let steps = stderr.split_once("\n  To start over, ").expect("steps").1;
    let (mut commands, mut statements) = (0, 0);
    for step in steps.lines().filter_map(|line| line.strip_prefix("    ")) {
        if step.ends_with(';') {
            sql(server, step);
            statements += 1;
        } else {
            let status = Command::new("sh").args(["-c", step]).status().unwrap();
            assert!(status.success(), "{step}: {status}");
            commands += 1;
        }
    }
    // the state file, the change file; the old slot, and a new one
    assert_eq!((commands, statements), (2, 2), "{steps}");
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
        stderr.ends_with(&format!(
            "\nerror: public.e2e_r4: key column id was dropped, renamed, given another type, or left out of the table's replica identity, and slot e2e_r4 holds changes from before and after that. slip-stream cannot follow a change of a table's key.{}\n",
            f.start_over(&f.move_aside(), "e2e_r4")
        )),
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
    if server.version_num < 180000 {
        let stderr = failed(&running.wait(TIMEOUT));
        assert!(
            stderr.ends_with(&format!(
                "\nerror: publication e2e_early does not exist for a change in slot e2e_early: the publication was dropped, or the slot was created before it. Postgres cannot read the slot past that change. Create the publication if it is missing, then start over.{}\n",
                f.start_over(&f.move_aside(), "e2e_early")
            )),
            "{stderr}"
        );
    } else {
        wait_for(&f, is_filled, TIMEOUT);
        sql(server, "insert into e2e_early values (2)");
        wait_for(&f, |lines| commits(lines) == 1, TIMEOUT);
        clean_exit(&running.stop());
        assert_eq!(
            lines(&f),
            [
                r#"{"model":"e2e_early","op":"upsert","key":{"id":1},"row":{"id":1}}"#,
                r#"{"model":"e2e_early","op":"upsert","key":{"id":2},"row":{"id":2}}"#,
                "commit",
            ]
        );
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
    assert!(!f.state_path().exists());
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
fn a_locked_file_is_f3() {
    let server = PgServer::shared();
    let (_slot, mut f) = table(
        server,
        "e2e_f3",
        "create table e2e_f3 (id bigint primary key)",
    );
    let first = f.spawn();
    wait_for(&f, |_| true, TIMEOUT);

    // with the same state_dir, it would be told of that first
    f.replace("\"./state\"", "\"./other\"");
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
    let (rows, rest) = text.split_once("\n{\"fill\":").unwrap();
    let rows: Vec<&str> = rows.lines().skip(1).collect();
    assert_eq!(
        rows,
        [
            r#"{"model":"e2e_held","op":"upsert","key":{"id":1},"row":{"id":1,"n":10}}"#,
            r#"{"model":"e2e_held","op":"upsert","key":{"id":2},"row":{"id":2,"n":null}}"#,
            r#"{"model":"e2e_held","op":"upsert","key":{"id":3},"row":{"id":3,"n":30}}"#,
        ]
    );
    // one flush for the table's end, after another one if the read took a second
    let mut flush = 1;
    let mut rest = rest;
    while let Some(after) = rest.strip_prefix(&format!("\"rows\",\"flush\":{flush}}}\n{{\"fill\":"))
    {
        (rest, flush) = (after, flush + 1);
    }
    assert!(flush > 1, "{text}");
    let done = format!(
        "\"done\",\"flush\":{flush},\"end\":\"{}\"}}\n",
        end.to_hex()
    );
    assert!(rest.starts_with(&done), "{text}");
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
/// stream has taken over. A truncate empties the mirror and the copy too, which
/// would hide a gap in them, so one of the two tables is never truncated.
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
        // the mirror has each key once, in order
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
        stderr.ends_with("\ninfo: stopped during the first copy; the next start resumes it\n"),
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
    assert_eq!(found[0]["fill"], "rows", "{found:?}");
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
    let written = format!(
        "{{\"slip_stream\":\"changes\",\"version\":1,\"system_id\":\"{}\",\"timeline\":1,\"database\":\"slip\",\"table\":\"public.e2e_f8\",\"slot\":\"e2e_f8\",\"slot_start\":\"{}\"}}\n",
        server.system_id(),
        lsn::show(confirmed_flush_lsn(server, "e2e_f8"))
    );
    fs::write(f.changes_path(), &written).unwrap();

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(&format!(
            "\nerror: {path} was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the file is missing every row that has not changed since its slot was made.{steps}\n",
            path = f.changes_path().display(),
            steps = f.start_over(&f.move_aside(), "e2e_f8")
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
    // the first table is read, and the second is not: what commits now is before the end that
    // the mirrors have to reach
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
