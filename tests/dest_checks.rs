//! The Postgres destination's startup checks (D1 to D21), each run through
//! the binary against a throwaway Postgres. The destination is database
//! `slip_dest` unless a test needs another.

mod support;

use std::process::Output;
use std::time::Duration;

use slip_stream::position::Position;
use support::copy::{copy_rows, hidden, progress, source_rows, wait_phase, wait_rows};
use support::pg::{PG_PASSWORD, PgServer, free_port};
use support::stream::{
    HeldReads, Slot, StreamFixture, confirmed_flush_lsn, dest_url, wait_confirmed,
    wait_slot_inactive,
};
use support::*;

const TIMEOUT: Duration = Duration::from_secs(30);

/// Asserts exit code 1 and no secrets, and returns stderr.
fn failed(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    stderr
}

/// Runs `sql` as the superuser in database `slip_dest`.
fn setup_dest(server: &PgServer, sql: &str) {
    server.admin_db("slip_dest").batch_execute(sql).unwrap();
}

/// A role that can log in with the test password.
fn create_role(server: &PgServer, name: &str) {
    server
        .admin()
        .batch_execute(&format!(
            "create role {name} login password '{PG_PASSWORD}'"
        ))
        .unwrap();
}

/// What the destination `user@database` is called in messages.
fn at(server: &PgServer, user: &str, database: &str) -> String {
    format!("{user}@127.0.0.1:{}/{database}", server.port)
}

/// A fixture whose destination is schema `schema` and whose source does not
/// exist: a destination check that fails never touches the source.
fn dest_only(server: &PgServer, name: &str, schema: &str) -> StreamFixture {
    StreamFixture::postgres(server, name, name, name, schema)
}

/// A fixture whose source passes its checks: table `public.{name}`,
/// publication and slot `{name}`.
fn with_source(server: &PgServer, name: &str, schema: &str) -> (StreamFixture, Slot) {
    server
        .admin()
        .batch_execute(&format!(
            "create table public.{name} (id bigint primary key, note text);
             alter table public.{name} replica identity full;
             create publication {name} for table public.{name};"
        ))
        .unwrap();
    let slot = Slot::logical(server, name);
    let f = StreamFixture::postgres(server, &format!("public.{name}"), name, name, schema);
    (f, slot)
}

fn show(server: &PgServer, db: &str, setting: &str) -> String {
    server
        .admin_db(db)
        .query_one(&format!("show {setting}"), &[])
        .unwrap()
        .get(0)
}

#[test]
fn a_refused_destination_is_d1_before_the_source_is_touched() {
    let server = PgServer::shared();
    let port = free_port();
    // the source's table and slot do not exist: S6 would fire if it came first
    let f = dest_only(server, "d1_refused", "d1").with_dest_url(&format!(
        "postgres://postgres:{PG_PASSWORD}@127.0.0.1:{port}/slip_dest?sslmode=disable"
    ));
    let stderr = failed(&f.run_binary(TIMEOUT));
    let expected = format!(
        "error: cannot connect to the destination postgres@127.0.0.1:{port}/slip_dest: io error: "
    );
    assert!(stderr.starts_with(&expected), "{stderr}");
}

#[test]
fn a_tls_failure_is_d1() {
    let server = PgServer::shared();
    let url =
        dest_url(server, "postgres", "slip_dest").replace("sslmode=disable", "sslmode=require");
    let f = dest_only(server, "d1_tls", "d1_tls").with_dest_url(&url);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.starts_with("error: cannot connect to the destination"),
        "{stderr}"
    );
    assert!(stderr.contains("server does not support TLS"), "{stderr}");
}

#[test]
fn a_wrong_password_is_d2() {
    let server = PgServer::shared();
    let url = dest_url(server, "postgres", "slip_dest").replace(PG_PASSWORD, "hunter2");
    let f = dest_only(server, "d2", "d2").with_dest_url(&url);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: the destination {} rejected the login: password authentication failed for user \"postgres\"\n",
            at(server, "postgres", "slip_dest")
        )
    );
}

#[test]
fn a_read_only_database_is_d4() {
    let server = PgServer::shared();
    let admin = &mut server.admin();
    admin.batch_execute("create database d4").unwrap();
    admin
        .batch_execute("alter database d4 set default_transaction_read_only = on")
        .unwrap();
    let f = dest_only(server, "d4", "d4").with_dest_url(&dest_url(server, "postgres", "d4"));
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: the destination {} is read-only: default_transaction_read_only is on for its database or role\n",
            at(server, "postgres", "d4")
        )
    );
}

#[test]
fn a_schema_another_process_holds_is_d5() {
    let server = PgServer::shared();
    // lock_key("d5")
    let mut holder = server.admin_db("slip_dest");
    holder
        .batch_execute("select pg_advisory_lock(1936484720, -1944249806)")
        .unwrap();
    let f = dest_only(server, "d5", "d5");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: another slip-stream process is writing to schema d5 in the destination {}\n",
            at(server, "postgres", "slip_dest")
        )
    );
    drop(holder);
}

#[test]
fn a_role_that_cannot_create_the_schema_is_d6() {
    let server = PgServer::shared();
    create_role(server, "d6_user");
    let f = dest_only(server, "d6", "d6").with_dest_url(&dest_url(server, "d6_user", "slip_dest"));
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: schema d6 does not exist in the destination {}, and role d6_user cannot create it. Let the role create schemas:\n  GRANT CREATE ON DATABASE slip_dest TO d6_user;\n  or have an administrator create the schema for it:\n  CREATE SCHEMA d6 AUTHORIZATION d6_user;\n",
            at(server, "d6_user", "slip_dest")
        )
    );
}

#[test]
fn a_schema_with_other_objects_is_d7() {
    let server = PgServer::shared();
    setup_dest(
        server,
        "create schema d7; create table d7.other (x int); create view d7.v as select 1",
    );
    let f = dest_only(server, "d7", "d7");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: schema d7 in the destination {} holds objects slip-stream did not create: other, v. slip-stream writes only to a schema that is new, empty, or its own: name another one in `schema`\n",
            at(server, "postgres", "slip_dest")
        )
    );
}

#[test]
fn a_schema_with_only_an_array_domain_is_d7() {
    let server = PgServer::shared();
    // a domain over an array takes the array's type category
    setup_dest(
        server,
        "create schema d7_domain; create domain d7_domain.ints as integer[]",
    );
    let f = dest_only(server, "d7_domain", "d7_domain");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: schema d7_domain in the destination {} holds objects slip-stream did not create: ints. slip-stream writes only to a schema that is new, empty, or its own: name another one in `schema`\n",
            at(server, "postgres", "slip_dest")
        )
    );
}

#[test]
fn missing_privileges_are_d8() {
    let server = PgServer::shared();
    create_role(server, "d8_user");
    setup_dest(
        server,
        "create schema d8; grant usage on schema d8 to d8_user",
    );
    let f = dest_only(server, "d8", "d8").with_dest_url(&dest_url(server, "d8_user", "slip_dest"));
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: role d8_user lacks privileges slip-stream needs in schema d8 of the destination {}: CREATE on the schema\n  GRANT USAGE, CREATE ON SCHEMA d8 TO d8_user;\n",
            at(server, "d8_user", "slip_dest")
        )
    );
}

#[test]
fn missing_table_privileges_are_d8() {
    let server = PgServer::shared();
    create_role(server, "d8t_user");
    // the schema is slip-stream's own, and the role owns none of its tables
    setup_dest(
        server,
        "create schema d8t;
         create table d8t._slip_stream_progress (x int);
         create table d8t.d8t (x int);
         grant usage, create on schema d8t to d8t_user;
         grant select, insert, update, delete on d8t.d8t to d8t_user;",
    );
    let f =
        dest_only(server, "d8t", "d8t").with_dest_url(&dest_url(server, "d8t_user", "slip_dest"));
    let stderr = failed(&f.run_binary(TIMEOUT));
    let progress = ["SELECT", "INSERT", "UPDATE", "DELETE", "TRUNCATE"]
        .map(|p| format!("{p} on d8t._slip_stream_progress"))
        .join(", ");
    assert_eq!(
        stderr,
        format!(
            "error: role d8t_user lacks privileges slip-stream needs in schema d8t of the destination {}: TRUNCATE on d8t.d8t, {progress}\n  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA d8t TO d8t_user;\n",
            at(server, "d8t_user", "slip_dest")
        )
    );
}

/// The tables that hold what slip-stream records are its own too, and so are a
/// model's hidden copy.
#[test]
fn a_missing_privilege_on_any_of_slip_streams_tables_is_d8() {
    let server = PgServer::shared();
    create_role(server, "d8o_user");
    let hidden = hidden("d8o", "d8o");
    setup_dest(
        server,
        &format!(
            "create schema d8o;
             create table {hidden} (x int);
             create table d8o._slip_stream_progress (x int);
             create table d8o._slip_stream_tables (x int);
             create table d8o._slip_stream_models (x int);
             create table d8o._slip_stream_confirmed (x int);
             grant usage, create on schema d8o to d8o_user;
             grant select, insert, update, delete, truncate on all tables in schema d8o to d8o_user;
             revoke truncate on {hidden} from d8o_user;
             revoke insert on d8o._slip_stream_tables from d8o_user;
             revoke update on d8o._slip_stream_models from d8o_user;"
        ),
    );
    let f =
        dest_only(server, "d8o", "d8o").with_dest_url(&dest_url(server, "d8o_user", "slip_dest"));
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: role d8o_user lacks privileges slip-stream needs in schema d8o of the destination {}: TRUNCATE on {hidden}, INSERT on d8o._slip_stream_tables, UPDATE on d8o._slip_stream_models\n  GRANT SELECT, INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA d8o TO d8o_user;\n",
            at(server, "d8o_user", "slip_dest")
        )
    );
}

#[test]
fn the_source_database_as_destination_is_d9() {
    let server = PgServer::shared();
    let (f, _slot) = with_source(server, "d9", "d9");
    let f = f.with_dest_url(&dest_url(server, "postgres", "slip"));
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr.lines().last().unwrap(),
        format!(
            "error: the destination {} is the source database: slip-stream never writes to the source. Use another database for the destination; one on the same server is fine",
            at(server, "postgres", "slip")
        )
    );
}

#[test]
fn a_latin1_destination_is_d10() {
    let server = PgServer::shared();
    server
        .admin()
        .batch_execute(
            "create database d10 encoding 'LATIN1' lc_collate 'C' lc_ctype 'C' template template0",
        )
        .unwrap();
    let source_encoding = show(server, "slip", "server_encoding");
    let (f, _slot) = with_source(server, "d10", "d10");
    let f = f.with_dest_url(&dest_url(server, "postgres", "d10"));
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr.lines().last().unwrap(),
        format!(
            "error: the destination {} has encoding LATIN1, which cannot hold every value the source's encoding {source_encoding} can: use a destination database with encoding UTF8",
            at(server, "postgres", "d10")
        )
    );
}

// ---- the checks against an existing copy (D11 to D17), and R6 ----

/// The usual source of an existing-copy test: table, publication, and slot
/// `name`, schema `name` in the destination.
fn simple(server: &PgServer, name: &str) -> (StreamFixture, Slot) {
    with_source(server, name, name)
}

/// Inserts one row, runs until the copy holds it, and stops cleanly.
fn copy_made(f: &StreamFixture, server: &PgServer, table: &str) {
    server
        .admin()
        .batch_execute(&format!("insert into public.{table} values (1, 'one')"))
        .unwrap();
    let run = f.spawn();
    wait_copy(server, table, table);
    let out = run.stop();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(0), "{:?}", out.stderr);
    wait_slot_inactive(server, table);
}

/// Waits until the copy `schema.copy` is live and equals the source table
/// `public.{table}`.
fn wait_copy(server: &PgServer, schema: &str, table: &str) {
    wait_phase(server, schema, "current", TIMEOUT);
    let expected = source_rows(server, &format!("public.{table}"), "id, note");
    wait_rows(
        || {
            copy_rows(
                server,
                "slip_dest",
                &format!("{schema}.{table}"),
                "id, note",
            )
        },
        &expected,
        TIMEOUT,
    );
}

/// The error line and what follows it: stderr starts with progress lines.
fn error_of(stderr: &str) -> String {
    let at = if stderr.starts_with("error: ") {
        0
    } else {
        stderr
            .find("\nerror: ")
            .map(|i| i + 1)
            .unwrap_or_else(|| panic!("{stderr}"))
    };
    stderr[at..].to_string()
}

/// The start-over text for copy `name` in schema `name` with slot `slot`.
fn start_over(name: &str, slot: &str) -> String {
    format!(
        "\n  To start over, in the destination:\n    DROP TABLE IF EXISTS {name}.{name}, {}, {name}._slip_stream_progress, {name}._slip_stream_tables, {name}._slip_stream_models, {name}._slip_stream_types, {name}._slip_stream_confirmed;\n  and on the source:\n    SELECT pg_drop_replication_slot('{slot}');\n    SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput');\n",
        hidden(name, name)
    )
}

#[test]
fn a_copy_of_another_stream_is_d11() {
    let server = PgServer::shared();
    let (f, _slot_a) = simple(server, "d11");
    // the copy is made with slot d11_a, then the fixture names slot d11_b
    let _a = Slot::logical(server, "d11_a");
    let _b = Slot::logical(server, "d11_b");
    let mut f = f;
    f.replace("slot = \"d11\"", "slot = \"d11_a\"");
    copy_made(&f, server, "d11");
    wait_slot_inactive(server, "d11_a");
    f.replace("slot = \"d11_a\"", "slot = \"d11_b\"");
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        "error: d11._slip_stream_progress was written for slot d11_a, but the source has slot d11_b\n"
    );
}

#[test]
fn another_timeline_is_d12() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d12");
    copy_made(&f, server, "d12");
    setup_dest(
        server,
        "update d12._slip_stream_progress set source_timeline = 2",
    );
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: the source is on timeline 1, but the copy in schema d12 was written on timeline 2: the source failed over or was restored, and the copy may hold changes the source no longer has.{}",
            start_over("d12", "d12")
        )
    );
}

#[test]
fn a_source_behind_the_copy_is_d13() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d13");
    copy_made(&f, server, "d13");
    setup_dest(
        server,
        "update d13._slip_stream_progress set position = 'FFFF/0'",
    );
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    let head = stderr
        .strip_prefix("error: the source's WAL ends at ")
        .and_then(|rest| rest.split_once(", ").map(|(head, _)| head))
        .unwrap_or_else(|| panic!("{stderr}"));
    head.parse::<Position>().unwrap();
    assert_eq!(
        stderr,
        format!(
            "error: the source's WAL ends at {head}, before the copy's position FFFF/0 in schema d13: the source has lost changes the copy holds, for example in a restore.{}",
            start_over("d13", "d13")
        )
    );
}

#[test]
fn a_slot_past_the_copy_is_d14() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d14");
    copy_made(&f, server, "d14");
    let position = progress(server, "d14").unwrap().position.unwrap();
    server
        .admin()
        .batch_execute("insert into public.d14 values (2, 'two')")
        .unwrap();
    server
        .admin()
        .batch_execute("select pg_replication_slot_advance('d14', pg_current_wal_flush_lsn())")
        .unwrap();
    let confirmed = confirmed_flush_lsn(server, "d14");
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: the source's slot has confirmed position {confirmed}, past the copy's position {position} in schema d14: the changes in between are missing from the copy.{}",
            start_over("d14", "d14")
        )
    );
}

#[test]
fn a_replaced_slot_is_d15() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d15");
    copy_made(&f, server, "d15");
    let mut admin = server.admin();
    admin
        .batch_execute(
            "create table public.d15_other (x int); insert into public.d15_other values (1)",
        )
        .unwrap();
    let fake: String = admin
        .query_one("select pg_current_wal_flush_lsn()::text", &[])
        .unwrap()
        .get(0);
    setup_dest(
        server,
        &format!(
            "delete from d15._slip_stream_confirmed;
             update d15._slip_stream_progress set slot_start = '0/1', position = '{fake}'"
        ),
    );
    let confirmed = confirmed_flush_lsn(server, "d15");
    let fake: Position = fake.parse().unwrap();
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: the source's slot has confirmed position {confirmed}, behind the copy's position {fake} in schema d15, at a position slip-stream never confirmed: the slot was most likely replaced, and continuing could skip changes.{}",
            start_over("d15", "d15")
        )
    );
}

#[test]
fn a_dropped_copy_is_d16() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d16");
    copy_made(&f, server, "d16");
    setup_dest(server, "drop table d16.d16");
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: schema d16 has _slip_stream_progress, but the copy d16.d16 is gone: someone dropped it.{}",
            start_over("d16", "d16")
        )
    );
}

#[test]
fn a_changed_copy_is_d17() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d17");
    copy_made(&f, server, "d17");
    setup_dest(server, "alter table d17.d17 alter column id type integer");
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: the copy d17.d17 does not match model d17: column id is integer in the copy but bigint in the model.{}",
            start_over("d17", "d17")
        )
    );
}

/// Runs until the fill waits to read the table, and stops there: the copy
/// is left hidden, in phase `filling`.
fn stopped_during_the_fill(f: &StreamFixture, server: &PgServer, table: &str) {
    let mut held = HeldReads::of(server, &format!("public.{table}"));
    let run = f.spawn();
    held.wait_for_the_fill(TIMEOUT);
    let out = run.stop();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(0), "{:?}", out.stderr);
    held.release();
    wait_slot_inactive(server, table);
    assert_eq!(progress(server, table).unwrap().phase, "filling");
}

#[test]
fn a_dropped_hidden_copy_is_d16() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d16_hidden");
    stopped_during_the_fill(&f, server, "d16_hidden");
    let table = hidden("d16_hidden", "d16_hidden");
    setup_dest(server, &format!("drop table {table}"));
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: schema d16_hidden has _slip_stream_progress, but the hidden copy {table} is gone: someone dropped it.{}",
            start_over("d16_hidden", "d16_hidden")
        )
    );
}

#[test]
fn a_changed_hidden_copy_is_d17() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d17_hidden");
    stopped_during_the_fill(&f, server, "d17_hidden");
    let table = hidden("d17_hidden", "d17_hidden");
    setup_dest(server, &format!("alter table {table} drop column note"));
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: the hidden copy {table} does not match model d17_hidden: the model has column note, which the copy does not.{}",
            start_over("d17_hidden", "d17_hidden")
        )
    );
}

#[test]
fn a_copy_from_slice_1_3_is_d19() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d19");
    // as slice 1.3 made them; it was written for another stream too, but D19
    // comes first
    setup_dest(
        server,
        "create schema d19;
         create table d19.d19 (id bigint, note text, primary key (id));
         create table d19._slip_stream_progress (version integer not null, source jsonb not null,
           source_timeline bigint not null, slot_start pg_lsn not null, position pg_lsn, last_commit_at timestamptz);
         create table d19._slip_stream_confirmed (position pg_lsn primary key, recorded_at timestamptz not null);
         insert into d19._slip_stream_progress values (1, '{\"slot\": \"other\"}', 1, '0/10', '0/20', now())",
    );
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: d19._slip_stream_progress was written by an earlier slip-stream (format version 1), which did not copy the rows the table already held, so the copy is missing every row that has not changed since its slot was made.{}",
            start_over("d19", "d19")
        )
    );
}

/// Two columns of one type swap their names while slip-stream is stopped. Every
/// name and type is as it was, and the copy holds each one's values under the
/// other's name.
#[test]
fn columns_that_swap_names_while_stopped_are_d21() {
    let server = PgServer::shared();
    server
        .admin()
        .batch_execute(
            "create table public.d21 (id bigint primary key, note text, other text);
             alter table public.d21 replica identity full;
             create publication d21 for table public.d21;",
        )
        .unwrap();
    let _slot = Slot::logical(server, "d21");
    let f = StreamFixture::postgres(server, "public.d21", "d21", "d21", "d21");
    copy_made(&f, server, "d21");
    server
        .admin()
        .batch_execute(
            "alter table public.d21 rename note to spare;
             alter table public.d21 rename other to note;
             alter table public.d21 rename spare to other;",
        )
        .unwrap();
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: public.d21 changed on the source since the copies were made: column `note` was replaced by another column of that name. The copies may hold rows that no longer match.{}",
            start_over("d21", "d21")
        )
    );
}

/// A table dropped and created again has other rows than the copy, though it
/// looks the same. The publication has to be told of the new one.
#[test]
fn a_table_made_again_while_stopped_is_d21() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "d21_again");
    copy_made(&f, server, "d21_again");
    server
        .admin()
        .batch_execute(
            "drop table public.d21_again;
             create table public.d21_again (id bigint primary key, note text);
             alter table public.d21_again replica identity full;
             alter publication d21_again add table public.d21_again;",
        )
        .unwrap();
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: public.d21_again changed on the source since the copies were made: it was dropped and created again. The copies may hold rows that no longer match.{}",
            start_over("d21_again", "d21_again")
        )
    );
}

/// The model is `select *`, which has the new column from the next start on.
#[test]
fn a_new_column_is_ignored_while_running() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "new_column");
    server
        .admin()
        .batch_execute("insert into public.new_column values (1, 'one')")
        .unwrap();
    let run = f.spawn();
    wait_copy(server, "new_column", "new_column");
    server
        .admin()
        .batch_execute(
            "alter table public.new_column add column extra int;
             insert into public.new_column values (2, 'two', 5);
             update public.new_column set note = 'uno' where id = 1;",
        )
        .unwrap();
    // the copy gets the later changes, and the run goes on
    wait_copy(server, "new_column", "new_column");
    let out = run.stop();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(0), "{:?}", out.stderr);
    let columns: Vec<String> = server
        .admin_db("slip_dest")
        .query(
            "select column_name::text from information_schema.columns
             where table_schema = 'new_column' and table_name = 'new_column'
             order by ordinal_position",
            &[],
        )
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(columns, ["id", "note"]);

    wait_slot_inactive(server, "new_column");
    let stderr = error_of(&failed(&f.run_binary(TIMEOUT)));
    assert_eq!(
        stderr,
        format!(
            "error: public.new_column changed on the source since the copies were made: the models now read column `extra`, which is new. The copies may hold rows that no longer match.{}",
            start_over("new_column", "new_column")
        )
    );
}

#[test]
fn a_column_retyped_while_running_is_r6_and_none_of_its_transaction_lands() {
    let server = PgServer::shared();
    let (f, _slot) = simple(server, "r6_type");
    server
        .admin()
        .batch_execute("insert into public.r6_type values (1, 'one')")
        .unwrap();
    let run = f.spawn();
    wait_copy(server, "r6_type", "r6_type");
    let held = progress(server, "r6_type");
    // the copy would hold note as text either way; the rows before the retype
    // are more than a batch, so some of them reach the destination first
    server
        .admin()
        .batch_execute(
            "update public.r6_type set note = 'uno' where id = 1;
             insert into public.r6_type select n, 'many' from generate_series(10, 1500) n;
             alter table public.r6_type alter column note type varchar(10);
             insert into public.r6_type values (2, 'two')",
        )
        .unwrap();
    let out = run.wait(TIMEOUT);
    let stderr = error_of(&failed(&out));
    assert_eq!(
        stderr,
        "error: public.r6_type: column note, which a model reads, was added, dropped, renamed, or given another type, and slot r6_type holds changes from before and after that. slip-stream follows column changes from slice 4.7.\n  To start over, recreate the slot on the source:\n    SELECT pg_drop_replication_slot('r6_type');\n    SELECT pg_create_logical_replication_slot('r6_type', 'pgoutput');\n  and start the destination over too: drop the copy and slip-stream's tables in a postgres destination's schema (docs/postgres-destination-setup.md, \"Starting over\"), or start a new file for a jsonl destination.\n"
    );
    let rows = copy_rows(server, "slip_dest", "r6_type.r6_type", "id, note");
    let before = [("1".to_string(), vec![Some("1".into()), Some("one".into())])];
    assert_eq!(rows, before.into());
    assert_eq!(progress(server, "r6_type"), held);
}

/// Inserts `rows` into `public.r`.
fn insert_r(server: &PgServer, rows: &str) {
    server
        .admin()
        .batch_execute(&format!("insert into public.r values {rows}"))
        .unwrap();
}

/// Waits until the copy `r.r` equals `public.r` and slot `r` has confirmed
/// the copy's position; returns that position.
fn copied_and_confirmed(server: &PgServer) -> Position {
    wait_copy(server, "r", "r");
    let position = progress(server, "r").unwrap().position.unwrap();
    assert_eq!(wait_confirmed(server, "r", position), position);
    position
}

/// A crash puts a slot back at the position Postgres last saved for it.
/// Postgres saves a logical slot when a confirmation moves its catalog_xmin
/// or restart_lsn, which only a RUNNING_XACTS record the slot has decoded
/// allows. Here that is the checkpoint's: the confirmation after it saves
/// the slot, and the later ones save nothing, since a new server's bgwriter
/// writes its first RUNNING_XACTS 15 s after it starts. The crash then puts
/// the slot behind the copy, at a position slip-stream confirmed.
#[test]
fn a_source_restarted_in_immediate_mode_resumes_without_a_false_d15() {
    let mut server = PgServer::start(&[], &[]);
    server
        .admin()
        .batch_execute(
            "create table public.r (id bigint primary key, note text);
             alter table public.r replica identity full;
             create publication r for table public.r;",
        )
        .unwrap();
    // no Slot guard: the crash would end its session, and the server goes
    // with the test anyway
    server
        .admin()
        .batch_execute("select pg_create_logical_replication_slot('r', 'pgoutput')")
        .unwrap();
    let slot_start = confirmed_flush_lsn(&server, "r");
    let f = StreamFixture::postgres(&server, "public.r", "r", "r", "r");
    let run = f.spawn();
    insert_r(&server, "(1, 'a'), (2, 'b')");
    copied_and_confirmed(&server);
    server.admin().batch_execute("checkpoint").unwrap();
    insert_r(&server, "(3, 'c')");
    copied_and_confirmed(&server);
    insert_r(&server, "(4, 'd')");
    let copy = copied_and_confirmed(&server);
    let out = run.stop();
    assert_eq!(out.status.code(), Some(0), "{:?}", out.stderr);
    wait_slot_inactive(&server, "r");
    let before = confirmed_flush_lsn(&server, "r");
    eprintln!("slot before the crash: {before}");
    server.restart_immediately();
    let after = confirmed_flush_lsn(&server, "r");
    eprintln!("slot after the crash: {after}");
    // the crash must have put the slot behind the copy, or D15 never had a
    // chance to fire, and past slot_start, so only the recorded position
    // keeps it quiet
    assert!(after < before, "slot {after} not behind {before}");
    assert!(after < copy, "slot {after} not behind the copy {copy}");
    assert!(
        after > slot_start,
        "slot {after} not past slot_start {slot_start}"
    );
    insert_r(&server, "(5, 'e'), (6, 'f')");
    let run = f.spawn();
    wait_copy(&server, "r", "r");
    let out = run.stop();
    assert_no_secrets(&out);
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(0), "{stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
    assert_eq!(copy_rows(&server, "slip_dest", "r.r", "id").len(), 6);
}
