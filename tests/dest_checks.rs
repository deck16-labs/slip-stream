//! The Postgres destination's startup checks (D1 to D10), each run through
//! the binary against a throwaway Postgres. The destination is database
//! `slip_dest` unless a test needs another.

mod support;

use std::process::Output;
use std::time::Duration;

use support::pg::{PG_PASSWORD, PgServer, free_port};
use support::stream::{Slot, StreamFixture, dest_url};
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

/// Task 9 deletes this test: the copy is written from then on.
#[test]
fn a_destination_that_passes_its_checks_is_still_refused() {
    let server = PgServer::shared();
    let (f, _slot) = with_source(server, "refused_ok", "refused_ok");
    let version = show(server, "slip", "server_version");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "info: connected to the destination {dest} (Postgres {version})\n\
             info: destination checks passed for schema refused_ok\n\
             info: connected to {source} (Postgres {version})\n\
             info: source checks passed for public.refused_ok, publication refused_ok, slot refused_ok\n\
             error: [destination.out] is a postgres destination, which slip-stream cannot write to yet: use a jsonl destination\n",
            dest = at(server, "postgres", "slip_dest"),
            source = at(server, "postgres", "slip"),
        )
    );
    let schemas: i64 = server
        .admin_db("slip_dest")
        .query_one(
            "select count(*) from pg_namespace where nspname = 'refused_ok'",
            &[],
        )
        .unwrap()
        .get(0);
    assert_eq!(schemas, 0, "the check created the schema");
}
