//! The source's startup checks, each run through the binary against a
//! throwaway Postgres.

mod support;

use std::process::{Child, Command, Output, Stdio};
use std::thread;
use std::time::{Duration, Instant};

use slip_stream::change::ValueKind;
use slip_stream::position::Position;
use slip_stream::source::Source;
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::postgres::lsn;
use support::pg::{PG_PASSWORD, PgServer, free_port};
use support::stream::{StreamFixture, replay, wait_for, wait_slot_inactive};
use support::*;

const TIMEOUT: Duration = Duration::from_secs(30);

/// Asserts exit code 1 and no secrets, and returns stderr.
fn failed(out: &Output) -> String {
    assert_no_secrets(out);
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert_eq!(out.status.code(), Some(1), "stderr: {stderr}");
    stderr
}

/// Runs `sql` as the superuser in database `slip`.
fn setup(server: &PgServer, sql: &str) {
    server.admin().batch_execute(sql).unwrap();
}

/// Table `t`, which passes the table checks, and publication `p` for it.
fn table_and_publication(server: &PgServer, t: &str, p: &str) {
    setup(
        server,
        &format!(
            "create table {t} (id bigint primary key, note text);
             alter table {t} replica identity full;
             create publication {p} for table {t};"
        ),
    );
}

/// A replication slot, dropped when this goes out of scope, even when the
/// test fails, so the shared server does not keep WAL for it.
struct Slot {
    admin: ::postgres::Client,
    name: String,
}

impl Slot {
    /// Runs `create`, such as `pg_create_physical_replication_slot('s')`,
    /// over `admin`, which then drops the slot.
    fn new(mut admin: ::postgres::Client, name: &str, create: &str) -> Slot {
        admin.batch_execute(&format!("select {create}")).unwrap();
        Slot {
            admin,
            name: name.to_string(),
        }
    }

    /// A pgoutput slot in database `slip`.
    fn logical(server: &PgServer, name: &str) -> Slot {
        let create = format!("pg_create_logical_replication_slot('{name}', 'pgoutput')");
        Slot::new(server.admin(), name, &create)
    }
}

impl Drop for Slot {
    fn drop(&mut self) {
        // a process that just let go of the slot may hold it a moment longer
        for _ in 0..50 {
            let dropped = self
                .admin
                .execute("select pg_drop_replication_slot($1)", &[&self.name]);
            if dropped.is_ok() {
                return;
            }
            thread::sleep(Duration::from_millis(100));
        }
    }
}

/// A child process, killed and reaped when this goes out of scope.
struct Running(Child);

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Loads `f`'s pipeline and runs the source's checks in this process, as
/// `slip-stream run` would; panics if they fail.
fn connect(f: &StreamFixture) -> PostgresSource {
    let pipeline = f.load().unwrap();
    let SourceKind::Postgres(config) = &pipeline.source.kind;
    let runtime = tokio::runtime::Runtime::new().unwrap();
    runtime
        .block_on(PostgresSource::connect(config, &pipeline.models))
        .unwrap()
}

/// The slot's `confirmed_flush_lsn`.
fn confirmed_flush_lsn(server: &PgServer, slot: &str) -> Position {
    let text: String = server
        .admin()
        .query_one(
            "select confirmed_flush_lsn::text from pg_replication_slots where slot_name = $1",
            &[&slot],
        )
        .unwrap()
        .get(0);
    lsn::parse(&text).unwrap()
}

#[test]
fn refused_connection_is_s1() {
    let server = PgServer::shared();
    let mut f = StreamFixture::new(server, "s1_refused", "s1_refused", "s1_refused");
    let port = free_port();
    f.replace(
        &format!("port = {}", server.port),
        &format!("port = {port}"),
    );
    let stderr = failed(&f.run_binary(TIMEOUT));
    let expected = format!("error: cannot connect to postgres@127.0.0.1:{port}/slip: ");
    assert!(stderr.starts_with(&expected), "{stderr}");
}

#[test]
fn tls_failure_is_s1() {
    let mut f = StreamFixture::new(PgServer::shared(), "s1_tls", "s1_tls", "s1_tls");
    f.replace("sslmode = \"disable\"", "sslmode = \"require\"");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.starts_with("error: cannot connect to"), "{stderr}");
}

#[test]
fn wrong_password_is_s2() {
    let mut f = StreamFixture::new(PgServer::shared(), "s2", "s2", "s2");
    f.set_env("SLIP_TEST_PG_PASSWORD", "hunter2");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("rejected the login: password authentication failed"),
        "{stderr}"
    );
}

#[test]
fn role_without_replication_is_s3() {
    let server = PgServer::shared();
    server
        .admin()
        .batch_execute(&format!(
            "create role norepl login password '{PG_PASSWORD}'"
        ))
        .unwrap();
    let mut f = StreamFixture::new(server, "s3", "s3", "s3");
    f.replace("user = \"postgres\"", "user = \"norepl\"");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("ALTER ROLE norepl WITH REPLICATION;"),
        "{stderr}"
    );
}

#[test]
fn wal_level_replica_is_s5() {
    let server = PgServer::start(&[], &[("wal_level", "replica")]);
    let f = StreamFixture::new(&server, "s5", "s5", "s5");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("has wal_level = replica"), "{stderr}");
}

#[test]
fn missing_table_is_s6_with_a_near_name() {
    let server = PgServer::shared();
    setup(server, "create table orders (id bigint primary key)");
    let f = StreamFixture::new(server, "public.ordrs", "s6", "s6");
    // S10 would come too, but its step names a table that is not there
    assert_eq!(
        failed(&f.run_binary(TIMEOUT)),
        format!(
            "error: 1 model has problems\n  {} line 1: table public.ordrs does not exist in database slip (did you mean public.orders?)\n",
            f.path("models/ordrs.sql").display()
        )
    );
}

#[test]
fn a_view_is_s7() {
    let server = PgServer::shared();
    setup(server, "create view s7_view as select 1 as id");
    let f = StreamFixture::new(server, "s7_view", "s7_view", "s7_view");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("public.s7_view is a view; slip-stream follows ordinary tables only"),
        "{stderr}"
    );
}

#[test]
fn a_partitioned_table_is_s7() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s7_parted (id bigint primary key) partition by range (id);
         create table s7_part partition of s7_parted for values from (0) to (10);",
    );
    let f = StreamFixture::new(server, "s7_parted", "s7_parted", "s7_parted");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("public.s7_parted is a partitioned table;"),
        "{stderr}"
    );
    // and one of its partitions
    let f = StreamFixture::new(server, "s7_part", "s7_part", "s7_part");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("public.s7_part is a partition;"),
        "{stderr}"
    );
}

#[test]
fn a_table_without_a_key_is_s8() {
    let server = PgServer::shared();
    setup(server, "create table s8_nokey (id bigint, n int)");
    let f = StreamFixture::new(server, "s8_nokey", "s8_nokey", "s8_nokey");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("public.s8_nokey has no key"), "{stderr}");
}

#[test]
fn replica_identity_nothing_is_s8() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s8_nothing (id bigint primary key, n int);
         alter table s8_nothing replica identity nothing;",
    );
    let f = StreamFixture::new(server, "s8_nothing", "s8_nothing", "s8_nothing");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("ALTER TABLE public.s8_nothing REPLICA IDENTITY DEFAULT;"),
        "{stderr}"
    );
}

/// Dropping the index a replica identity names leaves the identity on
/// "index", with no index. A primary key alone does not fix that.
#[test]
fn a_dropped_identity_index_is_s8() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s8_gone (id bigint primary key, ref bigint not null);
         create unique index s8_gone_ref on s8_gone (ref);
         alter table s8_gone replica identity using index s8_gone_ref;
         drop index s8_gone_ref;
         create table s8_gone_nopk (ref bigint not null);
         create unique index s8_gone_nopk_ref on s8_gone_nopk (ref);
         alter table s8_gone_nopk replica identity using index s8_gone_nopk_ref;
         drop index s8_gone_nopk_ref;",
    );
    let f = StreamFixture::new(server, "s8_gone", "s8_gone", "s8_gone");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(
            "error: public.s8_gone has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.s8_gone REPLICA IDENTITY DEFAULT;\n"
        ),
        "{stderr}"
    );

    let f = StreamFixture::new(server, "s8_gone_nopk", "s8_gone_nopk", "s8_gone_nopk");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.ends_with(
            "error: public.s8_gone_nopk has no key: its replica identity index no longer exists, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.s8_gone_nopk REPLICA IDENTITY DEFAULT;\n  ALTER TABLE public.s8_gone_nopk ADD PRIMARY KEY (<columns>);\n"
        ),
        "{stderr}"
    );
}

#[test]
fn large_values_without_full_is_s9() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s9_large (id bigint primary key, n int, note text)",
    );
    let f = StreamFixture::new(server, "s9_large", "s9_large", "s9_large");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("(note)"), "{stderr}");
    assert!(
        stderr.contains("ALTER TABLE public.s9_large REPLICA IDENTITY FULL;"),
        "{stderr}"
    );
    assert!(!stderr.contains("ADD PRIMARY KEY"), "{stderr}");
}

#[test]
fn large_values_nobody_reads_are_fine() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s9_read (id bigint primary key, n int, note text, body text)",
    );
    let mut f = StreamFixture::new(server, "s9_read", "s9_read", "s9_read");
    // a column that is only filtered by is read too
    f.with_models(&[("m", "select id, n from s9_read where body is null")]);
    assert_eq!(
        failed(&f.run_binary(TIMEOUT)),
        "error: public.s9_read has columns that can hold large values (body); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n  ALTER TABLE public.s9_read REPLICA IDENTITY FULL;\n  If slot s9_read already exists, drop and recreate it after this change.\n"
    );

    // past S9, to S10
    f.with_models(&[
        ("m", "select id, n from s9_read"),
        (
            "through_a_star",
            "with s as (select * from s9_read) select id from s",
        ),
    ]);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.starts_with("error: publication s9_read does not exist\n"),
        "{stderr}"
    );
}

#[test]
fn large_values_on_an_index_identity_asks_for_a_primary_key() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s9_index (id bigint not null, note text);
         create unique index s9_index_id on s9_index (id);
         alter table s9_index replica identity using index s9_index_id;",
    );
    let f = StreamFixture::new(server, "s9_index", "s9_index", "s9_index");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains(
            "ALTER TABLE public.s9_index ADD PRIMARY KEY USING INDEX s9_index_id;\n  ALTER TABLE public.s9_index REPLICA IDENTITY FULL;"
        ),
        "{stderr}"
    );
}

/// Runs the statements of a message on one connection, as a person does who pastes
/// them into a session: some come in a transaction. After each, `check` gets it.
/// Returns how many there were.
fn run_the_steps(server: &PgServer, message: &str, mut check: impl FnMut(&str)) -> usize {
    let mut session = server.admin();
    let statements = message.lines().map(str::trim);
    let statements: Vec<&str> = statements.filter(|line| line.ends_with(';')).collect();
    for statement in &statements {
        session.batch_execute(statement).unwrap();
        check(statement);
    }
    statements.len()
}

/// Runs what slip-stream prints, statement by statement, until only the slot is
/// missing, then starts it. `table`, whose rows are 1 and 2, takes updates and
/// deletes after each statement. Returns the messages.
fn follow_the_steps(server: &PgServer, f: &StreamFixture, table: &str) -> Vec<String> {
    let mut messages = Vec::new();
    loop {
        let stderr = failed(&f.run_binary(TIMEOUT));
        let error = stderr[stderr.find("error: ").unwrap()..].to_string();
        if error.starts_with("error: replication slot ") {
            break;
        }
        let ran = run_the_steps(server, &error, |statement| {
            takes_changes(server, table, statement);
        });
        assert!(ran > 0, "no statement to run: {error}");
        messages.push(error);
        assert!(messages.len() < 4, "the steps lead nowhere: {messages:#?}");
    }
    let _slot = Slot::logical(server, table);
    connect(f);
    messages
}

/// The owner's own updates and deletes on `table` go on working after `what`.
fn takes_changes(server: &PgServer, table: &str, what: &str) {
    let changes = format!(
        "begin; update {table} set n = n + 1 where n = 1; delete from {table} where n = 2; rollback"
    );
    let changed = server.admin().batch_execute(&changes);
    changed.unwrap_or_else(|error| panic!("after `{what}`: {:?}", error.as_db_error()));
}

/// Why S9 and S13 print a transaction.
const ONE_TRANSACTION: &str = "  Run BEGIN to COMMIT as one transaction: a change made between DROP and ADD would otherwise never be sent.\n";

/// What a message says when its steps make this publication, or these, send generated
/// columns.
fn others_get_them(publications: &str) -> String {
    format!(
        "  Other programs may read {publications}: check first that they can take the generated columns.\n"
    )
}

/// S13 for `public.{table}`, whose publication has its name and `what`. With a reason,
/// its steps publish the generated columns first.
fn s13(table: &str, what: &str, why: &str) -> String {
    let (first, why, others) = match why {
        "" => Default::default(),
        _ => (
            format!("  ALTER PUBLICATION {table} SET (publish_generated_columns = stored);\n"),
            format!("  Keep this order: {why}.\n"),
            others_get_them(table),
        ),
    };
    format!(
        "publication {table} has {what} for public.{table}; slip-stream needs the whole table, without a row filter or a column list\n{first}  BEGIN;\n  ALTER PUBLICATION {table} DROP TABLE public.{table};\n  ALTER PUBLICATION {table} ADD TABLE public.{table};\n  COMMIT;\n{why}{ONE_TRANSACTION}{others}  If slip-stream has copied the table already, start over after these steps (docs/postgres-destination-setup.md, \"Starting over\"): changes made while the publication had {what} may be missing from the copy.\n"
    )
}

/// S9 for `public.{table}`, which reads `note`, with these steps.
fn s9(table: &str, steps: &str) -> String {
    format!(
        "error: public.{table} has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL\n{steps}  If slot {table} already exists, drop and recreate it after this change.\n"
    )
}

/// From 18 on, Postgres refuses updates and deletes on a published table that is
/// `REPLICA IDENTITY FULL` when a publication leaves out one of its generated
/// columns, also one that no model reads.
#[test]
fn s9s_steps_publish_generated_columns_before_full() {
    let server = PgServer::shared();
    let refuses = server.version_num >= 180000;
    let table = |t: &str, more: &str| {
        setup(
            server,
            &format!(
                "create table {t} (id bigint primary key, n int, note text, g int generated always as (n * 2) stored);
                 insert into {t} values (1, 1, 'a'), (2, 2, 'b'); {}",
                more.replace("{t}", t)
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, note from {t}"))]);
        f
    };
    let full = |t: &str| format!("  ALTER TABLE public.{t} REPLICA IDENTITY FULL;\n");
    let publish =
        |p: &str| format!("  ALTER PUBLICATION {p} SET (publish_generated_columns = stored);\n");
    let why = "  Keep this order: once the table is FULL, Postgres refuses every UPDATE and DELETE on it while a publication that has it leaves out a generated column (g).\n";

    let f = table("s9_stored", "create publication {t} for table {t}");
    let steps = match refuses {
        true => publish("s9_stored") + &full("s9_stored") + why + &others_get_them("s9_stored"),
        false => full("s9_stored"),
    };
    let messages = follow_the_steps(server, &f, "s9_stored");
    assert_eq!(messages, [s9("s9_stored", &steps)]);

    // one that is published already needs nothing first
    if refuses {
        let f = table(
            "s9_sent",
            "create publication {t} for table {t} with (publish_generated_columns = stored)",
        );
        let messages = follow_the_steps(server, &f, "s9_sent");
        assert_eq!(messages, [s9("s9_sent", &full("s9_sent"))]);
    }

    // without a publication, the one that S10 makes must do it
    let f = table("s9_unpublished", "");
    let messages = follow_the_steps(server, &f, "s9_unpublished");
    let (setting, why_there) = match refuses {
        true => (
            " WITH (publish_generated_columns = stored)",
            "  Without that setting, Postgres would refuse every UPDATE and DELETE on these tables, which are REPLICA IDENTITY FULL and have generated columns: public.s9_unpublished.\n",
        ),
        false => ("", ""),
    };
    assert_eq!(
        messages,
        [
            s9("s9_unpublished", &full("s9_unpublished")),
            format!(
                "error: publication s9_unpublished does not exist\n  CREATE PUBLICATION s9_unpublished FOR TABLE public.s9_unpublished{setting};\n{why_there}  If slot s9_unpublished already exists, drop and recreate it after creating the publication.\n"
            )
        ]
    );

    // another program's publications count as much; not one of inserts only
    let f = table(
        "s9_shared",
        "create publication {t} for table {t}; create publication \"{t} B\" for table {t};
         create publication {t}_c for table {t} with (publish = 'insert')",
    );
    let steps = match refuses {
        true => {
            publish("s9_shared")
                + &publish("\"s9_shared B\"")
                + &full("s9_shared")
                + why
                + &others_get_them("s9_shared, s9_shared B")
        }
        false => full("s9_shared"),
    };
    let messages = follow_the_steps(server, &f, "s9_shared");
    assert_eq!(messages, [s9("s9_shared", &steps)]);
}

/// S9 for `public.{table}`, which reads `note` and cannot be `FULL`.
fn s9_never(table: &str, why: &str, way_on: &str) -> String {
    format!(
        "error: public.{table} has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL. This one cannot have that: {why}, so Postgres would then refuse every UPDATE and DELETE on it.\n  {way_on}\n"
    )
}

/// No step can help here, so S9 names none.
#[test]
fn s9_does_not_ask_for_full_where_that_would_stop_the_tables_changes() {
    let server = PgServer::shared();
    let refused = |t: &str, setup_sql: &str, expected: String| {
        setup(server, &setup_sql.replace("{t}", t));
        setup(
            server,
            &format!("insert into {t} (id, n, note) values (1, 1, 'a'), (2, 2, 'b')"),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, note from {t}"))]);
        assert_eq!(failed(&f.run_binary(TIMEOUT)), expected);
        // it is right
        let full = format!("alter table {t} replica identity full");
        let update = format!("begin; {full}; update {t} set n = 3; rollback");
        let error = server.admin().batch_execute(&update).unwrap_err();
        let error = error.as_db_error().unwrap().message().to_string();
        assert_eq!(error, format!("cannot update table \"{t}\""));
        // and its way on works
        f.with_models(&[("m", &format!("select id, n from {t}"))]);
        let _slot = Slot::logical(server, t);
        connect(&f);
        takes_changes(server, t, "the way on");
    };
    if server.version_num >= 180000 {
        refused(
            "s9_virtual",
            "create table {t} (id bigint primary key, n int, note text, g int generated always as (n * 2) virtual);
             create publication {t} for table {t} with (publish_generated_columns = stored)",
            s9_never(
                "s9_virtual",
                "no publication can publish its virtual generated column g",
                "Leave note out of the models that read this table.",
            ),
        );
    }
    // a list does it, also one that names every column
    if server.version_num >= 150000 {
        for (t, list) in [("s9_list", "id, n"), ("s9_whole_list", "id, n, note")] {
            refused(
                t,
                &format!(
                    "create table {{t}} (id bigint primary key, n int, note text);
                     create publication {{t}} for table {{t}};
                     create publication {{t}}_other for table {{t}} ({list})"
                ),
                s9_never(
                    t,
                    &format!("publication {t}_other has a column list for it"),
                    &format!(
                        "Leave note out of the models that read this table, or have publication {t}_other publish it without a column list."
                    ),
                ),
            );
        }
    }

    // a key cannot be left out
    if server.version_num >= 180000 {
        let t = "s9_virtual_key";
        setup(
            server,
            &format!(
                "create table {t} (code text primary key, n int, note text, g int generated always as (n * 2) virtual)"
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select code, n from {t}"))]);
        let expected = s9_never(
            t,
            "no publication can publish its virtual generated column g",
            "slip-stream cannot follow this table yet, because its key has code.",
        );
        assert_eq!(
            failed(&f.run_binary(TIMEOUT)),
            expected.replace("(note)", "(code)")
        );
    }
}

/// The other way on that S9 names: the other publication gives up its column list.
#[test]
fn s9s_way_on_through_another_publication_keeps_the_tables_changes_going() {
    let server = PgServer::shared();
    if server.version_num < 150000 {
        return;
    }
    let plain = "id bigint primary key, n int, note text";
    let in_key = "id bigint, n int, note text, g bigint generated always as (id * 2) stored, primary key (id, g)";
    let mut cases = vec![("s9_unlist", plain, "id, n, note", "id, note", "")];
    if server.version_num >= 180000 {
        // the list alone publishes the key's generated column
        let sent = "with (publish_generated_columns = stored)";
        cases.push((
            "s9_unlist_key",
            in_key,
            "id, n, note, g",
            "id, g, note",
            sent,
        ));
    }
    for (t, columns, list, read, sent) in cases {
        let other = format!("{t}_other");
        setup(
            server,
            &format!(
                "create table {t} ({columns});
                 insert into {t} (id, n, note) values (1, 1, 'a'), (2, 2, 'b');
                 create publication {t} for table {t} {sent};
                 create publication {other} for table {t} ({list})"
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select {read} from {t}"))]);
        let whole = format!(
            "BEGIN;\nALTER PUBLICATION {other} DROP TABLE {t};\nALTER PUBLICATION {other} ADD TABLE {t};\nCOMMIT;"
        );
        let (way_on, steps) = match sent {
            "" => (
                format!("have publication {other} publish it without a column list"),
                whole,
            ),
            _ => (
                format!(
                    "set publish_generated_columns = stored on publication {other}, then have it publish the table without a column list"
                ),
                format!(
                    "ALTER PUBLICATION {other} SET (publish_generated_columns = stored);\n{whole}"
                ),
            ),
        };
        let mut expected = s9_never(
            t,
            &format!("publication {other} has a column list for it"),
            &format!("Leave note out of the models that read this table, or {way_on}."),
        );
        if !sent.is_empty() {
            expected += &others_get_them(&other);
        }
        assert_eq!(failed(&f.run_binary(TIMEOUT)), expected);
        run_the_steps(server, &steps, |statement| {
            takes_changes(server, t, statement);
        });
        follow_the_steps(server, &f, t);
    }
}

/// A table can be `REPLICA IDENTITY FULL` long before anything publishes it. From
/// 18 on it takes no updates and deletes once it is published, if it has a
/// generated column that the publication leaves out.
#[test]
fn the_steps_that_publish_a_full_table_keep_its_changes_going() {
    let server = PgServer::shared();
    let refuses = server.version_num >= 180000;
    // `more` makes the publication, if there is one
    let table = |t: &str, generated: &str, columns: &str, more: &str| {
        setup(
            server,
            &format!(
                "create table {t} (id bigint primary key, n int, note text, g int generated always as (n * 2) {generated});
                 alter table {t} replica identity full;
                 insert into {t} values (1, 1, 'a'), (2, 2, 'b');
                 create table {t}_other (id int primary key); {}",
                more.replace("{t}", t)
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select {columns} from {t}"))]);
        f
    };
    let other = "create publication {t} for table {t}_other";
    let add = |t: &str| format!("  ALTER PUBLICATION {t} ADD TABLE public.{t};\n");
    let identity = |t: &str| format!("  ALTER TABLE public.{t} REPLICA IDENTITY DEFAULT;\n");
    let s12 = |t: &str, steps: &str| {
        format!("error: publication {t} does not include public.{t}\n{steps}")
    };

    // a stored one: the publication can send it
    let t = "s12_stored";
    let f = table(t, "stored", "id, note", other);
    let steps = match refuses {
        true => {
            format!("  ALTER PUBLICATION {t} SET (publish_generated_columns = stored);\n")
                + &add(t)
                + "  Keep this order: the table is REPLICA IDENTITY FULL, and Postgres refuses every UPDATE and DELETE on it while a publication that has it leaves out a generated column (g).\n"
                + &others_get_them(t)
        }
        false => add(t),
    };
    assert_eq!(follow_the_steps(server, &f, t), [s12(t, &steps)]);
    if !refuses {
        return;
    }
    let t = "s12_stored_sent";
    let sent = format!("{other} with (publish_generated_columns = stored)");
    let f = table(t, "stored", "id, note", &sent);
    assert_eq!(follow_the_steps(server, &f, t), [s12(t, &add(t))]);

    // a virtual one, on a table that needs no `FULL`
    let t = "s12_virtual";
    let f = table(t, "virtual", "id, n", other);
    let steps = identity(t)
        + &add(t)
        + "  Keep this order: the table is REPLICA IDENTITY FULL, and no publication can publish its virtual generated column g, so Postgres would refuse every UPDATE and DELETE on it.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n";
    assert_eq!(follow_the_steps(server, &f, t), [s12(t, &steps)]);

    let t = "s10_virtual";
    let f = table(t, "virtual", "id, n", "");
    assert_eq!(
        follow_the_steps(server, &f, t),
        [format!(
            "error: publication {t} does not exist\n{}  CREATE PUBLICATION {t} FOR TABLE public.{t};\n  Keep this order: Postgres would refuse every UPDATE and DELETE on these tables, which are REPLICA IDENTITY FULL and have virtual generated columns, once they are published: public.{t}.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n  If slot {t} already exists, drop and recreate it after creating the publication.\n",
            identity(t)
        )]
    );

    // and on one that does: no step helps
    for (t, more) in [("s12_never", other), ("s10_never", "")] {
        let mut f = table(t, "virtual", "id, note", more);
        assert_eq!(
            failed(&f.run_binary(TIMEOUT)),
            format!(
                "error: public.{t} has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL. It has that now, and must not be published with it: no publication can publish its virtual generated column g, so Postgres would then refuse every UPDATE and DELETE on it.\n  Leave note out of the models that read this table.\n"
            )
        );
        f.with_models(&[("m", &format!("select id, n from {t}"))]);
        assert_eq!(follow_the_steps(server, &f, t).len(), 1);
    }

    // what a refused model reads is not known, so its own problem comes first
    let t = "s12_unknown";
    let mut f = table(t, "virtual", "id, nothing", other);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("`nothing`"), "{stderr}");
    assert!(!stderr.contains("PUBLICATION"), "{stderr}");
    f.with_models(&[("m", &format!("select id from {t}"))]);
    assert_eq!(follow_the_steps(server, &f, t).len(), 1);
}

/// From 18 on, Postgres also refuses updates and deletes on a table whose key has a
/// generated column that a publication leaves out, whether it is `FULL` or not.
#[test]
fn the_steps_that_publish_a_table_send_its_keys_generated_columns() {
    let server = PgServer::shared();
    let refuses = server.version_num >= 180000;
    // `rest` ends the table's definition, and `more` makes the publication, if
    // there is one
    let table = |t: &str, rest: &str, more: &str| {
        setup(
            server,
            &format!(
                "create table {t} (id bigint not null, n int, g bigint not null generated always as (id * 2) stored, {rest};
                 insert into {t} (id, n) values (1, 1), (2, 2);
                 create table {t}_other (id int primary key); {more}",
            )
            .replace("{t}", t),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, g, n from {t}"))]);
        f
    };
    let primary = "primary key (id, g))";
    let index = "h int); create unique index {t}_g on {t} (g); alter table {t} replica identity using index {t}_g";
    let hidden = "v int generated always as (n * 2) virtual, primary key (id, g)); alter table {t} replica identity full";
    let other = "create publication {t} for table {t}_other";
    let set =
        |t: &str| format!("  ALTER PUBLICATION {t} SET (publish_generated_columns = stored);\n");
    let add = |t: &str| format!("  ALTER PUBLICATION {t} ADD TABLE public.{t};\n");

    // S12, beside the model's own problem: the publication does not send `g` yet
    for (t, rest) in [("s12_key", primary), ("s12_key_index", index)] {
        let f = table(t, rest, other);
        let steps = match refuses {
            true => {
                set(t)
                    + &add(t)
                    + "  Keep this order: Postgres refuses every UPDATE and DELETE on the table while a publication that has it leaves out a generated column of its key (g).\n"
                    + &others_get_them(t)
            }
            false => add(t),
        };
        let s12 = format!("publication {t} does not include public.{t}\n{steps}");
        let s12 = format!(
            "\n1 table has problems\n  {}\n",
            s12.trim_end().replace('\n', "\n  ")
        );
        if refuses {
            let messages = follow_the_steps(server, &f, t);
            assert_eq!(messages.len(), 1, "{messages:#?}");
            assert!(messages[0].ends_with(&s12), "{messages:#?}");
        } else {
            // slip-stream cannot follow it, but its step does no harm
            let stderr = failed(&f.run_binary(TIMEOUT));
            assert!(stderr.ends_with(&s12), "{stderr}");
            run_the_steps(server, &stderr, |statement| {
                takes_changes(server, t, statement);
            });
        }
    }
    if !refuses {
        return;
    }

    let s10 = |t: &str, first: &str, why: &str| {
        format!(
            "error: publication {t} does not exist\n{first}  CREATE PUBLICATION {t} FOR TABLE public.{t} WITH (publish_generated_columns = stored);\n  Without that setting, Postgres would refuse every UPDATE and DELETE on these tables, whose keys have generated columns: public.{t}.\n{why}  If slot {t} already exists, drop and recreate it after creating the publication.\n"
        )
    };
    for (t, rest) in [("s10_key", primary), ("s10_key_index", index)] {
        let f = table(t, rest, "");
        assert_eq!(follow_the_steps(server, &f, t), [s10(t, "", "")]);
    }

    // `FULL` with a virtual one as well: once it has the default identity, the key
    // still counts
    let t = "s10_key_virtual";
    let f = table(t, hidden, "");
    let identity = |t: &str| format!("  ALTER TABLE public.{t} REPLICA IDENTITY DEFAULT;\n");
    let why = format!(
        "  Keep this order: Postgres would refuse every UPDATE and DELETE on these tables, which are REPLICA IDENTITY FULL and have virtual generated columns, once they are published: public.{t}.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n"
    );
    assert_eq!(
        follow_the_steps(server, &f, t),
        [s10(t, &identity(t), &why)]
    );

    // with a publication, the model's own problem comes first, and its step is the
    // setting
    let t = "s12_key_virtual";
    let f = table(t, hidden, other);
    let stderr = failed(&f.run_binary(TIMEOUT));
    let setting = format!("ALTER PUBLICATION {t} SET (publish_generated_columns = stored)");
    assert!(stderr.ends_with(&format!("{setting}\n")), "{stderr}");
    setup(server, &setting);
    let messages = follow_the_steps(server, &f, t);
    assert_eq!(
        messages,
        [format!(
            "error: publication {t} does not include public.{t}\n{}{}  Keep this order: the table is REPLICA IDENTITY FULL, and no publication can publish its virtual generated column v, so Postgres would refuse every UPDATE and DELETE on it.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n",
            identity(t),
            add(t)
        )]
    );
}

/// S8's message with one of its two ways to a key filled in, and without the other.
fn fill_in(message: &str, blank: &str, value: &str) -> String {
    let lines = message.lines();
    let lines = lines.filter(|line| !line.contains('<') || line.contains(blank));
    let lines = lines.map(|line| line.replace(blank, value).replace("or: ", ""));
    lines.collect::<Vec<_>>().join("\n")
}

/// Postgres takes no updates and deletes on a published table without a key. S8's
/// steps have blanks to fill in, so whoever pastes the whole message runs only the
/// statements that have none.
#[test]
fn a_table_is_not_published_before_it_has_a_key() {
    let server = PgServer::shared();
    for (t, blank, value) in [
        ("s8_columns", "<columns>", "id"),
        ("s8_index", "<unique index>", "s8_index_id"),
    ] {
        setup(
            server,
            &format!(
                "create table {t} (id bigint not null, n int); insert into {t} values (1, 1), (2, 2);
                 create unique index {t}_id on {t} (id);
                 create table {t}_other (id int primary key); create publication {t} for table {t}_other"
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, n from {t}"))]);
        let stderr = failed(&f.run_binary(TIMEOUT));
        for statement in steps(&stderr).lines() {
            let _ = server.admin().batch_execute(statement);
            takes_changes(server, t, statement);
        }
        assert_eq!(
            stderr,
            format!(
                "error: public.{t} has no key: it needs a primary key, or a replica identity that names a unique index\n  ALTER TABLE public.{t} ADD PRIMARY KEY (<columns>);\n  or: ALTER TABLE public.{t} REPLICA IDENTITY USING INDEX <unique index>;\n"
            )
        );
        let ran = run_the_steps(server, &fill_in(&stderr, blank, value), |statement| {
            takes_changes(server, t, statement);
        });
        assert_eq!(ran, 1);
        let messages = follow_the_steps(server, &f, t);
        assert_eq!(
            messages,
            [format!(
                "error: publication {t} does not include public.{t}\n  ALTER PUBLICATION {t} ADD TABLE public.{t};\n"
            )]
        );
    }

    // with `FULL` it takes them without a key, so nothing has to wait
    let t = "s8_full";
    setup(
        server,
        &format!(
            "create table {t} (id bigint not null, n int); insert into {t} values (1, 1), (2, 2);
             alter table {t} replica identity full;
             create table {t}_other (id int primary key); create publication {t} for table {t}_other"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[("m", &format!("select id, n from {t}"))]);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("ADD TABLE"), "{stderr}");
    run_the_steps(server, &fill_in(&stderr, "<columns>", "id"), |statement| {
        takes_changes(server, t, statement)
    });
    follow_the_steps(server, &f, t);
}

/// A deferrable primary key is no replica identity to Postgres, so a table that has
/// no other takes no updates and deletes once it is published. The messages come in
/// one list, and nothing says to begin with the first.
#[test]
fn a_table_is_not_published_before_its_key_is_immediate() {
    let server = PgServer::shared();
    let other =
        "create table {t}_other (id int primary key); create publication {t} for table {t}_other";
    let mut cases = vec![("s24_s12", "", other), ("s24_s10", "", "")];
    if server.version_num >= 180000 {
        // S10 and S12 first give this one the default identity, which is its key
        let v = ", v int generated always as (n * 2) virtual";
        cases.push(("s24_s12_virtual", v, other));
        cases.push(("s24_s10_virtual", v, ""));
    }
    for (t, more, publication) in cases {
        let identity = if more.is_empty() { "default" } else { "full" };
        setup(
            server,
            &format!(
                "create table {t} (id bigint, n int{more}, primary key (id) deferrable);
                 insert into {t} (id, n) values (1, 1), (2, 2);
                 alter table {t} replica identity {identity}; {}",
                publication.replace("{t}", t)
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, n from {t}"))]);
        let stderr = failed(&f.run_binary(TIMEOUT));
        let backwards: Vec<&str> = stderr.lines().rev().collect();
        run_the_steps(server, &backwards.join("\n"), |statement| {
            takes_changes(server, t, statement);
        });
        assert!(
            stderr.starts_with(&format!(
                "error: public.{t} has a deferrable primary key, which"
            )),
            "{stderr}"
        );
        assert!(!stderr.contains("PUBLICATION"), "{stderr}");
        let messages = follow_the_steps(server, &f, t);
        assert_eq!(messages.len(), 1, "{messages:#?}");
        assert!(messages[0].contains(" PUBLICATION "), "{messages:#?}");
    }
}

/// S8 says how a table gets a key. Until it has one, nobody knows whether the key
/// will have a generated column, so S13 waits for the start after that, as S12 does.
#[test]
fn the_steps_for_a_key_come_before_those_that_publish_its_generated_columns() {
    let server = PgServer::shared();
    if server.version_num < 180000 {
        return;
    }
    let other =
        "create table {t}_other (id int primary key); create publication {t} for table {t}_other";
    let list = "create publication {t} for table {t} (id, n, g)";
    for (t, more) in [("s8_s12_key", other), ("s8_s13_key", list)] {
        setup(
            server,
            &format!(
                "create table {t} (id bigint, n int, g bigint generated always as (id * 2) stored, primary key (id, g));
                 insert into {t} (id, n) values (1, 1), (2, 2);
                 alter table {t} replica identity nothing; {}",
                more.replace("{t}", t)
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, g, n from {t}"))]);
        let messages = follow_the_steps(server, &f, t);
        assert_eq!(messages.len(), 2, "{messages:#?}");
        assert_eq!(
            messages[0],
            format!(
                "error: public.{t} has REPLICA IDENTITY NOTHING, so Postgres rejects its updates and deletes once it is published\n  ALTER TABLE public.{t} REPLICA IDENTITY DEFAULT;\n"
            )
        );
        let set = format!("ALTER PUBLICATION {t} SET (publish_generated_columns = stored);\n");
        assert!(messages[1].contains(&set), "{messages:#?}");
    }

    // The list has stopped the changes of this table, which is `FULL`. S8's second way
    // ends that. The key then counts, and only the list publishes its generated column.
    let t = "s8_s13_full";
    setup(
        server,
        &format!(
            "create table {t} (id bigint not null, n int, g bigint not null generated always as (id * 2) stored,
               v int generated always as (n * 2) virtual);
             insert into {t} (id, n) values (1, 1), (2, 2);
             create unique index {t}_key on {t} (id, g);
             alter table {t} replica identity full;
             create publication {t} for table {t} (id, n, g)"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[("m", &format!("select id, g, n from {t}"))]);
    let stderr = failed(&f.run_binary(TIMEOUT));
    let filled_in = fill_in(&stderr, "<unique index>", &format!("{t}_key"));
    run_the_steps(server, &filled_in, |statement| {
        takes_changes(server, t, statement);
    });
    assert!(!stderr.contains("PUBLICATION"), "{stderr}");
    let messages = follow_the_steps(server, &f, t);
    assert_eq!(messages.len(), 1, "{messages:#?}");
}

/// The pipeline's own publication can have a column list for a table. S13 says
/// what to do, but whoever starts with S9's steps must be safe as well.
#[test]
fn s9s_steps_publish_the_whole_table_before_full() {
    let server = PgServer::shared();
    if server.version_num < 150000 {
        return;
    }
    let mut cases = vec![
        ("s9_own_list", "int", "id, n"),
        ("s9_own_list_all", "int", "id, n"),
        ("s9_own_list_whole", "int", "id, n, note, g"),
    ];
    if server.version_num >= 180000 {
        let generated = "int generated always as (n * 2) stored";
        cases.push(("s9_own_list_generated", generated, "id, n"));
        cases.push(("s9_own_list_with_it", generated, "id, n, note, g"));
    }
    for (t, g, list) in cases {
        setup(
            server,
            &format!(
                "create table {t} (id bigint primary key, n int, note text, g {g});
                 insert into {t} (id, n, note) values (1, 1, 'a'), (2, 2, 'b');
                 create publication {t} for table {t} ({list})"
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, note from {t}"))]);
        if t == "s9_own_list_all" {
            // from the top, S13's first
            assert_eq!(follow_the_steps(server, &f, t).len(), 1);
            continue;
        }
        let stderr = failed(&f.run_binary(TIMEOUT));
        let whole = format!(
            "  BEGIN;\n  ALTER PUBLICATION {t} DROP TABLE public.{t};\n  ALTER PUBLICATION {t} ADD TABLE public.{t};\n  COMMIT;\n"
        );
        let (publish, why, others) = match g {
            "int" => (String::new(), "gives it a column list", String::new()),
            _ => (
                format!("  ALTER PUBLICATION {t} SET (publish_generated_columns = stored);\n"),
                "gives it a column list or leaves out a generated column (g)",
                others_get_them(t),
            ),
        };
        let s9 = s9(
            t,
            &format!(
                "{publish}{whole}  ALTER TABLE public.{t} REPLICA IDENTITY FULL;\n  Keep this order: once the table is FULL, Postgres refuses every UPDATE and DELETE on it while a publication that has it {why}.\n{ONE_TRANSACTION}{others}"
            ),
        );
        let s9 = s9
            .strip_prefix("error: ")
            .unwrap()
            .replace("\n  ", "\n    ");
        assert_eq!(
            stderr,
            format!(
                "error: 1 table has problems\n  {}\n  {s9}",
                s13(t, "a column list", "").trim_end().replace('\n', "\n  ")
            )
        );
        run_the_steps(server, &s9, |statement| takes_changes(server, t, statement));
        let _slot = Slot::logical(server, t);
        connect(&f);
    }
}

/// Postgres makes only some indexes a primary key. For the others S9 asks for a
/// new one over the same columns.
#[test]
fn s9s_step_for_a_primary_key_works_for_every_identity_index() {
    let server = PgServer::shared();
    let index = "create unique index {t}_r on {t} (ref)";
    let mut cases = vec![
        (index.to_string(), true),
        (format!("{index} include (n)"), true),
        // a foreign key uses an index without owning it
        (
            format!("{index}; alter table {{t}} add parent text references {{t}} (ref)"),
            true,
        ),
        (
            "alter table {t} add constraint {t}_r unique (ref)".to_string(),
            false,
        ),
        (index.replace("(ref)", "(ref desc)"), false),
        (index.replace("(ref)", "(ref collate \"C\")"), false),
        (index.replace("(ref)", "(ref text_pattern_ops)"), false),
    ];
    if server.version_num >= 150000 {
        cases.push((format!("{index} nulls not distinct"), false));
    }
    for (i, (index, adopted)) in cases.into_iter().enumerate() {
        let t = format!("s9_key_{i}");
        setup(
            server,
            &format!(
                "create table {t} (ref text not null, n int, note text);
                 insert into {t} values ('x', 1, 'a'), ('y', 2, 'b'); {};
                 alter table {t} replica identity using index {t}_r;
                 create publication {t} for table {t}",
                index.replace("{t}", &t)
            ),
        );
        let mut f = StreamFixture::new(server, &t, &t, &t);
        f.with_models(&[("m", &format!("select ref, note from {t}"))]);
        let key = match adopted {
            true => format!("USING INDEX {t}_r"),
            false => "(ref)".to_string(),
        };
        let builds = match adopted {
            true => "",
            false => "  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n",
        };
        let steps = format!(
            "  ALTER TABLE public.{t} ADD PRIMARY KEY {key};\n  ALTER TABLE public.{t} REPLICA IDENTITY FULL;\n{builds}"
        );
        let expected = s9(&t, &steps).replace("(note)", "(ref, note)");
        assert_eq!(follow_the_steps(server, &f, &t), [expected], "{index}");
    }

    // several columns, in the key's order, whose names need quotes
    let t = "s9_key_names";
    setup(
        server,
        &format!(
            "create table {t} (\"No\" int not null, \"Order\" int not null, n int, note text,
               constraint {t}_r unique (\"Order\", \"No\"));
             insert into {t} values (1, 1, 1, 'a'), (2, 2, 2, 'b');
             alter table {t} replica identity using index {t}_r;
             create publication {t} for table {t}"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[(
        "m",
        &format!("select \"Order\" as o, \"No\" as no, note from {t}"),
    )]);
    let steps = format!(
        "  ALTER TABLE public.{t} ADD PRIMARY KEY (\"Order\", \"No\");\n  ALTER TABLE public.{t} REPLICA IDENTITY FULL;\n  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n"
    );
    assert_eq!(follow_the_steps(server, &f, t), [s9(t, &steps)]);
}

#[test]
fn a_table_without_large_values_needs_no_full() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s9_small (id bigint primary key, n int);
         create publication s9_small for table s9_small;",
    );
    let _slot = Slot::logical(server, "s9_small");
    let f = StreamFixture::new(server, "s9_small", "s9_small", "s9_small");
    let running = f.spawn();
    // the header is written once the checks have passed
    wait_for(&f, |_| true, TIMEOUT);
    let out = running.stop();
    assert_no_secrets(&out);
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(0), "stderr: {stderr}");
    assert!(!stderr.contains("error:"), "{stderr}");
}

#[test]
fn missing_publication_is_s10() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s10 (id bigint primary key, note text);
         alter table s10 replica identity full;
         create table \"S10 b\" (id bigint primary key);",
    );
    let mut f = StreamFixture::new(server, "s10", "s10_pub", "s10_slot");
    f.with_models(&[
        ("a", "select id, note from s10"),
        ("b", "select id from \"S10 b\""),
        ("c", "select id from s10"),
    ]);
    assert_eq!(
        failed(&f.run_binary(TIMEOUT)),
        "error: publication s10_pub does not exist\n  CREATE PUBLICATION s10_pub FOR TABLE public.\"S10 b\", public.s10;\n  If slot s10_slot already exists, drop and recreate it after creating the publication.\n"
    );
}

#[test]
fn publication_without_truncate_is_s11() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s11 (id bigint primary key, note text);
         alter table s11 replica identity full;
         create publication s11 for table s11 with (publish = 'insert, update, delete');",
    );
    let f = StreamFixture::new(server, "s11", "s11", "s11");
    // publishing this too stops no table's writes, but it empties the tables of
    // whoever else reads the publication
    assert_eq!(
        failed(&f.run_binary(TIMEOUT)),
        "error: publication s11 does not publish truncate\n  Other programs that read this publication will then get truncate too: check first that they can take it.\n  ALTER PUBLICATION s11 SET (publish = 'insert, update, delete, truncate');\n  Or give slip-stream a publication of its own: name a new one in `publication`, and the next start prints the SQL for it.\n"
    );
}

/// A publication is often one of inserts only because some of its tables have no
/// key. Those take no updates and no deletes once it publishes them, and neither
/// do the others that the message names.
#[test]
fn s11_warns_about_the_publications_other_tables() {
    let server = PgServer::shared();
    let t = "s11_inserts";
    let mut unfit = vec![("s11_keyless", "n int", "")];
    if server.version_num >= 150000 {
        let columns = "id bigint primary key, n int";
        unfit.push(("s11_filter", columns, " where (n > 0)"));
        unfit.push(("s11_list", columns, " (n)"));
        unfit.push(("s11_full_list", columns, " (id, n)"));
    }
    if server.version_num >= 180000 {
        let g = "n int, g int generated always as (1) stored";
        unfit.push(("s11_full_generated", g, ""));
        unfit.push((
            "s11_key_generated",
            "n int, g int generated always as (1) stored primary key",
            "",
        ));
    }
    let mut published = t.to_string();
    let mut made = String::new();
    for (name, columns, how) in &unfit {
        made += &format!("create table {name} ({columns});");
        if name.starts_with("s11_full") {
            made += &format!("alter table {name} replica identity full;");
        }
        published += &format!(", {name}{how}");
    }
    setup(
        server,
        &format!(
            "create table {t} (id bigint primary key, n int);
             insert into {t} values (1, 1), (2, 2); {made}
             create publication {t} for table {published} with (publish = 'insert')"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        format!(
            "error: publication {t} does not publish update, delete, truncate\n  First check every table in it. Once it publishes updates and deletes, Postgres refuses them on a table that has no replica identity, whose row filter or column list does not fit that identity, or, from Postgres 18, whose identity has a generated column that the publication leaves out. With REPLICA IDENTITY FULL the identity is every column, and no column list fits.\n  Other programs that read this publication will then get update, delete, truncate too: check first that they can take it.\n  ALTER PUBLICATION {t} SET (publish = 'insert, update, delete, truncate');\n  Or give slip-stream a publication of its own: name a new one in `publication`, and the next start prints the SQL for it.\n"
        )
    );
    // it is right
    let step = steps(&stderr);
    for (name, ..) in &unfit {
        let changes = format!("begin; {step} update {name} set n = 3; rollback");
        let error = server.admin().batch_execute(&changes).unwrap_err();
        let error = error.as_db_error().unwrap().message().to_string();
        assert!(
            error.starts_with(&format!("cannot update table \"{name}\"")),
            "{error}"
        );
    }

    // the way out touches no other table
    f.replace(
        &format!("publication = \"{t}\""),
        "publication = \"s11_own\"",
    );
    assert_eq!(follow_the_steps(server, &f, t).len(), 1);
    for (name, ..) in &unfit {
        takes_changes(server, name, "the way out");
    }

    // and the step itself works once every table is fit for it
    f.replace(
        "publication = \"s11_own\"",
        &format!("publication = \"{t}\""),
    );
    for (name, ..) in &unfit {
        setup(server, &format!("alter publication {t} drop table {name}"));
    }
    assert_eq!(follow_the_steps(server, &f, t).len(), 1);
}

#[test]
fn publication_without_the_table_is_s12() {
    let server = PgServer::shared();
    table_and_publication(server, "s12_other", "s12");
    setup(
        server,
        "create table s12 (id bigint primary key, note text);
         alter table s12 replica identity full;",
    );
    let f = StreamFixture::new(server, "s12", "s12", "s12");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s12 does not include public.s12\n  ALTER PUBLICATION s12 ADD TABLE public.s12;"),
        "{stderr}"
    );
}

/// A publication of all tables includes the tables Postgres can publish,
/// which leaves out unlogged ones. It gets a database of its own: in `slip`
/// it would publish every other test's tables too.
#[test]
fn a_publication_of_all_tables_includes_only_logged_tables() {
    let server = PgServer::shared();
    setup(server, "create database s12_all");
    server
        .admin_db("s12_all")
        .batch_execute(
            "create table logged (id bigint primary key, note text);
             alter table logged replica identity full;
             create unlogged table unlogged (id bigint primary key, note text);
             alter table unlogged replica identity full;
             create publication s12_all for all tables;",
        )
        .unwrap();

    // past S12, to S14: there is no slot
    let mut f = StreamFixture::new(server, "logged", "s12_all", "s12_all");
    f.replace(r#"database = "slip""#, r#"database = "s12_all""#);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s12_all does not exist"),
        "{stderr}"
    );

    let mut f = StreamFixture::new(server, "unlogged", "s12_all", "s12_all");
    f.replace(r#"database = "slip""#, r#"database = "s12_all""#);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s12_all does not include public.unlogged\n"),
        "{stderr}"
    );
}

#[test]
fn filtered_publication_is_s13() {
    let server = PgServer::shared();
    if server.version_num < 150000 {
        return; // row and column filters exist from Postgres 15
    }
    setup(
        server,
        "create table s13 (id bigint primary key, note text);
         alter table s13 replica identity full;
         create publication s13 for table s13 where (id > 0);",
    );
    let f = StreamFixture::new(server, "s13", "s13", "s13");
    let expected = format!("error: {}", s13("s13", "a row filter", ""));
    assert_eq!(failed(&f.run_binary(TIMEOUT)), expected);
}

/// A column list can be all that publishes the key's generated column. S13's steps
/// take the list away, and from 18 on Postgres then refuses updates and deletes,
/// unless the publication sends generated columns.
#[test]
fn s13s_steps_send_generated_columns_before_the_whole_table() {
    let server = PgServer::shared();
    if server.version_num < 150000 {
        return;
    }
    let refuses = server.version_num >= 180000;
    let in_key = "g bigint generated always as (id * 2) stored, primary key (id, g)";
    let beside = "g bigint generated always as (id * 2) stored, primary key (id)";
    let full = "alter table {t} replica identity full;";
    let of_key = "Postgres refuses every UPDATE and DELETE on the table while a publication that has it leaves out a generated column of its key (g)";
    let of_full = "the table is REPLICA IDENTITY FULL, and Postgres refuses every UPDATE and DELETE on it while a publication that has it leaves out a generated column (g)";
    let filter = "where (id > 0)";
    let mut cases = vec![
        ("s13_key_filter", in_key, "", filter, "a row filter", of_key),
        ("s13_beside", beside, "", filter, "a row filter", ""),
        (
            "s13_beside_list",
            beside,
            "",
            "(id, n)",
            "a column list",
            "",
        ),
        // the list, or the filter, has stopped them already, and the setting helps
        ("s13_full", beside, full, filter, "a row filter", of_full),
        (
            "s13_full_list",
            beside,
            full,
            "(id, n)",
            "a column list",
            of_full,
        ),
    ];
    if refuses {
        let both = "a row filter and a column list";
        cases.push((
            "s13_key_list",
            in_key,
            "",
            "(id, n, g)",
            "a column list",
            of_key,
        ));
        cases.push((
            "s13_key_both",
            in_key,
            "",
            "(id, g) where (id > 0)",
            both,
            of_key,
        ));
    }
    for (t, columns, more, how, what, why) in cases {
        setup(
            server,
            &format!(
                "create table {t} (id bigint, n int, {columns});
                 insert into {t} (id, n) values (1, 1), (2, 2); {}
                 create publication {t} for table {t} {how}",
                more.replace("{t}", t)
            ),
        );
        let key = columns == in_key;
        let mut f = StreamFixture::new(server, t, t, t);
        let read = if key { "id, g, n" } else { "id, n" };
        f.with_models(&[("m", &format!("select {read} from {t}"))]);
        let stderr = failed(&f.run_binary(TIMEOUT));
        // a list has stopped the changes of a `FULL` table already, until it is gone
        let stopped = t == "s13_full_list";
        run_the_steps(server, &stderr, |step| {
            if !stopped || step == "COMMIT;" {
                takes_changes(server, t, step);
            }
        });
        let expected = s13(t, what, if refuses { why } else { "" });
        if key {
            // beside the model's own problem: the publication does not send `g` yet
            let expected = expected.trim_end().replace('\n', "\n  ");
            assert!(stderr.ends_with(&format!("  {expected}\n")), "{stderr}");
        } else {
            assert_eq!(stderr, format!("error: {expected}"));
        }
        // before 18 no publication sends `g`, and a model cannot leave out a key
        if refuses || !key {
            let _slot = Slot::logical(server, t);
            connect(&f);
        }
    }

    // no setting helps where the table is `FULL` and has a virtual one
    if refuses {
        let t = "s13_full_virtual";
        setup(
            server,
            &format!(
                "create table {t} (id bigint primary key, n int, g int generated always as (n * 2) stored, v int generated always as (n * 2) virtual);
                 alter table {t} replica identity full;
                 create publication {t} for table {t} {filter}"
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, n from {t}"))]);
        let expected = format!("error: {}", s13(t, "a row filter", ""));
        assert_eq!(failed(&f.run_binary(TIMEOUT)), expected);
    }
}

/// The application goes on writing while someone runs S13's steps. A change made
/// after the table has left its publication, and before it is back, would be in no
/// publication, so the copy would never get it.
#[test]
fn a_change_made_between_s13s_steps_is_in_the_copy() {
    let server = PgServer::shared();
    if server.version_num < 150000 {
        return;
    }
    for (t, how) in [("s13_live", "where (id > 0)"), ("s13_live_list", "(id, n)")] {
        setup(
            server,
            &format!(
                "create table {t} (id bigint primary key, n int);
                 insert into {t} values (1, 1), (2, 2);
                 create publication {t} for table {t}"
            ),
        );
        let _slot = Slot::logical(server, t);
        let f = StreamFixture::new(server, t, t, t);
        let live = f.spawn();
        wait_for(
            &f,
            |lines| lines.iter().any(|line| line["fill"] == "done"),
            TIMEOUT,
        );
        live.stop();
        wait_slot_inactive(server, t);

        setup(
            server,
            &format!("alter publication {t} set table {t} {how}"),
        );
        let stderr = failed(&f.run_binary(TIMEOUT));
        let mut between = 0;
        run_the_steps(server, &stderr, |statement| {
            if statement.contains(" DROP TABLE ") {
                between += 1;
                // from another connection
                setup(
                    server,
                    &format!(
                        "insert into {t} values (3, 3); update {t} set n = 11 where id = 1;
                         delete from {t} where id = 2"
                    ),
                );
            }
        });
        assert_eq!(between, 1, "{stderr}");
        setup(server, &format!("insert into {t} values (4, 4)"));

        let live = f.spawn();
        wait_for(
            &f,
            |lines| lines.iter().any(|line| line["key"]["id"] == 4),
            TIMEOUT,
        );
        live.stop();
        let (rows, _) = replay(&f.changes_path(), t);
        let rows: Vec<_> = rows.into_values().map(|row| row[1].clone()).collect();
        let expected = ["11", "3", "4"].map(|n| Some(n.to_string()));
        assert_eq!(rows, expected, "{stderr}");
    }
}

#[test]
fn missing_slot_is_s14() {
    let server = PgServer::shared();
    table_and_publication(server, "s14", "s14");
    let f = StreamFixture::new(server, "s14", "s14", "s14");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("SELECT pg_create_logical_replication_slot('s14', 'pgoutput');"),
        "{stderr}"
    );
}

#[test]
fn physical_slot_is_s15() {
    let server = PgServer::shared();
    table_and_publication(server, "s15_physical", "s15_physical");
    let create = "pg_create_physical_replication_slot('s15_physical')";
    let _slot = Slot::new(server.admin(), "s15_physical", create);
    let f = StreamFixture::new(server, "s15_physical", "s15_physical", "s15_physical");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s15_physical is a physical slot;"),
        "{stderr}"
    );
}

#[test]
fn test_decoding_slot_is_s15() {
    let server = PgServer::shared();
    table_and_publication(server, "s15_plugin", "s15_plugin");
    let create = "pg_create_logical_replication_slot('s15_plugin', 'test_decoding')";
    let _slot = Slot::new(server.admin(), "s15_plugin", create);
    let f = StreamFixture::new(server, "s15_plugin", "s15_plugin", "s15_plugin");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s15_plugin uses the test_decoding plugin;"),
        "{stderr}"
    );
}

#[test]
fn slot_in_another_database_is_s15() {
    let server = PgServer::shared();
    table_and_publication(server, "s15_db", "s15_db");
    setup(server, "create database other");
    let create = "pg_create_logical_replication_slot('s15_db', 'pgoutput')";
    let _slot = Slot::new(server.admin_db("other"), "s15_db", create);
    let f = StreamFixture::new(server, "s15_db", "s15_db", "s15_db");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s15_db belongs to database other;"),
        "{stderr}"
    );
}

#[test]
fn slot_in_use_is_s16() {
    let server = PgServer::shared();
    table_and_publication(server, "s16", "s16");
    let _slot = Slot::logical(server, "s16");
    let recvlogical = Command::new(server.bin("pg_recvlogical"))
        .arg("--host")
        .arg(&server.dir)
        .args(["--port", &server.port.to_string()])
        .args(["--username", "postgres", "--dbname", "slip"])
        .args(["--slot", "s16", "--start", "--file", "/dev/null"])
        .args(["-o", "proto_version=1", "-o", "publication_names=s16"])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .unwrap();
    let _recvlogical = Running(recvlogical);

    let deadline = Instant::now() + TIMEOUT;
    let pid: i32 = loop {
        let row = server
            .admin()
            .query_opt(
                "select active_pid from pg_replication_slots where slot_name = 's16' and active",
                &[],
            )
            .unwrap();
        if let Some(row) = row {
            break row.get(0);
        }
        assert!(
            Instant::now() < deadline,
            "pg_recvlogical never took slot s16"
        );
        thread::sleep(Duration::from_millis(50));
    };

    let f = StreamFixture::new(server, "s16", "s16", "s16");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains(&format!("replication slot s16 is in use by process {pid}")),
        "{stderr}"
    );
}

#[test]
fn invalidated_slot_is_s17() {
    let server = PgServer::start(&["--wal-segsize=1"], &[("max_slot_wal_keep_size", "1MB")]);
    table_and_publication(&server, "s17", "s17");
    let _slot = Slot::logical(&server, "s17");
    let mut admin = server.admin();
    admin
        .batch_execute("create table s17_fill (x text)")
        .unwrap();
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let status: Option<String> = admin
            .query_one(
                "select wal_status from pg_replication_slots where slot_name = 's17'",
                &[],
            )
            .unwrap()
            .get(0);
        if status.as_deref() == Some("lost") {
            break;
        }
        assert!(Instant::now() < deadline, "slot s17 is still {status:?}");
        // about 8 MB of WAL
        admin
            .batch_execute(
                "insert into s17_fill select repeat('x', 1000) from generate_series(1, 8000)",
            )
            .unwrap();
        admin.batch_execute("select pg_switch_wal()").unwrap();
        admin.batch_execute("checkpoint").unwrap();
    }

    let f = StreamFixture::new(&server, "s17", "s17", "s17");
    let stderr = failed(&f.run_binary(TIMEOUT));
    // An error while connecting gets all three parts too.
    let expected = format!(
        "error: replication slot s17 has been invalidated, so the changes it held are lost. The usual cause is max_slot_wal_keep_size. Start over with a new slot.{}\n",
        f.start_over(&f.move_aside(), "s17")
    );
    assert!(stderr.ends_with(&expected), "{stderr}");
}

#[test]
fn checks_run_in_order_server_table_publication_slot() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s_order (id bigint primary key, note text);
         alter table s_order replica identity full;",
    );
    let f = StreamFixture::new(server, "s_order", "s_order", "s_order");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("publication s_order does not exist"),
        "{stderr}"
    );
    assert!(!stderr.contains("replication slot s_order"), "{stderr}");
}

/// The checks also give what streaming needs: the table's columns and key, the stream's
/// names, and where its slot is.
#[test]
fn passing_checks_give_the_key_and_the_streams_names() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s_ident (b int not null, a bigint not null, n boolean);
         create unique index s_ident_ba on s_ident (b, a);
         alter table s_ident replica identity using index s_ident_ba;
         create publication s_ident for table s_ident;",
    );
    let _slot = Slot::logical(server, "s_ident");
    let source = connect(&StreamFixture::new(server, "s_ident", "s_ident", "s_ident"));

    let [table] = source.tables() else {
        panic!("{:?}", source.tables());
    };
    let oid: u32 = server
        .admin()
        .query_one("select 's_ident'::regclass::oid", &[])
        .unwrap()
        .get(0);
    assert_eq!(table.oid, oid);
    assert_eq!(table.table.to_string(), "public.s_ident");
    let columns: Vec<(&str, u32)> = table
        .columns
        .iter()
        .map(|c| (c.name.as_str(), c.type_oid))
        .collect();
    assert_eq!(columns, [("b", 23), ("a", 20), ("n", 16)]);
    assert_eq!(table.key, ["b", "a"]);
    assert!(!table.full);

    let names: Vec<(&str, &str)> = source
        .names()
        .0
        .iter()
        .map(|(name, value)| (name.as_str(), value.as_str()))
        .collect();
    let system_id = server.system_id();
    assert_eq!(
        names,
        [
            ("system_id", system_id.as_str()),
            ("database", "slip"),
            ("slot", "s_ident"),
        ]
    );
    let startup = source.startup();
    assert_eq!(startup.timeline, 1);
    assert_eq!(startup.confirmed, confirmed_flush_lsn(server, "s_ident"));
    assert!(startup.head >= startup.confirmed);

    let shape = &source.plan().tables[0];
    let specs: Vec<(&str, ValueKind, &str, bool)> = shape
        .columns
        .iter()
        .map(|c| {
            let t = c.source_type.as_ref().unwrap();
            (c.name.as_str(), c.kind, t.name.as_str(), t.builtin)
        })
        .collect();
    assert_eq!(
        specs,
        [
            ("b", ValueKind::Int32, "integer", true),
            ("a", ValueKind::Int64, "bigint", true),
            ("n", ValueKind::Boolean, "boolean", true)
        ]
    );
    assert_eq!(shape.key, [0, 1]);
}

/// A model without the generated column gives a shape without it, and `*` has it
/// when the publication publishes it (Postgres 18 and later). A type outside
/// `pg_catalog` is not built in.
#[test]
fn generated_columns_are_read_when_published_and_other_types_are_not_builtin() {
    let server = PgServer::shared();
    setup(
        server,
        "create type s_gen_mood as enum ('a');
         create table s_gen (id bigint primary key, m s_gen_mood,
           twice bigint generated always as (id * 2) stored);
         create publication s_gen for table s_gen;",
    );
    let _slot = Slot::logical(server, "s_gen");
    let mut f = StreamFixture::new(server, "s_gen", "s_gen", "s_gen");
    f.with_models(&[("s_gen", "select id, m from s_gen")]);
    let source = connect(&f);
    let shape = &source.plan().tables[0];
    let names: Vec<&str> = shape.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(names, ["id", "m"]);
    let mood = &shape.columns[1];
    assert_eq!(mood.kind, ValueKind::Enum);
    let hint = mood.source_type.as_ref().unwrap();
    assert_eq!((hint.name.as_str(), hint.builtin), ("s_gen_mood", false));

    if server.version_num >= 180000 {
        setup(
            server,
            "create publication s_gen18 for table s_gen with (publish_generated_columns = stored);",
        );
        let _slot = Slot::logical(server, "s_gen18");
        let source = connect(&StreamFixture::new(server, "s_gen", "s_gen18", "s_gen18"));
        let names: Vec<&str> = source.plan().tables[0]
            .columns
            .iter()
            .map(|c| c.name.as_str())
            .collect();
        assert_eq!(names, ["id", "m", "twice"]);
    }
}

/// Under `standard_conforming_strings = off`, `'back\slash'` would mean
/// `backslash`; the checks' literals must find the table either way.
#[test]
fn a_table_name_with_a_backslash_is_found_without_standard_conforming_strings() {
    let server = PgServer::shared();
    // Postgres 19 refuses `standard_conforming_strings = off` ("non-standard
    // string literals are not supported"), so from 19 the name is looked up
    // with the setting on, the only way it can be.
    let scs_off = if server.version_num < 190000 {
        "alter role scs_off set standard_conforming_strings = off;"
    } else {
        ""
    };
    setup(
        server,
        &format!(
            r#"create role scs_off login replication password '{PG_PASSWORD}';
               {scs_off}
               create table "back\slash" (id bigint primary key, n int);"#
        ),
    );
    let mut f = StreamFixture::new(server, r"back\slash", "s_backslash", "s_backslash");
    f.replace("user = \"postgres\"", "user = \"scs_off\"");
    let stderr = failed(&f.run_binary(TIMEOUT));
    // past the table checks, at the publication
    assert!(
        stderr.contains("publication s_backslash does not exist"),
        "{stderr}"
    );
}

/// Postgres identifies rows by an index's key columns only, never by its
/// INCLUDE columns.
#[test]
fn include_columns_are_not_part_of_the_key() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s_cover_pk (id bigint, note text, primary key (id) include (note));
         alter table s_cover_pk replica identity full;
         create publication s_cover_pk for table s_cover_pk;
         create table s_cover_ri (a int not null, b int);
         create unique index s_cover_ri_a on s_cover_ri (a) include (b);
         alter table s_cover_ri replica identity using index s_cover_ri_a;
         create publication s_cover_ri for table s_cover_ri;",
    );
    for (table, key) in [("s_cover_pk", "id"), ("s_cover_ri", "a")] {
        let _slot = Slot::logical(server, table);
        let source = connect(&StreamFixture::new(server, table, table, table));
        assert_eq!(source.tables()[0].key, [key], "{table}");
    }
}

/// A role that may log in and replicate, with the test password.
fn replication_role(server: &PgServer, role: &str) {
    setup(
        server,
        &format!("create role {role} login replication password '{PG_PASSWORD}'"),
    );
}

#[test]
fn a_role_that_cannot_read_the_table_is_s18() {
    let server = PgServer::shared();
    replication_role(server, "s18_rep");
    setup(
        server,
        "create schema s18;
         create table s18.t (id bigint primary key, note text);
         alter table s18.t replica identity full;
         create publication s18 for table s18.t;",
    );
    let _slot = Slot::logical(server, "s18");
    let mut f = StreamFixture::new(server, "s18.t", "s18", "s18");
    f.replace("user = \"postgres\"", "user = \"s18_rep\"");

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains(
            "error: role s18_rep cannot read s18.t, and slip-stream copies the table's rows before it streams changes: it lacks USAGE on schema s18 and SELECT on the table\n  GRANT USAGE ON SCHEMA s18 TO s18_rep;\n  GRANT SELECT ON TABLE s18.t TO s18_rep;"
        ),
        "{stderr}"
    );

    setup(server, "grant usage on schema s18 to s18_rep");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("it lacks SELECT on the table\n  GRANT SELECT ON TABLE s18.t TO s18_rep;"),
        "{stderr}"
    );
    assert!(!stderr.contains("GRANT USAGE"), "{stderr}");
}

#[test]
fn row_security_on_the_table_is_s19() {
    let server = PgServer::shared();
    replication_role(server, "s19_rep");
    table_and_publication(server, "s19", "s19");
    setup(
        server,
        "grant select on s19 to s19_rep; alter table s19 enable row level security;",
    );
    let _slot = Slot::logical(server, "s19");
    let mut f = StreamFixture::new(server, "s19", "s19", "s19");
    f.replace("user = \"postgres\"", "user = \"s19_rep\"");

    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        "error: public.s19 has row-level security that applies to role s19_rep, so copying its rows would miss the rows its policies hide. A superuser can let the role bypass it:\n  ALTER ROLE s19_rep BYPASSRLS;\n  Managed Postgres services grant this their own way: see docs/postgres-source-setup.md\n"
    );

    setup(server, "alter role s19_rep bypassrls");
    let running = f.spawn();
    running.wait_stderr(|e| e.contains("info: source checks passed"), TIMEOUT);
    running.stop();
}

#[test]
fn the_owner_of_a_table_with_row_security_is_not_s19_unless_forced() {
    let server = PgServer::shared();
    replication_role(server, "s19_owner");
    setup(server, "grant create on schema public to s19_owner");
    server
        .admin()
        .batch_execute(
            "create table s19_owned (id bigint primary key, note text);
             alter table s19_owned replica identity full;
             alter table s19_owned owner to s19_owner;
             alter table s19_owned enable row level security;
             create publication s19_owned for table s19_owned;",
        )
        .unwrap();
    let _slot = Slot::logical(server, "s19_owned");
    let mut f = StreamFixture::new(server, "s19_owned", "s19_owned", "s19_owned");
    f.replace("user = \"postgres\"", "user = \"s19_owner\"");

    let running = f.spawn();
    running.wait_stderr(|e| e.contains("info: source checks passed"), TIMEOUT);
    running.stop();
    wait_slot_inactive(server, "s19_owned");

    setup(server, "alter table s19_owned force row level security");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("s19_owned has row-level security that applies to role s19_owner"),
        "{stderr}"
    );
}

#[test]
fn s18_comes_after_the_slot_checks() {
    let server = PgServer::shared();
    replication_role(server, "s18_order");
    table_and_publication(server, "s18_order", "s18_order");
    let mut f = StreamFixture::new(server, "s18_order", "s18_order", "s18_order");
    f.replace("user = \"postgres\"", "user = \"s18_order\"");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.contains("replication slot s18_order does not exist"),
        "{stderr}"
    );
    assert!(!stderr.contains("cannot read"), "{stderr}");
}

/// The SQL in a message's steps: its lines that end with `;`.
fn steps(stderr: &str) -> String {
    let lines = stderr.lines().filter(|line| line.ends_with(';'));
    lines.collect::<Vec<_>>().join("\n")
}

/// Rows of a table that inherits from the one a model reads are in what the
/// model gives on the source, and slip-stream would leave them out.
#[test]
fn a_table_others_inherit_from_is_s23() {
    let server = PgServer::shared();
    setup(
        server,
        "create schema \"S 23\";
         create table s23 (id bigint primary key, n int);
         create table s23_old (primary key (id)) inherits (s23);
         create table \"S 23\".\"Older\" () inherits (s23);
         create table s23_grandchild () inherits (s23_old);
         insert into s23 values (1, 10);
         insert into s23_old values (2, 20);
         create publication s23 for table only s23;",
    );
    let f = StreamFixture::new(server, "s23", "s23", "s23");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert_eq!(
        stderr,
        "error: public.s23 has tables that inherit from it (\"S 23\".\"Older\", public.s23_old). In Postgres a model over it includes their rows, and slip-stream follows only the table itself\n  ALTER TABLE \"S 23\".\"Older\" NO INHERIT public.s23;\n  ALTER TABLE public.s23_old NO INHERIT public.s23;\n"
    );

    // the steps get past it, to S14
    setup(server, &steps(&stderr));
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.starts_with("error: replication slot s23 does not exist\n"),
        "{stderr}"
    );
    // a table that inherits from another is an ordinary one itself
    setup(
        server,
        "create publication s23_child for table only s23_grandchild;
         alter table s23_grandchild add primary key (id);",
    );
    let f = StreamFixture::new(server, "s23_grandchild", "s23_child", "s23_child");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.starts_with("error: replication slot s23_child does not exist\n"),
        "{stderr}"
    );
}

/// With `FULL`, `set id = id + 1` over neighbours sends each row's old and new
/// key, and following them one at a time loses rows. With the default identity
/// Postgres does not use such a key at all, and refuses updates.
#[test]
fn a_deferrable_primary_key_is_s24() {
    let server = PgServer::shared();
    for (table, identity, deferrable) in [
        ("s24_full", "full", "deferrable"),
        ("s24_default", "default", "deferrable initially deferred"),
    ] {
        setup(
            server,
            &format!(
                "create table {table} (id int, \"Line No\" int, n int,
                   constraint \"{table} Key\" primary key (id, \"Line No\") {deferrable});
                 alter table {table} replica identity {identity};
                 create publication {table} for table {table};"
            ),
        );
        let f = StreamFixture::new(server, table, table, table);
        let stderr = failed(&f.run_binary(TIMEOUT));
        assert_eq!(
            stderr,
            format!(
                "error: public.{table} has a deferrable primary key, which slip-stream cannot follow: within one statement two rows can have the same key, and the changes no longer say which one is left\n  ALTER TABLE public.{table} DROP CONSTRAINT \"{table} Key\", ADD PRIMARY KEY (id, \"Line No\");\n  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n"
            )
        );

        // the step gets past it, to S14
        setup(server, &steps(&stderr));
        let stderr = failed(&f.run_binary(TIMEOUT));
        assert!(
            stderr.starts_with(&format!("error: replication slot {table} does not exist\n")),
            "{stderr}"
        );
    }

    // a deferrable key that is not the one followed
    setup(
        server,
        "create table s24_index (id int primary key deferrable, ref int not null);
         create unique index s24_index_ref on s24_index (ref);
         alter table s24_index replica identity using index s24_index_ref;
         create publication s24_index for table s24_index;",
    );
    let f = StreamFixture::new(server, "s24_index", "s24_index", "s24_index");
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.starts_with("error: replication slot s24_index does not exist\n"),
        "{stderr}"
    );
}

#[test]
fn problems_of_every_model_and_table_are_reported_together() {
    let server = PgServer::shared();
    setup(
        server,
        "create schema many;
         create table many.customers (id bigint primary key, email varchar(20), n int);
         alter table many.customers replica identity full;
         create table many.lines (id bigint primary key, n int, note text);
         create table many.events (id bigint, n int);
         create publication many for table many.customers, many.events;",
    );
    let mut f = StreamFixture::new(server, "many.customers", "many", "many");
    f.with_models(&[
        // two problems in one model, over a table that has none
        (
            "customers",
            "select id, emial\nfrom many.customers\nwhere email > 5",
        ),
        ("events", "select id from many.events"),
        ("fine", "select id, email from many.customers"),
        ("lines", "select id, note from many.lines"),
        ("orders", "select id\nfrom many.orders"),
    ]);
    let models = f.path("models").display().to_string();
    assert_eq!(
        failed(&f.run_binary(TIMEOUT)),
        format!(
            "error: 2 models have problems
  {models}/customers.sql line 1: many.customers has no column `emial` (did you mean `email`?)
  {models}/customers.sql line 3: `email > 5` compares text with integer
  {models}/orders.sql line 2: table many.orders does not exist in database slip
2 tables have problems
  many.events has no key: it needs a primary key, or a replica identity that names a unique index
    ALTER TABLE many.events ADD PRIMARY KEY (<columns>);
    or: ALTER TABLE many.events REPLICA IDENTITY USING INDEX <unique index>;
  publication many does not include many.lines
    ALTER PUBLICATION many ADD TABLE many.lines;
  many.lines has columns that can hold large values (note); until slip-stream keeps its own copy of tables, such a table needs REPLICA IDENTITY FULL
    ALTER TABLE many.lines REPLICA IDENTITY FULL;
    If slot many already exists, drop and recreate it after this change.
"
        )
    );
}

/// The table it names may well exist here too, with problems of its own.
#[test]
fn a_model_over_another_database_is_only_that() {
    let server = PgServer::shared();
    setup(server, "create table s_elsewhere (id bigint)");
    let mut f = StreamFixture::new(server, "s_elsewhere", "s_elsewhere", "s_elsewhere");
    f.with_models(&[("m", "select id from elsewhere.public.s_elsewhere")]);
    assert_eq!(
        failed(&f.run_binary(TIMEOUT)),
        format!(
            "error: 1 model has problems\n  {} line 1: public.s_elsewhere is in database elsewhere, but the source reads database slip\n",
            f.path("models/m.sql").display()
        )
    );
}

#[test]
fn s18_and_s19_are_reported_for_every_table() {
    let server = PgServer::shared();
    replication_role(server, "s18_both");
    setup(
        server,
        "create table s18_both_a (id bigint primary key);
         create table s18_both_b (id bigint primary key);
         create table s18_both_c (id bigint primary key);
         grant select on s18_both_b, s18_both_c to s18_both;
         alter table s18_both_b enable row level security;
         create publication s18_both for table s18_both_a, s18_both_b, s18_both_c;",
    );
    let _slot = Slot::logical(server, "s18_both");
    let mut f = StreamFixture::new(server, "s18_both_a", "s18_both", "s18_both");
    f.with_models(&[
        ("a", "select id from s18_both_a"),
        ("b", "select id from s18_both_b"),
        ("c", "select id from s18_both_c"),
    ]);
    f.replace("user = \"postgres\"", "user = \"s18_both\"");
    assert_eq!(
        failed(&f.run_binary(TIMEOUT)),
        "error: 2 tables have problems
  role s18_both cannot read public.s18_both_a, and slip-stream copies the table's rows before it streams changes: it lacks SELECT on the table
    GRANT SELECT ON TABLE public.s18_both_a TO s18_both;
  public.s18_both_b has row-level security that applies to role s18_both, so copying its rows would miss the rows its policies hide. A superuser can let the role bypass it:
    ALTER ROLE s18_both BYPASSRLS;
    Managed Postgres services grant this their own way: see docs/postgres-source-setup.md
"
    );
}

/// What the catalog says of each column decides what a model may do with it.
#[test]
fn columns_can_do_what_their_declared_types_allow() {
    let server = PgServer::shared();
    setup(
        server,
        "create type s_uses_pair as (a int, b int);
         create domain s_uses_pair_d as s_uses_pair;
         create domain s_uses_int as int;
         create domain s_uses_int2 as s_uses_int check (value > 0);
         create domain s_uses_text as text;
         create collation s_uses_nd (provider = icu, locale = 'und', deterministic = false);
         create table s_uses (id bigint primary key, t text, v varchar(5), c char(3), n name,
           di s_uses_int2, dt s_uses_text, p s_uses_pair, dp s_uses_pair_d,
           nd text collate s_uses_nd, tc text collate \"C\", ia int[]);
         alter table s_uses replica identity full;
         create publication s_uses for table s_uses;",
    );
    let _slot = Slot::logical(server, "s_uses");
    let mut f = StreamFixture::new(server, "s_uses", "s_uses", "s_uses");
    // the whole table, each text compared, and each other type tested for NULL
    f.with_models(&[
        ("whole", "select * from s_uses"),
        (
            "used",
            "select id from s_uses where t = 'a' and v = 'b' and tc = 'c' and c is null \
             and n is null and di is null and dt is null and nd is null and ia is null \
             and c = 'a' and di = 1 and dt < 'b'",
        ),
    ]);
    let source = connect(&f);
    let columns = &source.tables()[0].columns;
    let column = |name: &str| columns.iter().find(|c| c.name == name).unwrap();
    let base = |name: &str| (column(name).base_type_oid, column(name).composite);
    // a domain over a domain, and one over text
    assert_eq!(base("di"), (23, false));
    assert_eq!(base("dt"), (25, false));
    assert_ne!(column("di").type_oid, 23);
    let pair = column("p").type_oid;
    assert_eq!((base("p"), base("dp")), ((pair, true), (pair, true)));
    let large: Vec<&str> = columns
        .iter()
        .filter(|column| column.large)
        .map(|column| column.name.as_str())
        .collect();
    assert_eq!(large, ["t", "v", "c", "dt", "p", "dp", "nd", "tc", "ia"]);
    drop(source);
    wait_slot_inactive(server, "s_uses");

    let refused = [
        "p is null",
        "dp is null",
        "nd = 'a'",
        "n = 'a'",
        "ia = '{1}'",
    ];
    let sql: Vec<(String, String)> = (1..)
        .zip(refused)
        .map(|(i, filter)| {
            (
                format!("m{i}"),
                format!("select id from s_uses where {filter}"),
            )
        })
        .collect();
    let models: Vec<(&str, &str)> = sql.iter().map(|(n, s)| (n.as_str(), s.as_str())).collect();
    f.with_models(&models);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(
        stderr.starts_with("error: 5 models have problems\n"),
        "{stderr}"
    );
}
