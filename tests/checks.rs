//! The source's startup checks, each run through the binary against a
//! throwaway Postgres.

mod support;

use std::process::{Child, Command, Output, Stdio};
use std::sync::Once;
use std::thread;
use std::time::{Duration, Instant};

use slip_stream::change::ValueKind;
use slip_stream::position::Position;
use slip_stream::source::Source;
use slip_stream::source::postgres::PostgresSource;
use slip_stream::source::postgres::lsn;
use support::pg::{PG_PASSWORD, PgServer, free_port};
use support::stream::{
    StreamFixture, one_at_a_time, replay, run_sql, wait_for, wait_slot_inactive,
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

/// Runs `sql` as the superuser in database `slip`.
fn setup(server: &PgServer, sql: &str) {
    run_sql(&mut server.admin(), sql).unwrap();
}

/// Table `t`, which passes the table checks, and publication `p` for it.
fn table_and_publication(server: &PgServer, t: &str, p: &str) {
    setup(
        server,
        &format!(
            "create table {t} (id bigint primary key, note text);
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
        run_sql(&mut admin, &format!("select {create}")).unwrap();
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
    setup(
        server,
        &format!("create role norepl login password '{PG_PASSWORD}'"),
    );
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

/// The large values a change leaves out are in the state, so no identity has to bring them.
#[test]
fn large_values_need_no_full() {
    let server = PgServer::shared();
    let mut cases = vec![
        (
            "large_default",
            "id bigint primary key, note text, sort text",
            "",
        ),
        (
            "large_index",
            "id bigint not null, note text, sort text",
            "create unique index {t}_id on {t} (id); alter table {t} replica identity using index {t}_id;",
        ),
    ];
    if server.version_num >= 180000 {
        cases.push((
            "large_virtual",
            "id bigint primary key, note text, sort text, v bigint generated always as (id * 2) virtual",
            "",
        ));
    }
    for (t, columns, identity) in cases {
        setup(
            server,
            &format!(
                "create table {t} ({columns}); {} create publication {t} for table {t};",
                identity.replace("{t}", t)
            ),
        );
        let _slot = Slot::logical(server, t);
        let mut f = StreamFixture::new(server, t, t, t);
        // `sort` is only filtered by, and is read too
        f.with_models(&[
            ("notes", &format!("select id, note from {t}")),
            ("ids", &format!("select id from {t} where sort is null")),
        ]);
        let source = connect(&f);
        assert!(!source.tables()[0].full, "{t}");
        let read = source.plan().tables[0].columns.iter();
        let read: Vec<&str> = read.map(|column| column.name.as_str()).collect();
        assert_eq!(read, ["id", "note", "sort"], "{t}");
    }
}

/// Runs the statements of a message on one connection, as a person does who pastes
/// them into a session: some come in a transaction. After each, `check` gets it, which must
/// not change the catalog itself. Returns how many there were.
fn run_the_steps(server: &PgServer, message: &str, mut check: impl FnMut(&str)) -> usize {
    let _alone = one_at_a_time();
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

/// Why S13 prints a transaction.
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

    // no publication can send a virtual one, so the table gets the default identity, also
    // when a model reads large values
    let t = "s12_virtual";
    let f = table(t, "virtual", "id, note", other);
    let of_virtual = |t: &str| {
        let steps = identity(t)
            + &add(t)
            + "  Keep this order: the table is REPLICA IDENTITY FULL, and no publication can publish its virtual generated column g, so Postgres would refuse every UPDATE and DELETE on it.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n";
        s12(t, &steps)
    };
    assert_eq!(follow_the_steps(server, &f, t), [of_virtual(t)]);

    let t = "s10_virtual";
    let f = table(t, "virtual", "id, note", "");
    assert_eq!(
        follow_the_steps(server, &f, t),
        [format!(
            "error: publication {t} does not exist\n{}  CREATE PUBLICATION {t} FOR TABLE public.{t};\n  Keep this order: Postgres would refuse every UPDATE and DELETE on these tables, which are REPLICA IDENTITY FULL and have virtual generated columns, once they are published: public.{t}.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n  If slot {t} already exists, drop and recreate it after creating the publication.\n",
            identity(t)
        )]
    );

    // whatever its models read, so the steps come beside a refused model's own problem
    let t = "s12_refused";
    let mut f = table(t, "virtual", "id, nothing", other);
    let stderr = failed(&f.run_binary(TIMEOUT));
    assert!(stderr.contains("`nothing`"), "{stderr}");
    assert!(
        stderr.ends_with(&beside_a_model(&of_virtual(t))),
        "{stderr}"
    );
    run_the_steps(server, &stderr, |statement| {
        takes_changes(server, t, statement);
    });
    f.with_models(&[("m", &format!("select id from {t}"))]);
    assert_eq!(follow_the_steps(server, &f, t), Vec::<String>::new());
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
        let s12 = beside_a_model(&format!(
            "error: publication {t} does not include public.{t}\n{steps}"
        ));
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

    // with a publication, the model's own problem comes too: it does not send `g` yet
    let t = "s12_key_virtual";
    let f = table(t, hidden, other);
    let messages = follow_the_steps(server, &f, t);
    assert_eq!(messages.len(), 1, "{messages:#?}");
    let s12 = beside_a_model(&format!(
        "error: publication {t} does not include public.{t}\n{}{}{}  Keep this order: the table is REPLICA IDENTITY FULL, and no publication can publish its virtual generated column v, so Postgres would refuse every UPDATE and DELETE on it.\n  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n  Keep this order: Postgres refuses every UPDATE and DELETE on the table while a publication that has it leaves out a generated column of its key (g).\n{}",
        identity(t),
        set(t),
        add(t),
        others_get_them(t)
    ));
    assert!(messages[0].ends_with(&s12), "{messages:#?}");
}

/// How the only problem of a table, `error`, ends the message when a model has one too.
fn beside_a_model(error: &str) -> String {
    let problem = error.strip_prefix("error: ").unwrap().trim_end();
    format!(
        "\n1 table has problems\n  {}\n",
        problem.replace('\n', "\n  ")
    )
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
            let _ = run_sql(&mut server.admin(), statement);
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

#[test]
fn missing_publication_is_s10() {
    let server = PgServer::shared();
    setup(
        server,
        "create table s10 (id bigint primary key, note text);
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
        "create table s12 (id bigint primary key, note text)",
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
             create unlogged table unlogged (id bigint primary key, note text);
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
        "create table s_order (id bigint primary key, note text)",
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
    setup(
        server,
        "create table s19_owned (id bigint primary key, note text);
         alter table s19_owned owner to s19_owner;
         alter table s19_owned enable row level security;
         create publication s19_owned for table s19_owned;",
    );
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
    steps_of(stderr).join("\n")
}

fn steps_of(stderr: &str) -> Vec<&str> {
    stderr.lines().filter(|line| line.ends_with(';')).collect()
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

/// A plain key in the place of one that is `WITHOUT OVERLAPS` would let the application's
/// periods overlap from then on. If S31 refuses the new one, it comes next.
#[test]
fn a_deferrable_key_without_overlaps_stays_one_after_s24() {
    let server = PgServer::shared();
    if server.version_num < 180000 {
        return;
    }
    compared_loosely(server);
    for (t, k, identity, apart) in [
        ("s24_periods", "text", "default", false),
        ("s24_periods_full", "text", "full", false),
        ("s24_periods_apart", "loose.citext", "default", true),
    ] {
        setup(
            server,
            &format!(
                "create table {t} (k {k} not null, \"valid at\" daterange not null, n int,
                   constraint {t}_k primary key (k, \"valid at\" without overlaps) deferrable);
                 alter table {t} replica identity {identity};
                 insert into {t} values ('a', '[2026-01-01,2026-02-01)', 1), ('b', '[2026-01-01,2026-02-01)', 2);
                 create publication {t} for table {t}"
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select k, \"valid at\" as valid_at from {t}"))]);
        let messages = follow_the_steps(server, &f, t);
        assert_eq!(
            messages[0],
            format!(
                "error: public.{t} has a deferrable primary key, which slip-stream cannot follow: within one statement two rows can have the same key, and the changes no longer say which one is left\n  ALTER TABLE public.{t} DROP CONSTRAINT {t}_k, ADD PRIMARY KEY (k, \"valid at\" WITHOUT OVERLAPS);\n  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n"
            )
        );
        assert_eq!(messages.len(), 1 + usize::from(apart), "{messages:#?}");
        if apart {
            let step = "\n  CREATE UNIQUE INDEX slip_stream_key_";
            assert!(messages[1].contains(step), "{messages:#?}");
        }

        // one period overlaps the other, and neither index calls the two equal
        let overlap = format!("insert into {t} values ('a', '[2026-01-15,2026-03-01)', 3)");
        let error = server.admin().batch_execute(&overlap).unwrap_err();
        let exclusion = &::postgres::error::SqlState::EXCLUSION_VIOLATION;
        assert_eq!(error.code(), Some(exclusion), "{t}: {error}");
    }
}

/// The schema of what the tests of S31 compare with: `citext`, a collation that takes no
/// notice of upper and lower case, and what a `WITHOUT OVERLAPS` constraint needs.
fn compared_loosely(server: &PgServer) {
    static MADE: Once = Once::new();
    MADE.call_once(|| {
        setup(
            server,
            "create schema loose; create extension citext schema loose;
             create extension btree_gist schema loose;
             create collation loose.nd (provider = icu, locale = 'und-u-ks-level2', deterministic = false);",
        );
    });
}

/// What S31 says when its step makes a unique index that calls more values equal than the one
/// before. An application that relies on that one would fail after the step.
const REFUSES_LATER: &str = "  From then on, it refuses to write a row whose values there it calls equal to another row's: check first that no application does.\n";

/// `write` puts in a row of `table` whose key is equal to another row's. Postgres refuses it
/// after a step of which S31 says `REFUSES_LATER`, and takes it after another one.
fn writes_an_equal_key(server: &PgServer, table: &str, message: &str, write: &str) {
    let written = server.admin().batch_execute(write);
    let refused = written.err().map(|error| error.code().cloned().unwrap());
    let unique = ::postgres::error::SqlState::UNIQUE_VIOLATION;
    let says = message.contains(REFUSES_LATER).then_some(unique);
    assert_eq!(refused, says, "{table}");
}

/// What S31 says when a table's identity, and so what its publications must fit, becomes
/// another one, `identity`.
fn check_publications(identity: &str) -> String {
    format!(
        "  Check the publications of the table first: from then on, Postgres refuses every UPDATE and DELETE on it while one of them has a row filter or a column list that does not fit {identity}, or, from Postgres 18, leaves out a generated column of it.\n"
    )
}

/// S31 for `public.{t}`, whose key is `k` of index `{t}_k`, with these steps.
fn s31(t: &str, steps: &str) -> String {
    format!(
        "error: public.{t} takes its key from the index {t}_k, which tells values of k apart that Postgres calls equal: the copy could miss rows\n{steps}  If slip-stream has copied the table already, start over after these steps (docs/postgres-destination-setup.md, \"Starting over\"): rows may be missing from the copy.\n"
    )
}

/// The first copy reads the rows in the order of the column's own type, page after page,
/// each after the last key. The copy's primary key is over that type too. Two rows with keys
/// that are equal there would be one.
#[test]
fn an_identity_index_that_tells_equal_keys_apart_is_s31() {
    let server = PgServer::shared();
    compared_loosely(server);
    let kinds = [
        ("operator", "loose.citext", "text_ops"),
        ("collation", "text collate loose.nd", "collate \"C\""),
    ];
    for (kind, k, how) in kinds {
        // no primary key, one that can be the key at once, and one that Postgres does not take
        // for a replica identity
        for (which, id) in [
            ("new", "id int not null"),
            ("primary", "id int primary key"),
            ("deferrable", "id int primary key deferrable"),
        ] {
            let t = format!("s31_{kind}_{which}");
            setup(
                server,
                &format!(
                    "create table {t} ({id}, k {k} not null, n int);
                     create unique index {t}_k on {t} (k {how});
                     alter table {t} replica identity using index {t}_k;
                     insert into {t} values (1, 'ab', 1), (2, 'AB', 2);
                     create publication {t} for table {t}"
                ),
            );
            let mut f = StreamFixture::new(server, &t, &t, &t);
            f.with_models(&[("m", &format!("select id, k, n from {t}"))]);
            let locks =
                "  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n".to_string();
            let from_then_on = format!(
                "{}  If slot {t} already exists, drop and recreate it after this change.\n",
                check_publications("the primary key")
            );
            let steps = match which {
                "new" => format!(
                    "  ALTER TABLE public.{t} ADD PRIMARY KEY (k), REPLICA IDENTITY DEFAULT;\n  Postgres refuses this while two rows have values there that it calls equal: change these first.\n{REFUSES_LATER}{locks}"
                ),
                "primary" => {
                    format!("  ALTER TABLE public.{t} REPLICA IDENTITY DEFAULT;\n{from_then_on}")
                }
                _ => format!(
                    "  ALTER TABLE public.{t} DROP CONSTRAINT {t}_pkey, ADD PRIMARY KEY (id), REPLICA IDENTITY DEFAULT;\n{locks}{from_then_on}"
                ),
            };
            let expected = s31(&t, &steps);
            if which == "new" {
                // as it says
                let stderr = failed(&f.run_binary(TIMEOUT));
                assert_eq!(stderr, expected);
                refuses_equal_keys(server, &t, steps_of(&stderr)[0]);
                setup(server, &format!("update {t} set k = 'b' where n = 2"));
            }
            assert_eq!(follow_the_steps(server, &f, &t), [&expected[..]]);
            let write = format!("insert into {t} values (3, 'Ab', 3)");
            writes_an_equal_key(server, &t, &expected, &write);
        }
    }

    // The key's order is the index's, not the table's, and only one of its columns, whose
    // names need quotes, compares otherwise.
    let t = "s31_names";
    setup(
        server,
        &format!(
            "create table {t} (\"No\" int not null, \"Code\" loose.citext not null, n int);
             create unique index \"By Code\" on {t} (\"Code\" text_ops, \"No\") include (n);
             alter table {t} replica identity using index \"By Code\";
             insert into {t} values (1, 'a', 1), (2, 'A', 2);
             create publication {t} for table {t}"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[(
        "m",
        &format!("select \"No\" as no, \"Code\" as code from {t}"),
    )]);
    let messages = follow_the_steps(server, &f, t);
    let start = format!(
        "error: public.{t} takes its key from the index By Code, which tells values of Code apart that Postgres calls equal: the copy could miss rows\n  ALTER TABLE public.{t} ADD PRIMARY KEY (\"Code\", \"No\"), REPLICA IDENTITY DEFAULT;\n"
    );
    assert!(
        messages.len() == 1 && messages[0].starts_with(&start),
        "{messages:#?}"
    );
}

/// Keys that are equal are told apart by a `WITHOUT OVERLAPS` constraint too: it compares a
/// `citext` as text. Its index can be the primary key's, where the replica identity `DEFAULT`
/// or `FULL` does not help.
#[test]
fn a_constraint_without_overlaps_that_tells_equal_keys_apart_is_s31() {
    let server = PgServer::shared();
    if server.version_num < 180000 {
        return;
    }
    compared_loosely(server);
    let unique = "constraint {t}_k unique (k, r without overlaps)";
    let primary = "constraint {t}_k primary key (k, r without overlaps)";
    let by_index = "alter table {t} replica identity using index {t}_k";
    let add = format!(
        "  ALTER TABLE public.{{t}} ADD PRIMARY KEY (k, r), REPLICA IDENTITY DEFAULT;\n  Postgres refuses this while two rows have values there that it calls equal: change these first.\n{REFUSES_LATER}  ADD PRIMARY KEY builds an index, and locks the table meanwhile.\n"
    );
    let index = |columns: &str| {
        format!(
            "  CREATE UNIQUE INDEX slip_stream_key_{{oid}} ON public.{{t}} ({columns});\n  ALTER TABLE public.{{t}} REPLICA IDENTITY USING INDEX slip_stream_key_{{oid}};\n  Postgres refuses the index while two rows have values there that it calls equal: change these first.\n{REFUSES_LATER}  CREATE UNIQUE INDEX holds up every write to the table until it is done.\n"
        )
    };
    let default = format!(
        "  ALTER TABLE public.{{t}} REPLICA IDENTITY DEFAULT;\n{}  If slot {{t}} already exists, drop and recreate it after this change.\n",
        check_publications("the primary key")
    );
    let not_full = format!(
        "{}{}  Other programs may read a slot without a publication, as wal2json does: they then no longer get the full old rows.\n",
        index("k, r"),
        check_publications("that index")
    );
    let narrow = "create unique index {t}_k on {t} (k text_ops); alter table {t} replica identity using index {t}_k";
    // each with its constraints, what follows them, the steps, and whether they need the
    // equal keys changed
    let cases = [
        ("unique", unique.to_string(), by_index, add, true),
        (
            "beside",
            format!("primary key (id), {unique}"),
            by_index,
            default,
            false,
        ),
        ("primary", primary.to_string(), "", index("k, r"), true),
        (
            "full",
            primary.to_string(),
            "alter table {t} replica identity full",
            not_full,
            true,
        ),
        // the primary key cannot be the identity: it compares in the same way
        (
            "both",
            "constraint {t}_p primary key (k, r without overlaps)".to_string(),
            narrow,
            index("k"),
            true,
        ),
        // nor here, and a plain one in its place would let periods overlap
        (
            "deferrable",
            "constraint {t}_p primary key (id, r without overlaps) deferrable".to_string(),
            narrow,
            index("k"),
            true,
        ),
    ];
    for (case, constraints, identity, steps, unequal) in cases {
        let t = format!("s31_apart_{case}");
        let fill_in = |text: &str| text.replace("{t}", &t);
        setup(
            server,
            &fill_in(&format!(
                "create table {{t}} (id int not null, k loose.citext not null, r daterange not null, n int, {constraints});
                 {identity};
                 insert into {{t}} values (1, 'ab', '[2026-01-01,2026-02-01)', 1), (2, 'AB', '[2026-01-01,2026-02-01)', 2);
                 create publication {{t}} for table {{t}}"
            )),
        );
        let query = format!(
            "select '{t}'::regclass::oid, (select count(*) from pg_constraint where conrelid = '{t}'::regclass and conexclop is not null)"
        );
        let row = server.admin().query_one(&query, &[]).unwrap();
        let (oid, constraints): (u32, i64) = (row.get(0), row.get(1));
        let steps = fill_in(&steps).replace("{oid}", &oid.to_string());
        let expected = s31(&t, &steps);
        let mut f = StreamFixture::new(server, &t, &t, &t);
        f.with_models(&[("m", &format!("select * from {t}"))]);
        if unequal {
            let stderr = failed(&f.run_binary(TIMEOUT));
            assert_eq!(stderr, expected);
            refuses_equal_keys(server, &t, steps_of(&stderr)[0]);
            setup(server, &format!("update {t} set k = 'b' where n = 2"));
        }
        assert_eq!(follow_the_steps(server, &f, &t), [&expected[..]]);
        let write = format!("insert into {t} values (3, 'Ab', '[2026-01-01,2026-02-01)', 3)");
        writes_an_equal_key(server, &t, &expected, &write);
        // the constraint is the application's, and stays
        assert_eq!(constraints, 1);
        let row = server.admin().query_one(&query, &[]).unwrap();
        assert_eq!(row.get::<_, i64>(1), constraints, "{t}");
    }
}

/// `step` fails because two rows of `table` have equal keys, and leaves the table as it was.
fn refuses_equal_keys(server: &PgServer, table: &str, step: &str) {
    let _alone = one_at_a_time();
    let error = server.admin().batch_execute(step).unwrap_err();
    let error = error.as_db_error().unwrap();
    let unique = &::postgres::error::SqlState::UNIQUE_VIOLATION;
    assert_eq!(error.code(), unique, "{error}");
    takes_changes(server, table, "the step that failed");
}

/// The classes that S31 refuses are not all harmful: one of two that Postgres stores alike can
/// tell no more apart than the other. They are refused all the same, and the message does not
/// say more than it knows.
#[test]
fn an_identity_index_of_a_harmless_class_is_s31_too() {
    let server = PgServer::shared();
    for (t, k, class, values) in [
        ("s31_harmless", "text", "bpchar_ops", ["a", "b"]),
        ("s31_harmless_int", "int", "oid_ops", ["1", "2"]),
    ] {
        let [first, second] = values;
        setup(
            server,
            &format!(
                "create table {t} (k {k} not null, n int);
                 create unique index {t}_k on {t} (k {class});
                 alter table {t} replica identity using index {t}_k;
                 insert into {t} values ('{first}', 1), ('{second}', 2);
                 create publication {t} for table {t}"
            ),
        );
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select k, n from {t}"))]);
        let messages = follow_the_steps(server, &f, t);
        let start = format!(
            "error: public.{t} takes its key from the index {t}_k, which tells values of k apart that Postgres calls equal: the copy could miss rows\n  ALTER TABLE public.{t} ADD PRIMARY KEY (k), REPLICA IDENTITY DEFAULT;\n"
        );
        assert!(
            messages.len() == 1 && messages[0].starts_with(&start),
            "{messages:#?}"
        );
    }
}

/// The caution in S31: another index becomes what Postgres looks at, the primary key's, or,
/// after `FULL`, one that has fewer columns.
#[test]
fn s31_warns_about_publications_that_do_not_fit_the_new_identity() {
    let server = PgServer::shared();
    compared_loosely(server);
    let index = "create unique index {t}_k on {t} (k text_ops); alter table {t} replica identity using index {t}_k";
    let mut cases = Vec::new();
    // column lists and row filters are there from 15 on
    if server.version_num >= 150000 {
        cases.push(("s31_listed", "primary key (id)", index, "(k, n)"));
    }
    if server.version_num >= 180000 {
        cases.push((
            "s31_filtered",
            "primary key (k, r without overlaps)",
            "alter table {t} replica identity full",
            "where (n > 0)",
        ));
    }
    for (t, key, identity, part) in cases {
        let identity = identity.replace("{t}", t);
        setup(
            server,
            &format!(
                "create table {t} (id int not null, k loose.citext not null, r daterange not null, n int, {key});
                 {identity};
                 insert into {t} values (1, 'a', '[2026-01-01,2026-02-01)', 1), (2, 'b', '[2026-01-01,2026-02-01)', 2);
                 create publication {t} for table {t};
                 create publication {t}_other for table {t} {part}"
            ),
        );
        takes_changes(server, t, "the setup");
        let mut f = StreamFixture::new(server, t, t, t);
        f.with_models(&[("m", &format!("select id, k, r from {t}"))]);
        let stderr = failed(&f.run_binary(TIMEOUT));
        assert!(
            stderr.contains("  Check the publications of the table first: "),
            "{stderr}"
        );
        let step = steps(&stderr);
        let changes = format!("begin; {step} update {t} set n = 3; rollback");
        let _alone = one_at_a_time();
        let error = server.admin().batch_execute(&changes).unwrap_err();
        let error = error.as_db_error().unwrap().message().to_string();
        assert_eq!(error, format!("cannot update table \"{t}\""));
    }
}

/// The model reads the primary key, which S31's step makes the table's key. It does not read
/// the column that is the key until then, and nobody is told to add it.
#[test]
fn a_model_is_not_checked_against_the_key_that_s31_replaces() {
    let server = PgServer::shared();
    compared_loosely(server);
    let t = "s31_model";
    setup(
        server,
        &format!(
            "create table {t} (id int primary key, k loose.citext not null, n int);
             create unique index {t}_k on {t} (k text_ops);
             alter table {t} replica identity using index {t}_k;
             insert into {t} values (1, 'a', 1), (2, 'A', 2);
             create publication {t} for table {t}"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[("m", &format!("select id, n from {t}"))]);
    let messages = follow_the_steps(server, &f, t);
    let start = format!("error: public.{t} takes its key from the index {t}_k, ");
    assert!(
        messages.len() == 1 && messages[0].starts_with(&start) && !messages[0].contains("select"),
        "{messages:#?}"
    );
}

/// A table that is `FULL` stays so under S8, and needs a publication that sends all its
/// generated columns. S31's step ends `FULL`, and nobody is told of a setting that is not
/// needed then.
#[test]
fn a_full_table_is_not_published_before_s31_is_settled() {
    let server = PgServer::shared();
    if server.version_num < 180000 {
        return;
    }
    compared_loosely(server);
    let t = "s31_s12_full";
    setup(
        server,
        &format!(
            "create table {t} (k loose.citext not null, r daterange not null, n int, g int generated always as (n * 2) stored,
               primary key (k, r without overlaps));
             alter table {t} replica identity full;
             insert into {t} (k, r, n) values ('a', '[2026-01-01,2026-02-01)', 1), ('b', '[2026-01-01,2026-02-01)', 2);
             create table {t}_other (id int primary key);
             create publication {t} for table {t}_other"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[("m", &format!("select k, r, n from {t}"))]);
    let messages = follow_the_steps(server, &f, t);
    assert_eq!(messages.len(), 2, "{messages:#?}");
    assert!(!messages[0].contains("ALTER PUBLICATION"), "{messages:#?}");
    assert_eq!(
        messages[1],
        format!(
            "error: publication {t} does not include public.{t}\n  ALTER PUBLICATION {t} ADD TABLE public.{t};\n"
        )
    );
}

/// S13 takes away the column list that names `g`, which S31 makes the key. Postgres takes no
/// changes then unless the publication sends generated columns, and S13 knows of that only
/// once `g` is the key.
#[test]
fn a_column_list_stays_until_s31_is_settled() {
    let server = PgServer::shared();
    if server.version_num < 180000 {
        return; // there is no such setting, and none is needed
    }
    compared_loosely(server);
    let t = "s31_s13";
    setup(
        server,
        &format!(
            "create table {t} (id int not null, g int generated always as (id * 2) stored primary key, k loose.citext not null, n int);
             create unique index {t}_k on {t} (k text_ops);
             alter table {t} replica identity using index {t}_k;
             insert into {t} (id, k, n) values (1, 'a', 1), (2, 'A', 2);
             create publication {t} for table {t} (g, k, n)"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[("m", &format!("select g, k, n from {t}"))]);
    let messages = follow_the_steps(server, &f, t);
    assert_eq!(messages.len(), 2, "{messages:#?}");
    assert!(!messages[0].contains("PUBLICATION"), "{messages:#?}");
    let list = format!("  publication {t} has a column list for public.{t}; ");
    let first = format!("\n    ALTER PUBLICATION {t} SET (publish_generated_columns = stored);\n");
    assert!(
        messages[1].contains(&list) && messages[1].contains(&first),
        "{messages:#?}"
    );
}

/// S12's steps depend on the key's columns, and S31's can give the table another key.
#[test]
fn a_table_is_not_published_before_s31_is_settled() {
    let server = PgServer::shared();
    compared_loosely(server);
    let t = "s31_s12";
    setup(
        server,
        &format!(
            "create table {t} (id int primary key, k loose.citext not null, n int);
             create unique index {t}_k on {t} (k text_ops);
             alter table {t} replica identity using index {t}_k;
             insert into {t} values (1, 'a', 1), (2, 'A', 2);
             create table {t}_other (id int primary key);
             create publication {t} for table {t}_other"
        ),
    );
    let mut f = StreamFixture::new(server, t, t, t);
    f.with_models(&[("m", &format!("select id, k from {t}"))]);
    let messages = follow_the_steps(server, &f, t);
    assert_eq!(messages.len(), 2, "{messages:#?}");
    assert!(!messages[0].contains("PUBLICATION"), "{messages:#?}");
    assert_eq!(
        messages[1],
        format!(
            "error: publication {t} does not include public.{t}\n  ALTER PUBLICATION {t} ADD TABLE public.{t};\n"
        )
    );
}

/// Another order or another class is no other comparison, and one that calls more values
/// equal than the type does tells none apart. The class of many types comes by way of
/// another type.
#[test]
fn an_identity_index_that_compares_as_its_columns_do_is_fine() {
    let server = PgServer::shared();
    compared_loosely(server);
    setup(
        server,
        "create type loose.colour as enum ('red', 'green');
         create type loose.pair as (a int, b numeric);
         create domain loose.code as loose.citext;
         create domain loose.note as varchar(20);
         create domain loose.word as text collate loose.nd;",
    );
    let mut kinds = vec![
        ("text", ""),
        ("text", "text_pattern_ops"),
        ("text", "varchar_ops desc"),
        ("text", "collate \"C\""),
        // it calls more values equal than the column does
        ("text", "collate loose.nd"),
        ("text collate \"C\"", "collate \"und-x-icu\""),
        ("text collate loose.nd", ""),
        ("text collate loose.nd", "desc"),
        ("varchar", ""),
        ("varchar(20)", ""),
        ("varchar(20)", "varchar_pattern_ops"),
        ("char(5)", "bpchar_pattern_ops"),
        ("name", ""),
        ("loose.citext", ""),
        ("loose.citext", "loose.citext_ops"),
        ("loose.citext", "loose.citext_pattern_ops"),
        ("loose.citext", "collate \"C\""),
        ("loose.code", ""),
        ("loose.code", "loose.citext_pattern_ops"),
        ("loose.note", ""),
        ("loose.note", "text_pattern_ops"),
        ("loose.word", ""),
        ("loose.colour", ""),
        ("loose.pair", ""),
        ("int[]", ""),
        ("text[]", "collate \"C\""),
        ("text[] collate loose.nd", ""),
        ("loose.citext[]", ""),
        ("int4range", ""),
        ("int4multirange", ""),
        ("numeric", ""),
        ("numeric(10,2)", "desc"),
        ("double precision", ""),
        ("int", ""),
        ("bigint", ""),
        ("oid", ""),
        ("regclass", ""),
        ("boolean", ""),
        ("uuid", "desc"),
        ("bytea", ""),
        ("jsonb", ""),
        ("date", ""),
        ("timestamp", ""),
        ("timestamptz", ""),
        ("interval", ""),
        ("inet", ""),
        ("cidr", ""),
        ("macaddr", ""),
        ("bit(3)", ""),
        ("bit varying", ""),
        ("money", ""),
    ];
    // The index of a unique constraint, for which Postgres takes no other comparison unless it
    // is `WITHOUT OVERLAPS`.
    let constraint = kinds.len();
    kinds.extend([
        ("loose.citext", "unique"),
        ("text collate loose.nd", "unique"),
    ]);
    let (mut tables, mut models) = (Vec::new(), Vec::new());
    for (i, (kind, how)) in kinds.iter().enumerate() {
        let t = format!("s31_fine_{i}");
        let index = match i < constraint {
            true => format!("create unique index {t}_k on {t} (k {how})"),
            false => format!("alter table {t} add constraint {t}_k unique (k)"),
        };
        setup(
            server,
            &format!(
                "create table {t} (k {kind} not null, n int); {index};
                 alter table {t} replica identity using index {t}_k"
            ),
        );
        models.push((format!("m{i}"), format!("select k, n from {t}")));
        tables.push(t);
    }
    // a key of several columns, in another order than the table's
    let t = "s31_fine_several";
    setup(
        server,
        &format!(
            "create table {t} (a int not null, b text collate loose.nd not null, c loose.citext not null, n int);
             create unique index {t}_k on {t} (c loose.citext_pattern_ops, a desc, b);
             alter table {t} replica identity using index {t}_k"
        ),
    );
    models.push(("several".to_string(), format!("select a, b, c from {t}")));
    tables.push(t.to_string());
    let t = "s31_fine";
    setup(
        server,
        &format!("create publication {t} for table {}", tables.join(", ")),
    );
    let _slot = Slot::logical(server, t);
    let mut f = StreamFixture::new(server, &tables[0], t, t);
    let models: Vec<(&str, &str)> = models.iter().map(|(n, s)| (&n[..], &s[..])).collect();
    f.with_models(&models);
    let source = connect(&f);
    assert_eq!(source.tables().len(), kinds.len() + 1);
    let mut several = source.tables().iter();
    let several = several.find(|info| info.table.name == "s31_fine_several");
    assert_eq!(several.unwrap().key, ["c", "a", "b"]);

    // Postgres takes no other comparison for these constraints
    for (kind, how) in [
        ("loose.citext", "text_ops"),
        ("text collate loose.nd", "collate \"C\""),
    ] {
        for constraint in ["unique", "primary key"] {
            let error = server.admin().batch_execute(&format!(
                "begin; create table s31_no (k {kind} not null); create unique index s31_no_k on s31_no (k {how});
                 alter table s31_no add {constraint} using index s31_no_k; commit"
            ));
            let error = error.unwrap_err();
            assert_eq!(
                error.as_db_error().unwrap().message(),
                "index \"s31_no_k\" column number 1 does not have default sorting behavior",
                "{kind} {constraint}"
            );
        }
    }
}

/// The index of such a constraint is a GiST index. It compares each column by the operator
/// that the constraint names, and by the column's own collation, and the last one by whether
/// its ranges overlap.
#[test]
fn a_constraint_without_overlaps_that_compares_as_its_columns_do_is_fine() {
    let server = PgServer::shared();
    if server.version_num < 180000 {
        return;
    }
    compared_loosely(server);
    setup(server, "create type loose.size as enum ('s', 'l')");
    let kinds = [
        "int",
        "text",
        "varchar(20)",
        "char(5)",
        "text collate loose.nd",
        "char(5) collate loose.nd",
        "loose.size",
        "numeric",
        "timestamptz",
        "bit varying",
        "int4range",
    ];
    let (mut tables, mut models) = (Vec::new(), Vec::new());
    for (i, kind) in kinds.iter().enumerate() {
        for constraint in ["unique", "primary key"] {
            let t = format!("s31_overlaps_{}", tables.len());
            let identity = match constraint {
                "unique" => format!("using index {t}_k"),
                _ => "default".to_string(),
            };
            setup(
                server,
                &format!(
                    "create table {t} (k {kind} not null, r daterange not null, n int,
                       constraint {t}_k {constraint} (k, r without overlaps));
                     alter table {t} replica identity {identity}"
                ),
            );
            models.push((
                format!("m{i}_{}", tables.len()),
                format!("select k, r from {t}"),
            ));
            tables.push(t);
        }
    }
    let t = "s31_overlaps";
    setup(
        server,
        &format!("create publication {t} for table {}", tables.join(", ")),
    );
    let _slot = Slot::logical(server, t);
    let mut f = StreamFixture::new(server, &tables[0], t, t);
    let models: Vec<(&str, &str)> = models.iter().map(|(n, s)| (&n[..], &s[..])).collect();
    f.with_models(&models);
    let source = connect(&f);
    assert_eq!(source.tables().len(), tables.len());
    for info in source.tables() {
        assert_eq!(info.key, ["k", "r"], "{}", info.table);
    }

    // it is right about the collation: two values that are equal there do not go in twice
    let error = server.admin().batch_execute(
        "begin; create table s31_no_nd (k text collate loose.nd, r daterange, unique (k, r without overlaps));
         insert into s31_no_nd values ('a', '[2026-01-01,2026-02-01)'), ('A', '[2026-01-01,2026-02-01)'); commit",
    );
    let error = error.unwrap_err();
    let exclusion = &::postgres::error::SqlState::EXCLUSION_VIOLATION;
    assert_eq!(error.as_db_error().unwrap().code(), exclusion);
}

#[test]
fn problems_of_every_model_and_table_are_reported_together() {
    let server = PgServer::shared();
    setup(
        server,
        "create schema many;
         create table many.customers (id bigint primary key, email varchar(20), n int);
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
