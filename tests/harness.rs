//! The comparison harness: runs of the real binary under a random workload over
//! two tables, with each model's copy compared with its SQL on the source at
//! checkpoints, some of them with slip-stream killed and started again on the
//! way; and tests of the harness itself, that it tells a wrong copy from a right
//! one, and from a late one.
//! Prints its seeds; `SLIP_STREAM_TEST_SEED` repeats a run.

mod support;

use std::collections::BTreeSet;
use std::process::Command;
use std::time::{Duration, Instant};

use support::compare::{self, Difference, Table, compare};
use support::copy::{copy_rows, source_rows};
use support::harness::{Failure, Harness, Kill, Sides, TIMEOUT, model_files, models};
use support::pg::PgServer;
use support::stream::{Rng, Slot, StreamFixture, one_at_a_time};
use support::workload::{Batch, COLUMNS, Change, Kind, MARKER_ID, Workload};

fn table(columns: &[&str], rows: &[&[Option<&str>]]) -> Table {
    Table {
        columns: columns.iter().map(|c| c.to_string()).collect(),
        rows: rows
            .iter()
            .map(|row| row.iter().map(|v| v.map(str::to_string)).collect())
            .collect(),
    }
}

#[test]
fn equal_tables_have_no_differences_in_any_row_order() {
    let copy = table(&["id", "s"], &[&[Some("1"), Some("a")], &[Some("2"), None]]);
    let source = table(&["id", "s"], &[&[Some("2"), None], &[Some("1"), Some("a")]]);
    assert!(compare(&copy, &source, &["id"]).is_empty());
}

#[test]
fn a_missing_an_extra_and_a_different_row_are_told_apart() {
    let copy = table(
        &["id", "s"],
        &[
            &[Some("1"), Some("a")],
            &[Some("2"), Some("b")],
            &[Some("3"), Some("c")],
        ],
    );
    let source = table(
        &["id", "s"],
        &[
            &[Some("1"), Some("a")],
            &[Some("2"), Some("x")],
            &[Some("4"), Some("d")],
        ],
    );
    assert_eq!(
        compare(&copy, &source, &["id"]).to_string(),
        "3 rows differ\
         \n  id 2: the copy has \"2\", \"b\"; the source has \"2\", \"x\"\
         \n  id 3: the copy has \"3\", \"c\"; the source has no row\
         \n  id 4: the copy has no row; the source has \"4\", \"d\""
    );
}

#[test]
fn null_is_not_an_empty_string() {
    let copy = table(&["id", "s"], &[&[Some("1"), None]]);
    let source = table(&["id", "s"], &[&[Some("1"), Some("")]]);
    assert_eq!(
        compare(&copy, &source, &["id"]).to_string(),
        "1 row differs\n  id 1: the copy has \"1\", null; the source has \"1\", \"\""
    );
}

#[test]
fn a_key_that_appears_twice_is_a_difference_even_on_both_sides() {
    let once = table(&["id"], &[&[Some("1")]]);
    let twice = table(&["id"], &[&[Some("1")], &[Some("1")]]);
    let text = |copy, source| compare(copy, source, &["id"]).to_string();
    assert_eq!(
        text(&twice, &once),
        "1 row differs\n  id 1: the copy has 2 rows: \"1\" and \"1\"; the source has \"1\""
    );
    assert_eq!(
        text(&once, &twice),
        "1 row differs\n  id 1: the copy has \"1\"; the source has 2 rows: \"1\" and \"1\""
    );
    assert_eq!(compare(&twice, &twice, &["id"]).rows.len(), 1);
}

#[test]
fn compound_keys_are_never_confused() {
    // joined by commas, both first keys would be z,x,y
    let copy = table(
        &["a", "b"],
        &[&[Some("x,y"), Some("z")], &[Some("k"), None]],
    );
    let source = table(
        &["a", "b"],
        &[&[Some("y"), Some("z,x")], &[Some("k"), Some("")]],
    );
    let found = compare(&copy, &source, &["b", "a"]);
    assert_eq!(found.rows.len(), 4);
    assert!(
        found
            .to_string()
            .contains("\n  b z, a x,y: the copy has \"x,y\", \"z\"; the source has no row"),
        "{found}"
    );
}

#[test]
fn a_failure_shows_ten_rows_with_long_values_cut() {
    let long = "é".repeat(100);
    let ids: Vec<String> = (10..22).map(|id| id.to_string()).collect();
    let rows: Vec<Vec<Option<&str>>> = ids
        .iter()
        .map(|id| vec![Some(id.as_str()), Some(long.as_str())])
        .collect();
    let rows: Vec<&[Option<&str>]> = rows.iter().map(Vec::as_slice).collect();
    let text = compare(
        &table(&["id", "s"], &rows),
        &table(&["id", "s"], &[]),
        &["id"],
    )
    .to_string();
    let lines: Vec<&str> = text.lines().collect();
    assert_eq!(lines[0], "12 rows differ; the first 10:");
    assert_eq!(lines.len(), 11);
    assert_eq!(lines[1].matches('é').count(), 40);
}

#[test]
fn a_query_is_read_as_text_by_its_own_column_names() {
    let mut client = PgServer::shared().pinned("slip");
    let read = compare::read(
        &mut client,
        r#"select 7 as "Mixed Case", null::int as n, '' as e, true as t, 1.50 as d,
                  '2026-12-27 10:00+02'::timestamptz as at"#,
    );
    assert_eq!(read.columns, ["Mixed Case", "n", "e", "t", "d", "at"]);
    let text = |v: &str| Some(v.to_string());
    assert_eq!(
        read.rows,
        [[
            text("7"),
            None,
            text(""),
            text("true"),
            text("1.50"),
            text("2026-12-27 08:00:00+00")
        ]]
    );
}

/// The ids the harness's own tests change.
const IDS: i64 = 3000;

#[test]
fn a_seed_repeats_the_workload() {
    let run = || {
        let mut rng = Rng::new(7);
        let mut workload = Workload::half_full(&mut rng, &["t", "t_b"], IDS);
        let setup = workload.setup_sql();
        let batch = workload.batch(&mut rng, 200, true);
        (setup, batch.sql, batch.changes, rng.next_u64())
    };
    assert!(run() == run(), "the same seed gave two workloads");
}

#[test]
fn changed_once_leaves_out_repeated_ids_and_key_changes() {
    use Change::*;
    let batch = Batch {
        sql: Vec::new(),
        places: Vec::new(),
        changes: vec![
            vec![
                (0, Insert(1)),
                (0, Update(2)),
                (0, Delete(3)),
                (0, Insert(4)),
                (0, Rekey { from: 5, to: 6 }),
                // another table's ids are its own
                (1, Delete(1)),
                (1, Insert(2)),
            ],
            vec![
                (0, Delete(4)),
                (0, Update(6)),
                (0, Insert(7)),
                (0, Update(8)),
                (0, Update(8)),
            ],
            vec![(0, Rekey { from: 9, to: 3 }), (0, Delete(10))],
        ],
    };
    assert_eq!(batch.changed_once(0, Kind::Insert), [1, 7]);
    assert_eq!(batch.changed_once(0, Kind::Update), [2]);
    assert_eq!(batch.changed_once(0, Kind::Delete), [10]);
    assert_eq!(batch.changed_once(1, Kind::Insert), [2]);
    assert_eq!(batch.changed_once(1, Kind::Delete), [1]);
}

#[test]
fn the_workloads_account_matches_the_table() {
    let (mut rng, seed) = Rng::from_env();
    let server = PgServer::shared();
    let mut admin = server.admin();
    const TABLES: [&str; 2] = ["account", "account_b"];
    let mut workload = Workload::half_full(&mut rng, &TABLES, IDS);
    {
        let _alone = one_at_a_time();
        admin.batch_execute(&workload.setup_sql()).unwrap();
    }
    let before = TABLES.map(|table| source_rows(server, table, COLUMNS));
    for rows in &before {
        assert!(
            (1300..=1700).contains(&rows.len()),
            "seed {seed}: {} rows",
            rows.len()
        );
    }

    let batch = workload.batch(&mut rng, 60, false);
    for sql in &batch.sql {
        admin.batch_execute(sql).unwrap();
    }
    let stamp = |row: &Vec<Option<String>>| row[5].clone().unwrap();
    let mut written = Vec::new();
    for (table, (name, before)) in TABLES.iter().zip(&before).enumerate() {
        let after = source_rows(server, name, COLUMNS);
        for kind in [Kind::Insert, Kind::Update, Kind::Delete] {
            let ids = batch.changed_once(table, kind);
            assert!(
                !ids.is_empty(),
                "seed {seed}: no id of {name} changed once by {kind:?}"
            );
            for id in ids {
                let id = id.to_string();
                let (old, new) = (before.get(&id), after.get(&id));
                let right = match kind {
                    Kind::Insert => old.is_none() && new.is_some(),
                    Kind::Update => old.is_some_and(|o| new.is_some_and(|n| stamp(o) != stamp(n))),
                    Kind::Delete => old.is_some() && new.is_none(),
                };
                assert!(
                    right,
                    "seed {seed}: {kind:?} of id {id} in {name}: {old:?} became {new:?}"
                );
            }
        }
        written.extend(after.values().map(stamp).filter(|s| s != "0"));
    }
    let distinct: BTreeSet<&String> = written.iter().collect();
    assert_eq!(
        distinct.len(),
        written.len(),
        "seed {seed}: two rows share a stamp"
    );

    for sql in &workload.batch(&mut rng, 200, true).sql {
        admin.batch_execute(sql).unwrap();
    }
    for (table, name) in TABLES.iter().enumerate() {
        let after = source_rows(server, name, "id");
        let ids: BTreeSet<i64> = after.keys().map(|id| id.parse().unwrap()).collect();
        assert_eq!(&ids, workload.ids(table), "seed {seed}: {name}");
    }
}

/// New tables `name` and `{name}_b` with their workload, a slot, and a harness
/// over their models. Bind them in this order: the harness must be dropped, and
/// slip-stream with it, before the slot.
fn harness(name: &str, rng: &mut Rng, seed: u64, checkpoints: usize) -> (Workload, Slot, Harness) {
    let server = PgServer::shared();
    let workload = Workload::half_full(rng, &[name, &format!("{name}_b")], IDS);
    let slot = {
        let _alone = one_at_a_time();
        server.admin().batch_execute(&workload.setup_sql()).unwrap();
        Slot::logical(server, name)
    };
    let mut fixture = StreamFixture::postgres(server, name, name, name, name);
    let models = models(name);
    fixture.with_models(&model_files(&models));
    let sides = Sides::new(server, name, models);
    let mut harness = Harness::new(fixture, sides, workload.marker(), seed, checkpoints);
    harness.slot = Some((server, name.to_string()));
    (workload, slot, harness)
}

/// A model's filter, as SQL about one row of its table.
type Filter = fn(&str) -> String;

/// The filter of `{t}_kept`, of the row `row` of table `t`.
fn kept_filter(row: &str) -> String {
    format!("coalesce({row}.flag and {row}.n > 0, false)")
}

/// The filter of `{t}_dbt`, of the row `row` of table `{t}_b`.
fn dbt_filter(row: &str) -> String {
    format!("{row}.n is not null and {row}.s is distinct from 'x'")
}

/// Records in `{table}_moves` each row of the source's table `table` that
/// enters or leaves `filter`. That table is not published. Rows a truncate
/// removes are not seen.
fn count_moves(server: &PgServer, table: &str, filter: Filter) {
    let (old, new) = (filter("old"), filter("new"));
    let _alone = one_at_a_time();
    server
        .admin()
        .batch_execute(&format!(
            "create table {table}_moves (op text not null, entered bool not null);
             create function {table}_moves() returns trigger language plpgsql as $$
             declare
               was_kept bool := false;
               now_kept bool := false;
             begin
               if tg_op <> 'INSERT' then was_kept := {old}; end if;
               if tg_op <> 'DELETE' then now_kept := {new}; end if;
               if was_kept <> now_kept then
                 insert into {table}_moves values (tg_op, now_kept);
               end if;
               return null;
             end $$;
             create trigger moves after insert or update or delete on {table}
               for each row execute function {table}_moves();"
        ))
        .unwrap();
}

/// How many rows of `table` updates moved into its filter, and out of it: an
/// insert or a delete alone would not test what slip-stream does with a row
/// that moves.
fn moves(server: &PgServer, table: &str) -> (i64, i64) {
    let row = server
        .admin()
        .query_one(
            &format!(
                "select count(*) filter (where entered), count(*) filter (where not entered) \
                 from {table}_moves where op = 'UPDATE'"
            ),
            &[],
        )
        .unwrap();
    (row.get(0), row.get(1))
}

/// One update that moves a row of `table` into `{table}_kept`, and one that
/// moves a row out of it.
fn move_across_the_filter(table: &str) -> [String; 2] {
    let kept = kept_filter(table);
    [
        format!(
            "update {table} set flag = true, n = 1 where id = \
             (select min(id) from {table} where id > 0 and not {kept})"
        ),
        format!(
            "update {table} set flag = false where id = \
             (select min(id) from {table} where id > 0 and {kept})"
        ),
    ]
}

/// A kill, or none, for each of `checkpoints` checkpoints: a quarter of each
/// kind and a quarter without, in a drawn order. The first checkpoint has no
/// run before its batch, so it draws only a kill while catching up, or none.
fn drawn_kills(rng: &mut Rng, checkpoints: usize) -> Vec<Option<Kill>> {
    let mut kills: Vec<Option<Kill>> = (0..checkpoints)
        .map(|i| match i % 4 {
            0 => Some(Kill::BeforeTheBatch),
            1 => Some(Kill::DuringTheBatch),
            2 => Some(Kill::WhileCatchingUp(Duration::from_micros(
                rng.below(50_001),
            ))),
            _ => None,
        })
        .collect();
    for i in (1..kills.len()).rev() {
        kills.swap(i, rng.below(i as u64 + 1) as usize);
    }
    let may_be_first: Vec<usize> = (0..kills.len())
        .filter(|&i| matches!(kills[i], None | Some(Kill::WhileCatchingUp(_))))
        .collect();
    kills.swap(
        0,
        may_be_first[rng.below(may_be_first.len() as u64) as usize],
    );
    kills
}

/// How many of `kills` are of each kind.
fn count_kills(kills: &[Option<Kill>]) -> String {
    let count = |of: fn(&Option<Kill>) -> bool| kills.iter().filter(|kill| of(kill)).count();
    format!(
        "{} kills before a batch, {} during one, {} while catching up, {} checkpoints without",
        count(|kill| matches!(kill, Some(Kill::BeforeTheBatch))),
        count(|kill| matches!(kill, Some(Kill::DuringTheBatch))),
        count(|kill| matches!(kill, Some(Kill::WhileCatchingUp(_)))),
        count(Option::is_none),
    )
}

fn a_whole_copy_passes(
    name: &str,
    checkpoints: usize,
    transactions: usize,
    truncates: bool,
    kills: bool,
) {
    let started = Instant::now();
    let (mut rng, seed) = Rng::from_env();
    let (mut workload, _slot, mut harness) = harness(name, &mut rng, seed, checkpoints);
    let server = PgServer::shared();
    let name_b = format!("{name}_b");
    // the tables whose rows a filter must see move; a run of single
    // transactions is too short for the other table's to be certain
    let mut filtered: Vec<(&str, Filter)> = vec![(name, kept_filter)];
    if transactions > 1 {
        filtered.push((&name_b, dbt_filter));
    }
    for &(table, filter) in &filtered {
        count_moves(server, table, filter);
    }
    let kills = match kills {
        true => drawn_kills(&mut rng, checkpoints),
        false => vec![None; checkpoints],
    };
    let (mut changes, mut rows) = (0, 0);
    for (checkpoint, &kill) in (1..).zip(&kills) {
        let mut batch = workload.batch(&mut rng, transactions, truncates);
        let changed: usize = batch.changes.iter().map(Vec::len).sum();
        // one transaction alone may be rolled back, or find no rows
        assert!(
            changed > 0 || transactions == 1,
            "seed {seed}: a batch changed nothing"
        );
        changes += changed;
        // chance alone may give so short a run no row that moves
        if transactions == 1 && checkpoint == checkpoints {
            batch.sql.extend(move_across_the_filter(name));
        }
        rows += harness
            .checkpoint_with(&batch.sql, kill)
            .unwrap_or_else(|failed| panic!("{failed}"));
    }
    assert!(changes > 0, "seed {seed}: the whole run changed nothing");
    for (table, table_name) in [name.to_string(), format!("{name}_b")].iter().enumerate() {
        let found = source_rows(server, table_name, "id");
        let mut ids: BTreeSet<i64> = found.keys().map(|id| id.parse().unwrap()).collect();
        // the marker is on the first table alone
        assert_eq!(
            ids.remove(&MARKER_ID),
            table == 0,
            "seed {seed}: the marker row in {table_name}"
        );
        assert_eq!(
            &ids,
            workload.ids(table),
            "seed {seed}: the workload's account of {table_name} is wrong"
        );
    }
    let mut moved = String::new();
    for (table, _) in filtered {
        let (entered, left) = moves(server, table);
        assert!(
            entered > 0 && left > 0,
            "seed {seed}: {entered} rows of {table} were updated into its filter and {left} out of it"
        );
        moved += &format!("{entered} rows of {table} into its filter and {left} out, ");
    }
    harness.stop();
    eprintln!(
        "seed {seed}: {checkpoints} checkpoints, {} transactions, {changes} changes, {moved}{rows} rows compared, {}, in {:.2?}",
        checkpoints * transactions,
        count_kills(&kills),
        started.elapsed()
    );
}

#[test]
fn a_whole_table_copy_passes() {
    a_whole_copy_passes("whole", 20, 30, false, true);
}

#[test]
fn a_whole_table_copy_passes_with_truncates() {
    a_whole_copy_passes("whole_truncates", 20, 30, true, true);
}

#[test]
fn a_whole_table_copy_passes_after_every_transaction() {
    a_whole_copy_passes("whole_each", 40, 1, false, false);
}

#[test]
fn an_emptied_table_passes_its_checkpoint() {
    let (mut rng, seed) = Rng::from_env();
    let (_workload, _slot, mut harness) = harness("emptied", &mut rng, seed, 2);
    for _ in 0..2 {
        let rows = harness.checkpoint(&["truncate emptied, emptied_b".to_string()]);
        // the marker's
        assert_eq!(rows.unwrap_or_else(|failed| panic!("{failed}")), 1);
    }
    harness.stop();
}

#[test]
fn a_held_up_copy_is_late_not_wrong() {
    let (mut rng, seed) = Rng::from_env();
    let (mut workload, _slot, mut harness) = harness("held", &mut rng, seed, 3);
    let mut next = |harness: &mut Harness| {
        let batch = workload.batch(&mut rng, 5, false);
        harness.checkpoint(&batch.sql)
    };
    next(&mut harness).unwrap_or_else(|failed| panic!("{failed}"));

    // readers go on, slip-stream's writes wait
    let mut holder = PgServer::shared().admin_db("slip_dest");
    holder
        .batch_execute("begin; lock table held.held in share mode")
        .unwrap();
    harness.timeout = Duration::from_secs(1);
    let failed = next(&mut harness).unwrap_err();
    assert!(matches!(failed.why, Failure::Late { .. }), "{failed}");
    let text = failed.to_string();
    let start = format!(
        "seed {seed}: checkpoint 2 of 3 (transactions 6 to 10): did not catch up within 1 s: it is live at "
    );
    assert!(text.starts_with(&start), "{text}");
    assert!(
        text.ends_with(&format!("\nrepeat with SLIP_STREAM_TEST_SEED={seed}")),
        "{text}"
    );

    holder.batch_execute("rollback").unwrap();
    harness.timeout = TIMEOUT;
    next(&mut harness).unwrap_or_else(|failed| panic!("{failed}"));
    harness.stop();
}

#[test]
fn an_exit_is_reported_as_an_exit() {
    let (mut rng, seed) = Rng::from_env();
    let (_workload, _slot, mut harness) = harness("exited", &mut rng, seed, 2);
    let change = ["update exited set n = n".to_string()];
    harness
        .checkpoint(&change)
        .unwrap_or_else(|failed| panic!("{failed}"));
    let pid = harness.running.as_ref().unwrap().id().to_string();
    assert!(
        Command::new("kill")
            .args(["-KILL", &pid])
            .status()
            .unwrap()
            .success()
    );
    let started = Instant::now();
    let failed = harness.checkpoint(&change).unwrap_err();
    assert!(matches!(failed.why, Failure::Exited(_)), "{failed}");
    assert!(
        failed
            .to_string()
            .contains("checkpoint 2 of 2 (transaction 2): slip-stream exited by itself: signal: 9"),
        "{failed}"
    );
    assert!(started.elapsed() < Duration::from_secs(5));
}

/// Makes the copy `{name}.{model}` skip the first write to `id`, and record it
/// in `{name}_drop.skipped`. A schema of its own keeps slip-stream's as it was.
fn skip_first_write(copy: &mut postgres::Client, name: &str, model: &str, id: i64) {
    copy.batch_execute(&format!(
        "create schema {name}_drop;
         create table {name}_drop.skipped (op text not null, id bigint not null);
         create function {name}_drop.skip_first() returns trigger language plpgsql as $$
         declare
           row_id bigint;
         begin
           if tg_op = 'DELETE' then row_id := old.id; else row_id := new.id; end if;
           if row_id = {id} and not exists (select 1 from {name}_drop.skipped) then
             insert into {name}_drop.skipped values (tg_op, row_id);
             return null;
           end if;
           -- returning new from a delete would skip it: new is null there
           if tg_op = 'DELETE' then return old; end if;
           return new;
         end $$;
         create trigger skip_first before insert or delete on {name}.{model}
           for each row execute function {name}_drop.skip_first();"
    ))
    .unwrap();
}

/// What `skip_first_write` recorded.
fn skipped(copy: &mut postgres::Client, name: &str) -> Vec<(String, i64)> {
    let skipped = copy
        .query(&format!("select op, id from {name}_drop.skipped"), &[])
        .unwrap();
    skipped.iter().map(|row| (row.get(0), row.get(1))).collect()
}

fn a_dropped_change_is_caught(name: &str, kind: Kind) {
    let (mut rng, seed) = Rng::from_env();
    let server = PgServer::shared();
    let (mut workload, _slot, mut harness) = harness(name, &mut rng, seed, 3);
    for _ in 0..2 {
        let batch = workload.batch(&mut rng, 30, false);
        harness
            .checkpoint(&batch.sql)
            .unwrap_or_else(|failed| panic!("{failed}"));
    }

    let batch = workload.batch(&mut rng, 30, false);
    let ids = batch.changed_once(0, kind);
    assert!(
        !ids.is_empty(),
        "seed {seed}: no id changed once by {kind:?}"
    );
    let id = ids[rng.below(ids.len() as u64) as usize];
    let mut copy = server.admin_db("slip_dest");
    skip_first_write(&mut copy, name, name, id);
    let old = source_rows(server, name, COLUMNS).remove(&id.to_string());
    let failed = harness.checkpoint(&batch.sql).unwrap_err();
    let new = source_rows(server, name, COLUMNS).remove(&id.to_string());

    let there = (old.is_some(), new.is_some());
    let expected = match kind {
        Kind::Insert => (false, true),
        Kind::Update => (true, true),
        Kind::Delete => (true, false),
    };
    assert_eq!(there, expected, "seed {seed}: {kind:?} of id {id}");
    let Failure::Differs { model, differences } = &failed.why else {
        panic!("{failed}")
    };
    assert_eq!(model, name, "{failed}");
    assert_eq!(
        differences.rows,
        [Difference {
            key: vec![Some(id.to_string())],
            copy: Vec::from_iter(old),
            source: Vec::from_iter(new),
        }],
        "{failed}"
    );
    let start = format!(
        "seed {seed}: checkpoint 3 of 3 (transactions 61 to 90): model {name}: 1 row differs\n  id {id}: the copy has "
    );
    assert!(failed.to_string().starts_with(&start), "{failed}");

    // an upsert is an INSERT .. ON CONFLICT, for an update too
    let op = if kind == Kind::Delete {
        "DELETE"
    } else {
        "INSERT"
    };
    assert_eq!(
        skipped(&mut copy, name),
        [(op.to_string(), id)],
        "seed {seed}"
    );
    harness.stop();
}

#[test]
fn a_dropped_insert_is_caught() {
    a_dropped_change_is_caught("drop_insert", Kind::Insert);
}

#[test]
fn a_dropped_update_is_caught() {
    a_dropped_change_is_caught("drop_update", Kind::Update);
}

#[test]
fn a_dropped_delete_is_caught() {
    a_dropped_change_is_caught("drop_delete", Kind::Delete);
}

/// The row stays in the source's table: only the filter's model loses it.
#[test]
fn a_dropped_delete_of_a_row_leaving_a_filter_is_caught() {
    let name = "drop_leaving";
    let kept = format!("{name}_kept");
    let (mut rng, seed) = Rng::from_env();
    let server = PgServer::shared();
    let (mut workload, _slot, mut harness) = harness(name, &mut rng, seed, 3);
    for _ in 0..2 {
        let batch = workload.batch(&mut rng, 30, false);
        harness
            .checkpoint(&batch.sql)
            .unwrap_or_else(|failed| panic!("{failed}"));
    }

    let held = copy_rows(
        server,
        "slip_dest",
        &format!("{name}.{kept}"),
        "id, n, flag",
    );
    let batch = workload.batch(&mut rng, 30, false);
    // a row the batch leaves alone, so that the delete at its end is its first
    let touched: BTreeSet<i64> = batch
        .changes
        .iter()
        .flatten()
        .filter(|(table, _)| *table == 0)
        .flat_map(|(_, change)| match *change {
            Change::Insert(id) | Change::Update(id) | Change::Delete(id) => vec![id],
            Change::Rekey { from, to } => vec![from, to],
            Change::Truncate => panic!("the batch truncates nothing"),
        })
        .collect();
    let ids: Vec<i64> = held
        .keys()
        .map(|id| id.parse().unwrap())
        .filter(|id| !touched.contains(id))
        .collect();
    assert!(
        !ids.is_empty(),
        "seed {seed}: {kept} holds no untouched row"
    );
    let id = ids[rng.below(ids.len() as u64) as usize];
    let mut copy = server.admin_db("slip_dest");
    skip_first_write(&mut copy, name, &kept, id);
    let mut sql = batch.sql;
    sql.push(format!("update {name} set flag = false where id = {id}"));
    let failed = harness.checkpoint(&sql).unwrap_err();

    let Failure::Differs { model, differences } = &failed.why else {
        panic!("{failed}")
    };
    assert_eq!(model, &kept, "{failed}");
    assert_eq!(
        differences.rows,
        [Difference {
            key: vec![Some(id.to_string())],
            copy: vec![held[&id.to_string()].clone()],
            source: Vec::new(),
        }],
        "{failed}"
    );
    assert!(
        source_rows(server, name, "id").contains_key(&id.to_string()),
        "seed {seed}: the row left the table, not the filter"
    );
    assert_eq!(
        skipped(&mut copy, name),
        [("DELETE".to_string(), id)],
        "seed {seed}"
    );
    harness.stop();
}
