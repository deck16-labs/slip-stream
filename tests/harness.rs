//! The comparison harness: runs of the real binary under a random workload over
//! two tables, with each model's copy compared with its SQL on the source at
//! checkpoints, some of them with slip-stream killed and started again on the
//! way, and at some of them, and at the end, each mirror with its table; and tests of
//! the harness itself, that it tells a wrong copy or mirror from a right one, and a wrong
//! copy from a late one.
//! Prints its seeds; `SLIP_STREAM_TEST_SEED` repeats a run.

mod support;

use std::collections::BTreeSet;
use std::process::Command;
use std::time::{Duration, Instant};

use bytes::Bytes;
use slip_stream::change::ValueRef;
use slip_stream::fill::{KeyValue, RowKey};
use slip_stream::row::RowForm;
use support::compare::{self, Difference, Table, compare};
use support::copy::{copy_rows, source_rows};
use support::harness::{
    Failure, Harness, Kill, Sides, TIMEOUT, mirrored_tables, model_files, models,
};
use support::pg::PgServer;
use support::stream::{Rng, Slot, StreamFixture, open_state, run_sql};
use support::workload::{
    Batch, COLUMNS, Change, Identity, Kind, LARGE, LeftOut, MARKER_ID, Sets, Workload,
};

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
        let mut workload = Workload::half_full(&mut rng, &["t", "t_b"], Identity::Default, IDS);
        let setup = workload.setup_sql();
        let batch = workload.batch(&mut rng, 200, true);
        (setup, batch.sql, batch.changes, rng.next_u64())
    };
    assert!(run() == run(), "the same seed gave two workloads");
}

/// A truncate just before leaves fewer rows than the two that move.
#[test]
fn rows_move_across_a_filter_in_an_emptied_table_too() {
    let mut rng = Rng::new(7);
    let (empty, one) = (
        Workload::half_full(&mut rng, &["t"], Identity::Default, 0),
        Workload::full(&["t"], Identity::Default, 1, 1),
    );
    let two = Workload::full(&["t"], Identity::Default, 2, 2);
    for (missing, mut workload) in [(2, empty), (1, one), (0, two)] {
        let sets = Sets::default();
        let batch = workload.move_across(&mut rng, 0, &sets, &sets);
        let changes: Vec<Change> = batch.changes.iter().flatten().map(|c| c.1).collect();
        let (inserts, updates) = changes.split_at(missing);
        assert!(
            inserts.iter().all(|c| matches!(c, Change::Insert(_))),
            "{missing}: {changes:?}"
        );
        let ids: Vec<i64> = workload.ids(0).iter().copied().collect();
        let [first, second] = ids[..] else {
            panic!("{missing}: {ids:?}")
        };
        let expected = [first, first, second, second].map(Change::Update);
        assert_eq!(updates, expected, "{missing}");
    }
}

#[test]
fn changed_once_leaves_out_repeated_ids_and_key_changes() {
    use Change::*;
    let batch = Batch {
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
        ..Batch::default()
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
    let mut workload = Workload::half_full(&mut rng, &TABLES, Identity::Default, IDS);
    run_sql(&mut admin, &workload.setup_sql()).unwrap();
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
        run_sql(&mut admin, sql).unwrap();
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
    harness_with(name, Identity::Default, rng, seed, checkpoints)
}

/// The same, with this replica identity of the tables.
fn harness_with(
    name: &str,
    identity: Identity,
    rng: &mut Rng,
    seed: u64,
    checkpoints: usize,
) -> (Workload, Slot, Harness) {
    let server = PgServer::shared();
    let workload = Workload::half_full(rng, &[name, &format!("{name}_b")], identity, IDS);
    run_sql(&mut server.admin(), &workload.setup_sql()).unwrap();
    let slot = Slot::logical(server, name);
    let mut fixture = StreamFixture::postgres(server, name, name, name, name);
    let models = models(name);
    fixture.with_models(&model_files(&models));
    let sides = Sides::new(server, name, models);
    let marker = workload.marker();
    let harness = Harness::new(fixture, sides, marker, (server, name), seed, checkpoints);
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
    run_sql(
        &mut server.admin(),
        &format!(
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
        ),
    )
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

/// Records in `{table}_left_out` each update of a row of `table` that leaves out a text
/// that is stored apart, and whether it changes the key. That table is not published.
fn count_left_out(server: &PgServer, table: &str) {
    run_sql(
        &mut server.admin(),
        &format!(
            "create table {table}_left_out (new_key bool not null);
             create function {table}_left_out() returns trigger language plpgsql as $$
             begin
               insert into {table}_left_out values (new.id <> old.id);
               return null;
             end $$;
             create trigger left_out after update on {table} for each row
               when (length(new.s) >= {LARGE} and new.s = old.s)
               execute function {table}_left_out();"
        ),
    )
    .unwrap();
}

/// How many such updates `table` had: in what the source sends of the new row, and with it
/// in what only the mirror can fill in, unless the identity is `FULL`.
fn left_out(server: &PgServer, table: &str) -> LeftOut {
    let count = format!(
        "select count(*) filter (where not new_key), count(*) filter (where new_key) \
         from {table}_left_out"
    );
    let row = server.admin().query_one(&count, &[]).unwrap();
    let count = |i: usize| usize::try_from(row.get::<_, i64>(i)).unwrap();
    LeftOut {
        same_key: count(0),
        new_key: count(1),
    }
}

/// The batch of a checkpoint of such a run, the last of which has what chance alone may not
/// give: updates that leave out a large value, which come first, so that the value is from an
/// earlier checkpoint, and in a short run rows that move across the models' filters.
fn whole_batch(
    workload: &mut Workload,
    rng: &mut Rng,
    (checkpoint, checkpoints): (usize, usize),
    transactions: usize,
    truncates: bool,
) -> Batch {
    if checkpoint < checkpoints {
        return workload.batch(rng, transactions, truncates);
    }
    let mut batch = workload.leave_out(rng);
    batch.append(workload.batch(rng, transactions, truncates));
    if checkpoints * transactions < 600 {
        let sets = |columns: &str, text: Option<&str>| Sets {
            columns: vec![columns.to_string()],
            text: text.map(|text| (text.to_string(), false)),
        };
        // out of `kept_filter`, of the first table, and into it, and the same for `dbt_filter`
        let (out, into) = (sets("flag = false", None), sets("flag = true, n = 1", None));
        batch.append(workload.move_across(rng, 0, &out, &into));
        let (out, into) = (sets("n = null", None), sets("n = 1", Some("null")));
        batch.append(workload.move_across(rng, 1, &out, &into));
    }
    batch
}

/// A kill, or none, for each of `checkpoints` checkpoints: a quarter of each
/// kind and a quarter without, in a drawn order. What four does not divide is
/// drawn too. The first checkpoint has no run before its batch, so it draws
/// only a kill while catching up, or none.
fn drawn_kills(rng: &mut Rng, checkpoints: usize) -> Vec<Option<Kill>> {
    let from = rng.below(4) as usize;
    let mut kills: Vec<Option<Kill>> = (from..from + checkpoints)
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

/// With kills, slip-stream is killed on the way, and the mirrors are compared after every
/// fourth checkpoint too, which stops it. Without, one process streams it all.
fn a_whole_copy_passes(
    name: &str,
    identity: Identity,
    checkpoints: usize,
    transactions: usize,
    truncates: bool,
    with_kills: bool,
) {
    let started = Instant::now();
    let (mut rng, seed) = Rng::from_env();
    let (mut workload, _slot, mut harness) =
        harness_with(name, identity, &mut rng, seed, checkpoints);
    let server = PgServer::shared();
    let name_b = format!("{name}_b");
    // the tables whose rows a filter must see move
    let filtered: [(&str, Filter); 2] = [(name, kept_filter), (&name_b, dbt_filter)];
    for (table, filter) in filtered {
        count_moves(server, table, filter);
        count_left_out(server, table);
    }
    let kills = match with_kills {
        true => drawn_kills(&mut rng, checkpoints),
        false => vec![None; checkpoints],
    };
    let (mut changes, mut rows, mut mirrored) = (0, 0, 0);
    let mut leaves_out = LeftOut::default();
    for (checkpoint, &kill) in (1..).zip(&kills) {
        let place = (checkpoint, checkpoints);
        let batch = whole_batch(&mut workload, &mut rng, place, transactions, truncates);
        leaves_out.same_key += batch.left_out.same_key;
        leaves_out.new_key += batch.left_out.new_key;
        let changed: usize = batch.changes.iter().map(Vec::len).sum();
        // one transaction alone may be rolled back, or find no rows
        assert!(
            changed > 0 || transactions == 1,
            "seed {seed}: a batch changed nothing"
        );
        changes += changed;
        rows += harness
            .checkpoint_with(&batch.sql, kill)
            .unwrap_or_else(|failed| panic!("{failed}"));
        // the end compares them too
        if with_kills && checkpoint % 4 == 0 && checkpoint < checkpoints {
            let compared = harness.compare_mirrors();
            mirrored += compared
                .unwrap_or_else(|failure| panic!("after checkpoint {checkpoint}: {failure}"));
        }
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
    let counted = [name, &name_b].map(|table| left_out(server, table));
    let counted = LeftOut {
        same_key: counted.iter().map(|count| count.same_key).sum(),
        new_key: counted.iter().map(|count| count.new_key).sum(),
    };
    assert!(
        counted.same_key > 0 && counted.new_key > 0,
        "seed {seed}: too few updates left out a large value: {counted:?}"
    );
    assert_eq!(
        counted, leaves_out,
        "seed {seed}: the workload's account of what is left out is wrong"
    );
    moved += &format!(
        "a large value left out {} times and {} times with a new key, ",
        counted.same_key, counted.new_key
    );
    mirrored += harness.stop();
    eprintln!(
        "seed {seed}: {checkpoints} checkpoints, {} transactions, {changes} changes, {moved}{rows} rows compared and {mirrored} of the mirrors, {}, in {:.2?}",
        checkpoints * transactions,
        count_kills(&kills),
        started.elapsed()
    );
}

// Each of these has two runs of ten checkpoints, side by side. One of twenty decided how long
// all the tests here take.

#[test]
fn a_whole_table_copy_passes() {
    a_whole_copy_passes("whole", Identity::Default, 10, 30, false, true);
}

#[test]
fn another_whole_table_copy_passes() {
    a_whole_copy_passes("whole_too", Identity::Default, 10, 30, false, true);
}

#[test]
fn a_whole_table_copy_passes_with_truncates() {
    a_whole_copy_passes("whole_truncates", Identity::Default, 10, 30, true, true);
}

#[test]
fn another_whole_table_copy_passes_with_truncates() {
    a_whole_copy_passes("whole_truncates_too", Identity::Default, 10, 30, true, true);
}

#[test]
fn a_whole_table_copy_passes_after_every_transaction() {
    a_whole_copy_passes("whole_each", Identity::Default, 40, 1, false, false);
}

/// No old row is looked up for a large value here: each change brings its own.
#[test]
fn a_whole_table_copy_passes_with_full() {
    a_whole_copy_passes("whole_full", Identity::Full, 5, 30, false, true);
}

#[test]
fn a_whole_table_copy_passes_with_an_index() {
    a_whole_copy_passes("whole_index", Identity::Index, 5, 30, false, true);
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

/// Every way in which a mirror can be wrong, one after the other in one row of the second
/// table's.
#[test]
fn a_failure_names_the_mirror_that_differs() {
    let name = "mirror_differs";
    let table = format!("{name}_b");
    let (mut rng, seed) = Rng::from_env();
    let server = PgServer::shared();
    let (mut workload, _slot, mut harness) = harness(name, &mut rng, seed, 1);
    let batch = workload.batch(&mut rng, 5, false);
    harness
        .checkpoint(&batch.sql)
        .unwrap_or_else(|failed| panic!("{failed}"));
    harness.end_run();
    let compared = harness.compare_saved();
    let rows = compared.unwrap_or_else(|failure| panic!("{failure}"));
    let marker = 1;
    assert_eq!(
        rows,
        workload.ids(0).len() + workload.ids(1).len() + marker,
        "seed {seed}"
    );

    // the models read all columns but `stamp`
    let source = source_rows(server, &table, "id, n, s, amount, flag");
    let is_full = |row: &&Vec<Option<String>>| {
        row.iter()
            .all(|value| value.as_ref().is_some_and(|value| !value.is_empty()))
    };
    let known = source.values().find(is_full).expect("a row of values");
    let there: i64 = known[0].as_ref().unwrap().parse().unwrap();
    let mut ids = 1..=IDS;
    let absent = ids.find(|id| !workload.ids(1).contains(id)).unwrap();

    let shapes = mirrored_tables(&harness.fixture);
    let recorded = format!("public.{table}");
    let shape = shapes.iter().find(|s| s.table.recorded() == recorded);
    let form = RowForm::new(&shape.unwrap().columns);
    let state = harness.fixture.path("state");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    // Writes `row` for the row `id` of the mirror, or deletes it, and gives what was there.
    let put = |id: i64, row: Option<Bytes>| {
        let mut state = open_state(&state).unwrap();
        let mut tables = state.saved().tables.iter();
        let place = tables.position(|table| table.table == recorded).unwrap();
        let key = state.mirrors().key(place, &RowKey(vec![KeyValue::Int(id)]));
        let before = runtime.block_on(state.mirrors().rows(std::slice::from_ref(&key)));
        match row {
            Some(row) => state.mirrors_mut().put(key, row),
            None => state.mirrors_mut().delete(key),
        }
        let position = state.saved().position;
        runtime.block_on(state.save(position, Vec::new())).unwrap();
        before.unwrap().remove(0)
    };
    let right = put(there, None).expect("the mirror has the row");
    let with = |column: usize, value: ValueRef<'_>| {
        let mut values = form.read(&right).unwrap();
        values[column] = value;
        Some(Bytes::from(form.write(&values)))
    };
    let shown = |column: usize, value: Option<&str>| {
        let mut row = known.clone();
        row[column] = value.map(str::to_string);
        vec![row]
    };
    // the row whose id it is, what the mirror gets for it, and what a failure then shows
    let faults = [
        ("a missing row", there, None, vec![]),
        (
            "a row too many",
            absent,
            with(0, ValueRef::Int(absent)),
            shown(0, Some(&absent.to_string())),
        ),
        (
            "a wrong value",
            there,
            with(2, ValueRef::Text("wrong")),
            shown(2, Some("wrong")),
        ),
        (
            "a NULL for a value",
            there,
            with(2, ValueRef::Null),
            shown(2, None),
        ),
        (
            "an empty text for a value",
            there,
            with(2, ValueRef::Text("")),
            shown(2, Some("")),
        ),
    ];
    for (fault, id, row, copy) in faults {
        put(there, Some(right.clone()));
        put(id, row);
        let failure = harness.compare_saved().unwrap_err();
        put(id, None);
        let Failure::MirrorDiffers {
            table, differences, ..
        } = &failure
        else {
            panic!("{fault}: {failure}")
        };
        assert_eq!(table, &recorded, "{fault}: {failure}");
        let source: Vec<Vec<Option<String>>> = match id == there {
            true => vec![known.clone()],
            false => vec![],
        };
        assert_eq!(
            differences.rows,
            [Difference {
                key: vec![Some(id.to_string())],
                copy,
                source,
            }],
            "{fault}: {failure}"
        );
        let text = failure.to_string();
        let start = format!(
            "seed {seed}: the mirror of {recorded}: 1 row differs\n  id {id}: the mirror has "
        );
        let end = format!("\nrepeat with SLIP_STREAM_TEST_SEED={seed}");
        assert!(text.starts_with(&start) && text.ends_with(&end), "{text}");
    }
    // under another key, a row that is right by itself: no change would find it
    let misplaced = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        put(absent, Some(right.clone()));
        harness.compare_saved()
    }));
    assert!(misplaced.is_err(), "{misplaced:?}");
    put(absent, None);

    put(there, Some(right.clone()));
    let compared = harness.compare_saved();
    assert_eq!(compared.unwrap_or_else(|failure| panic!("{failure}")), rows);
}
