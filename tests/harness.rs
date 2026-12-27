//! The comparison harness: tests that it tells a wrong copy from a right one.

mod support;

use std::collections::BTreeSet;

use support::compare::{self, Table, compare};
use support::copy::source_rows;
use support::pg::PgServer;
use support::stream::Rng;
use support::workload::{Batch, COLUMNS, Change, Kind, Workload};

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
    let copy = table(
        &["a", "b"],
        &[&[Some("x,y"), Some("z")], &[Some("k"), None]],
    );
    let source = table(
        &["a", "b"],
        &[&[Some("x"), Some("y,z")], &[Some("k"), Some("")]],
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
        let mut workload = Workload::half_full(&mut rng, "t", IDS);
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
        changes: vec![
            vec![
                Insert(1),
                Update(2),
                Delete(3),
                Insert(4),
                Rekey { from: 5, to: 6 },
            ],
            vec![Delete(4), Update(6), Insert(7), Update(8), Update(8)],
            vec![Rekey { from: 9, to: 3 }, Delete(10)],
        ],
    };
    assert_eq!(batch.changed_once(Kind::Insert), [1, 7]);
    assert_eq!(batch.changed_once(Kind::Update), [2]);
    assert_eq!(batch.changed_once(Kind::Delete), [10]);
}

#[test]
fn the_workloads_account_matches_the_table() {
    let (mut rng, seed) = Rng::from_env();
    let server = PgServer::shared();
    let mut admin = server.admin();
    let mut workload = Workload::half_full(&mut rng, "account", IDS);
    admin.batch_execute(&workload.setup_sql()).unwrap();
    let before = source_rows(server, "account", COLUMNS);
    assert!(
        (1300..=1700).contains(&before.len()),
        "seed {seed}: {} rows",
        before.len()
    );

    let batch = workload.batch(&mut rng, 60, false);
    for sql in &batch.sql {
        admin.batch_execute(sql).unwrap();
    }
    let after = source_rows(server, "account", COLUMNS);
    let stamp = |row: &Vec<Option<String>>| row[5].clone().unwrap();
    for kind in [Kind::Insert, Kind::Update, Kind::Delete] {
        let ids = batch.changed_once(kind);
        assert!(
            !ids.is_empty(),
            "seed {seed}: no id changed once by {kind:?}"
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
                "seed {seed}: {kind:?} of id {id}: {old:?} became {new:?}"
            );
        }
    }
    let written: Vec<String> = after.values().map(stamp).filter(|s| s != "0").collect();
    let distinct: BTreeSet<&String> = written.iter().collect();
    assert_eq!(
        distinct.len(),
        written.len(),
        "seed {seed}: two rows share a stamp"
    );

    for sql in &workload.batch(&mut rng, 200, true).sql {
        admin.batch_execute(sql).unwrap();
    }
    let after = source_rows(server, "account", "id");
    let ids: BTreeSet<i64> = after.keys().map(|id| id.parse().unwrap()).collect();
    assert_eq!(&ids, workload.ids(), "seed {seed}");
}
