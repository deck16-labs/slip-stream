//! A source table's mirror, read from the state file as a table to compare.

use std::path::Path;

use slip_stream::change::{BATCH_ROWS, ChangeBatchBuilder, ColumnSpec, Op};
use slip_stream::config::TableName;
use slip_stream::fill::RowKey;
use slip_stream::row::RowForm;
use slip_stream::state::mirrors::Mirrors;
use slip_stream::written;

use super::compare::Table;
use super::stream::open_state;

/// A mirror in the state file at `path`, which no run has open, as `compare::read` gives a
/// table. `table` is the name the state has for it, and `columns` and `key` are its shape.
/// Panics on what is no row of it, and on one that is stored under another row's key.
pub fn read_mirror(path: &Path, table: &str, columns: &[ColumnSpec], key: &[usize]) -> Table {
    let dir = path.parent().expect("a state file is in a folder");
    let state = open_state(dir).expect("there is a state file");
    let tables = &state.saved().tables;
    let place = tables.iter().position(|recorded| recorded.table == table);
    let place = place.unwrap_or_else(|| panic!("the state has no mirror of {table}"));
    let named = columns.iter().map(|column| &column.name);
    assert!(
        named.eq(tables[place].columns.iter().map(|column| &column.name)),
        "the mirror of {table} has other columns"
    );

    let form = RowForm::new(columns);
    // only the values and their keys count, not whose they are
    let nameless = TableName {
        schema: String::new(),
        name: String::new(),
    };
    let mut builder = ChangeBatchBuilder::new(columns, key);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut rows = Vec::new();
    let mut after = None;
    loop {
        let page = state.mirrors().page(place, after.as_ref(), BATCH_ROWS);
        let page = runtime.block_on(page).unwrap();
        let Some((last, _)) = page.last() else {
            break;
        };
        for (_, row) in &page {
            let values = form.read(row);
            let values = values.unwrap_or_else(|| panic!("the mirror of {table} has a bad row"));
            builder.push(Op::Insert, &values);
        }
        let batch = builder.finish(&nameless);
        for (row, (name, _)) in page.iter().enumerate() {
            assert!(
                RowKey::of(&batch, key, row).to_bytes() == Mirrors::row_key(name),
                "the mirror of {table} has a row under another row's key"
            );
            let values = (0..columns.len()).map(|column| batch.value(column, row));
            let texts = values.map(|value| written::write(&value).map(|text| text.into_owned()));
            rows.push(texts.collect());
        }
        after = Some(last.clone());
    }
    Table {
        columns: columns.iter().map(|column| column.name.clone()).collect(),
        rows,
    }
}
