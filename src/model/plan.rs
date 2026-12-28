//! What a run copies: the checked models, the source tables they read, and how
//! both compare with what a destination recorded.

use std::collections::BTreeSet;
use std::path::PathBuf;

use super::Model;
use super::check::check_models;
use super::expr::{Expr, kind_name};
use crate::change::ColumnSpec;
use crate::config::TableName;
use crate::source::TableShape;

/// The collation of a text column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Collation {
    /// Tells collations of one source apart.
    pub id: u32,
    pub is_default: bool,
    pub deterministic: bool,
}

/// What a model may do with a column besides selecting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Uses {
    All,
    /// Equality, and being the result of a `CASE`.
    Text(Collation),
    NullTest,
    /// For composite types, whose text does not show whether they are NULL.
    Nothing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceColumn {
    /// Its declared type is `spec.source_type`.
    pub spec: ColumnSpec,
    pub uses: Uses,
    /// Why no model can read it: the rest of a sentence that starts with its name.
    pub unreadable: Option<String>,
}

impl SourceColumn {
    pub(super) fn declared(&self) -> &str {
        declared(&self.spec)
    }
}

/// A table the source has, with every column it has, in table order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceTable {
    pub name: TableName,
    pub columns: Vec<SourceColumn>,
    /// The key's column names, in key order.
    pub key: Vec<String>,
}

/// A table some model names and the source does not have.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MissingTable {
    pub name: TableName,
    /// A table it has whose name is close.
    pub near: Option<String>,
}

/// The tables the models name, as the source has them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Catalog {
    pub database: String,
    pub tables: Vec<SourceTable>,
    pub missing: Vec<MissingTable>,
}

/// An output column of a model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    /// Its `source_type` is its column's, or `None` when it is computed.
    pub spec: ColumnSpec,
    pub expr: Expr,
    /// The line that names it.
    pub line: usize,
}

/// A model whose names and types hold on the source, as expressions over its
/// table's columns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckedModel {
    pub name: String,
    pub path: PathBuf,
    pub sql: String,
    pub table: TableName,
    pub outputs: Vec<Output>,
    /// A row must pass them all: every `WHERE` that is used, the innermost
    /// first, each split as `eval::conditions` does.
    pub conditions: Vec<Expr>,
    /// Indices into `outputs`, in key order.
    pub key: Vec<usize>,
}

impl CheckedModel {
    /// Same table, output names and expressions, and conditions.
    pub fn same_meaning(&self, other: &CheckedModel) -> bool {
        self.table == other.table
            && self.outputs.len() == other.outputs.len()
            && self
                .outputs
                .iter()
                .zip(&other.outputs)
                .all(|(a, b)| a.spec.name == b.spec.name && a.expr == b.expr)
            && self.conditions == other.conditions
    }

    /// The columns of the table that its outputs and conditions read.
    pub(super) fn columns(&self) -> BTreeSet<&str> {
        let outputs = self.outputs.iter().map(|output| &output.expr);
        outputs
            .chain(&self.conditions)
            .flat_map(Expr::columns)
            .collect()
    }
}

/// What a run copies.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    /// In name order.
    pub models: Vec<CheckedModel>,
    /// In name order, each with the columns its models read and its key, in
    /// table order.
    pub tables: Vec<TableShape>,
    catalog: Catalog,
}

impl Plan {
    /// `models` must have been checked against `catalog`.
    pub fn new(mut models: Vec<CheckedModel>, catalog: Catalog) -> Plan {
        models.sort_by(|a, b| a.name.cmp(&b.name));
        let mut tables: Vec<TableShape> = catalog
            .tables
            .iter()
            .filter(|table| models.iter().any(|model| model.table == table.name))
            .map(|table| shape(table, &models))
            .collect();
        tables.sort_by(|a, b| {
            (&a.table.schema, &a.table.name).cmp(&(&b.table.schema, &b.table.name))
        });
        Plan {
            models,
            tables,
            catalog,
        }
    }

    /// The index of the table a model reads.
    pub fn table_of(&self, model: usize) -> usize {
        let name = &self.models[model].table;
        self.tables
            .iter()
            .position(|table| table.table == *name)
            .expect("a checked model's table is in the catalog")
    }

    /// The indices of the models that read a table.
    pub fn models_of(&self, table: usize) -> Vec<usize> {
        let name = &self.tables[table].table;
        (0..self.models.len())
            .filter(|&model| self.models[model].table == *name)
            .collect()
    }

    pub fn recorded_models(&self) -> Vec<RecordedModel> {
        self.models
            .iter()
            .map(|model| RecordedModel {
                name: model.name.clone(),
                table: model.table.to_string(),
                sql: model.sql.clone(),
            })
            .collect()
    }

    pub fn recorded_tables(&self) -> Vec<RecordedTable> {
        self.tables
            .iter()
            .map(|shape| RecordedTable {
                table: shape.table.to_string(),
                key: shape.key_names(),
                columns: shape
                    .columns
                    .iter()
                    .map(|spec| (spec.name.clone(), declared(spec).to_string()))
                    .collect(),
            })
            .collect()
    }

    /// Whether the plan's models are the recorded ones. A model with another
    /// text is the same if it means the same, as this version reads both.
    pub fn compare_models(&self, recorded: &[RecordedModel]) -> Result<(), ModelsChanged> {
        let mut changed = ModelsChanged::default();
        for model in &self.models {
            match recorded.iter().find(|r| r.name == model.name) {
                None => changed.added.push(model.name.clone()),
                Some(recorded) if !self.is_unchanged(model, recorded) => {
                    changed.edited.push(model.name.clone());
                }
                Some(_) => {}
            }
        }
        changed.removed = recorded
            .iter()
            .filter(|r| self.models.iter().all(|model| model.name != r.name))
            .map(|r| r.name.clone())
            .collect();
        changed.removed.sort();
        if changed == ModelsChanged::default() {
            Ok(())
        } else {
            Err(changed)
        }
    }

    fn is_unchanged(&self, model: &CheckedModel, recorded: &RecordedModel) -> bool {
        if recorded.sql == model.sql {
            return true;
        }
        let Ok(parsed) = Model::parse(&recorded.name, &model.path, &recorded.sql) else {
            return false;
        };
        let (checked, _) = check_models(&[parsed], &self.catalog);
        checked.iter().any(|recorded| recorded.same_meaning(model))
    }

    /// Whether the tables are as recorded, for models that `compare_models`
    /// found to be the recorded ones: those read the same tables.
    pub fn compare_tables(&self, recorded: &[RecordedTable]) -> Result<(), TableChanged> {
        for now in self.recorded_tables() {
            let Some(before) = recorded.iter().find(|r| r.table == now.table) else {
                continue;
            };
            if let Some(difference) = difference(before, &now) {
                return Err(TableChanged {
                    table: now.table,
                    difference,
                });
            }
        }
        Ok(())
    }
}

/// `table` as its models read it.
fn shape(table: &SourceTable, models: &[CheckedModel]) -> TableShape {
    let mut read: BTreeSet<&str> = models
        .iter()
        .filter(|model| model.table == table.name)
        .flat_map(CheckedModel::columns)
        .collect();
    read.extend(table.key.iter().map(String::as_str));
    let columns: Vec<ColumnSpec> = table
        .columns
        .iter()
        .filter(|column| read.contains(column.spec.name.as_str()))
        .map(|column| column.spec.clone())
        .collect();
    let key = table
        .key
        .iter()
        .filter_map(|name| columns.iter().position(|column| column.name == *name))
        .collect();
    TableShape {
        table: table.name.clone(),
        columns,
        key,
    }
}

/// A column's type as its source writes it.
fn declared(spec: &ColumnSpec) -> &str {
    match &spec.source_type {
        Some(source) => &source.name,
        None => kind_name(spec.kind),
    }
}

/// The first difference between a table as it was recorded and as it is.
fn difference(before: &RecordedTable, now: &RecordedTable) -> Option<String> {
    if before.key != now.key {
        return Some(format!(
            "its key was ({}) and is now ({})",
            before.key.join(", "),
            now.key.join(", ")
        ));
    }
    for (name, was) in &before.columns {
        match now.columns.iter().find(|(column, _)| column == name) {
            None => return Some(format!("column `{name}` is gone")),
            Some((_, is)) if is != was => {
                return Some(format!("column `{name}` was {was} and is now {is}"));
            }
            Some(_) => {}
        }
    }
    let new = now
        .columns
        .iter()
        .find(|(name, _)| before.columns.iter().all(|(column, _)| column != name));
    if let Some((name, _)) = new {
        return Some(format!("the models now read column `{name}`, which is new"));
    }
    // The same names and types, so only their order can differ. Postgres never
    // reorders columns: two have swapped names, or one was dropped and added
    // again, and the copy holds what they were.
    let names = |table: &RecordedTable| -> String {
        let names: Vec<&str> = table.columns.iter().map(|(name, _)| &**name).collect();
        names.join(", ")
    };
    (before.columns != now.columns).then(|| {
        format!(
            "its columns were ({}) and are now ({})",
            names(before),
            names(now)
        )
    })
}

/// A model as a destination records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedModel {
    pub name: String,
    pub table: String,
    pub sql: String,
}

/// A source table as a destination records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedTable {
    pub table: String,
    pub key: Vec<String>,
    /// The name and declared type of each column the models read, in table order.
    pub columns: Vec<(String, String)>,
}

/// How the models differ from the recorded ones, each list in name order.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ModelsChanged {
    pub edited: Vec<String>,
    pub added: Vec<String>,
    pub removed: Vec<String>,
}

impl std::fmt::Display for ModelsChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        for (what, names) in [
            ("edited", &self.edited),
            ("added", &self.added),
            ("removed", &self.removed),
        ] {
            if !names.is_empty() {
                write!(f, "\n  {what}: {}", names.join(", "))?;
            }
        }
        Ok(())
    }
}

/// The first difference between a source table and what was recorded of it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TableChanged {
    pub table: String,
    pub difference: String,
}

impl std::fmt::Display for TableChanged {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} changed on the source since the copies were made: {}",
            self.table, self.difference
        )
    }
}

#[cfg(test)]
pub(super) mod tests {
    use std::path::Path;
    use std::sync::Arc;

    use super::super::check::tests::{catalog, column, table_name};
    use super::*;
    use crate::change::ValueKind;

    /// The plan of `models`, each a name and its SQL, over `tables` in database
    /// `app`, for the tests of what runs one.
    pub(crate) fn plan_over(tables: Vec<TableShape>, models: &[(&str, &str)]) -> Arc<Plan> {
        let tables = tables.into_iter().map(|shape| SourceTable {
            key: shape.key_names(),
            name: shape.table,
            columns: shape
                .columns
                .into_iter()
                .map(|spec| SourceColumn {
                    uses: match spec.kind {
                        ValueKind::Text => Uses::NullTest,
                        _ => Uses::All,
                    },
                    spec,
                    unreadable: None,
                })
                .collect(),
        });
        let catalog = Catalog {
            database: "app".into(),
            tables: tables.collect(),
            missing: Vec::new(),
        };
        Arc::new(plan_in(catalog, models))
    }

    fn plan_in(catalog: Catalog, models: &[(&str, &str)]) -> Plan {
        let models: Vec<Model> = models
            .iter()
            .map(|(name, sql)| Model::parse(name, Path::new("m.sql"), sql).unwrap())
            .collect();
        let (models, problems) = check_models(&models, &catalog);
        assert_eq!(problems, []);
        Plan::new(models, catalog)
    }

    fn plan(models: &[(&str, &str)]) -> Plan {
        plan_in(catalog(), models)
    }

    fn columns(shape: &TableShape) -> Vec<&str> {
        shape.columns.iter().map(|c| c.name.as_str()).collect()
    }

    #[test]
    fn a_plan_carries_only_the_columns_read() {
        let plan = plan(&[(
            "m",
            "with s as (select * from orders) select id from s where quantity > 0",
        )]);
        assert_eq!(columns(&plan.tables[0]), ["id", "quantity"]);
        assert_eq!(plan.tables[0].key, [0]);

        // Also a column only an expression names, and the key always.
        let mut catalog = catalog();
        catalog.tables[0].key = vec!["quantity".into(), "id".into()];
        let plan = plan_in(
            catalog,
            &[
                (
                    "a",
                    "select id, quantity, case when flag then code end as x from orders",
                ),
                (
                    "b",
                    "select id as k, quantity as q from orders where status is null",
                ),
            ],
        );
        assert_eq!(plan.tables.len(), 1);
        assert_eq!(
            columns(&plan.tables[0]),
            ["id", "status", "quantity", "flag", "code"]
        );
        assert_eq!(plan.tables[0].key, [2, 0]);
        let id = &plan.tables[0].columns[0];
        assert_eq!(id.source_type.as_ref().unwrap().name, "bigint");
    }

    #[test]
    fn models_and_tables_are_in_name_order() {
        let mut catalog = catalog();
        let mut other = catalog.tables[1].clone();
        other.name.schema = "billing".into();
        catalog.tables.push(other);
        let plan = plan_in(
            catalog,
            &[
                ("c", "select id from orders"),
                ("b", "select id from billing.customers"),
                ("a", "select id from customers"),
                ("d", "select id from customers"),
            ],
        );
        let models: Vec<&str> = plan.models.iter().map(|m| m.name.as_str()).collect();
        assert_eq!(models, ["a", "b", "c", "d"]);
        let tables: Vec<String> = plan.tables.iter().map(|t| t.table.to_string()).collect();
        assert_eq!(
            tables,
            ["billing.customers", "public.customers", "public.orders"]
        );
        let table_of: Vec<usize> = (0..4).map(|model| plan.table_of(model)).collect();
        assert_eq!(table_of, [1, 0, 2, 1]);
        assert_eq!(plan.models_of(0), [1]);
        assert_eq!(plan.models_of(1), [0, 3]);
        assert_eq!(plan.models_of(2), [2]);
    }

    #[test]
    fn what_is_recorded_names_every_model_and_table() {
        let sql = "select id, code as c -- the code\nfrom orders";
        let plan = plan(&[("m", sql), ("c", "select id from customers")]);
        assert_eq!(
            plan.recorded_models(),
            [
                RecordedModel {
                    name: "c".into(),
                    table: "public.customers".into(),
                    sql: "select id from customers".into(),
                },
                RecordedModel {
                    name: "m".into(),
                    table: "public.orders".into(),
                    sql: sql.into(),
                },
            ]
        );
        assert_eq!(
            plan.recorded_tables(),
            [
                RecordedTable {
                    table: "public.customers".into(),
                    key: vec!["id".into()],
                    columns: vec![("id".into(), "bigint".into())],
                },
                RecordedTable {
                    table: "public.orders".into(),
                    key: vec!["id".into()],
                    columns: vec![
                        ("id".into(), "bigint".into()),
                        ("code".into(), "character varying(10)".into()),
                    ],
                },
            ]
        );
        assert_eq!(plan.compare_models(&plan.recorded_models()), Ok(()));
        assert_eq!(plan.compare_tables(&plan.recorded_tables()), Ok(()));
    }

    /// How the model `now` differs from a recorded model `was` of its name.
    fn edited(was: &str, now: &str) -> bool {
        let recorded = [RecordedModel {
            name: "m".into(),
            table: "public.orders".into(),
            sql: was.into(),
        }];
        match plan(&[("m", now)]).compare_models(&recorded) {
            Ok(()) => false,
            Err(changed) => {
                assert_eq!(changed.edited, ["m"]);
                assert_eq!((changed.added, changed.removed), (vec![], vec![]));
                true
            }
        }
    }

    #[test]
    fn comments_spacing_and_case_are_not_an_edit() {
        let now = "select id, quantity * 2 as doubled from orders where status = 'paid'";
        for was in [
            now,
            "SELECT Id, Quantity*2 AS Doubled\nFROM Orders -- the paid ones\nWHERE (status='paid');",
            "with s as (select * from public.orders o where o.status = 'paid')
             select s.id, quantity * 2 as doubled from s",
        ] {
            assert!(!edited(was, now), "{was}");
        }
    }

    #[test]
    fn a_changed_filter_is_an_edit() {
        let now = "select id, quantity * 2 as doubled from orders where status = 'paid'";
        for was in [
            "select id, quantity * 2 as doubled from orders where status = 'Paid'",
            "select id, quantity * 2 as doubled from orders",
            "select id, quantity * 2 as doubled from orders where status = 'paid' and flag",
            "select id, quantity * 3 as doubled from orders where status = 'paid'",
            "select id, quantity * 2 as twice from orders where status = 'paid'",
            "select quantity * 2 as doubled, id from orders where status = 'paid'",
            // It no longer parses, checks, or reads this table.
            "select id from orders limit 1",
            "select id, gone from orders",
            "select id from elsewhere",
        ] {
            assert!(edited(was, now), "{was}");
        }
        assert!(edited("select id from customers", "select id from orders"));
        // The declared types differ, so the copies would too.
        assert!(edited(
            "select id, code from orders",
            "select id, code::text as code from orders"
        ));
    }

    #[test]
    fn added_and_removed_models_are_named() {
        let recorded: Vec<RecordedModel> = ["z", "same", "gone", "edit", "edit_too"]
            .iter()
            .map(|name| RecordedModel {
                name: name.to_string(),
                table: "public.orders".into(),
                sql: "select id from orders".into(),
            })
            .collect();
        let plan = plan(&[
            ("new", "select id from orders"),
            ("same", "select id from orders"),
            ("edit_too", "select id, status from orders"),
            ("edit", "select id, flag from orders"),
        ]);
        let changed = plan.compare_models(&recorded).unwrap_err();
        assert_eq!(
            changed.to_string(),
            "\n  edited: edit, edit_too\n  added: new\n  removed: gone, z"
        );
        let changed = plan
            .compare_models(&plan.recorded_models()[..3])
            .unwrap_err();
        assert_eq!(changed.to_string(), "\n  added: same");
    }

    #[test]
    fn a_star_over_a_new_column_changes_the_table_not_the_model() {
        let models = [("m", "select * from customers")];
        let before = plan(&models);
        let mut catalog = catalog();
        catalog.tables[1]
            .columns
            .push(column("extra", ValueKind::Int32, "integer", Uses::All));
        let now = plan_in(catalog.clone(), &models);
        assert_eq!(now.models[0].outputs.len(), 3);
        assert_eq!(now.compare_models(&before.recorded_models()), Ok(()));
        let changed = now.compare_tables(&before.recorded_tables()).unwrap_err();
        assert_eq!(
            changed.to_string(),
            "public.customers changed on the source since the copies were made: the models now \
             read column `extra`, which is new"
        );
        // A model that names its columns does not read it.
        let models = [("m", "select id, email from customers")];
        let (before, now) = (plan(&models), plan_in(catalog, &models));
        assert_eq!(now.compare_tables(&before.recorded_tables()), Ok(()));
    }

    #[test]
    fn each_table_difference_is_told() {
        let plan = plan(&[
            ("c", "select id from customers"),
            ("o", "select id, status from orders where quantity > 0"),
        ]);
        let told = |change: &dyn Fn(&mut RecordedTable)| {
            let mut recorded = plan.recorded_tables();
            assert_eq!(recorded[1].table, table_name("orders").to_string());
            change(&mut recorded[1]);
            plan.compare_tables(&recorded).unwrap_err()
        };
        let changed = told(&|table| table.columns[2].1 = "bigint".into());
        assert_eq!(
            changed,
            TableChanged {
                table: "public.orders".into(),
                difference: "column `quantity` was bigint and is now integer".into(),
            }
        );
        assert_eq!(
            changed.to_string(),
            "public.orders changed on the source since the copies were made: column `quantity` \
             was bigint and is now integer"
        );
        let changed = told(&|table| table.key = vec!["id".into(), "region".into()]);
        assert_eq!(
            changed.difference,
            "its key was (id, region) and is now (id)"
        );
        let changed = told(&|table| table.columns.push(("note".into(), "text".into())));
        assert_eq!(changed.difference, "column `note` is gone");
        let changed = told(&|table| {
            table.columns.remove(1);
        });
        assert_eq!(
            changed.difference,
            "the models now read column `status`, which is new"
        );
        // Two columns that swapped their names by renames, or one dropped and
        // added again: Postgres has no other way to reorder them.
        let changed = told(&|table| table.columns.swap(1, 2));
        assert_eq!(
            changed.difference,
            "its columns were (id, quantity, status) and are now (id, status, quantity)"
        );
        // Another difference says more.
        let changed = told(&|table| {
            table.columns.swap(1, 2);
            table.columns[2].1 = "integer".into();
        });
        assert_eq!(
            changed.difference,
            "column `status` was integer and is now text"
        );
    }
}
