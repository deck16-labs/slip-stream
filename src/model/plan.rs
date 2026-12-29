//! What a run copies: the checked models, the source tables they read, how both
//! compare with what the state has of them, and the copies they give.

use std::collections::BTreeSet;
use std::path::PathBuf;
use std::sync::Arc;

use super::Model;
use super::check::check_models;
use super::expr::{Expr, kind_name};
use crate::change::ColumnSpec;
use crate::config::TableName;
use crate::dest::{CopyField, CopyShape};
use crate::source::TableShape;
use crate::types::TypeTree;
use crate::value::text::CaseMap;
use serde_json::Value;

/// The collation of a text column.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Collation {
    /// Tells collations of one source apart.
    pub id: u32,
    pub is_default: bool,
    pub deterministic: bool,
}

/// What a collation decides, as far as it can be followed exactly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollationRules {
    /// `Collation::id`.
    pub id: u32,
    /// What a message calls it.
    pub name: String,
    /// Whether it orders texts by their bytes.
    pub byte_order: bool,
    /// What `lower` and `upper` do under it, if that is known.
    pub case: Option<Arc<CaseMap>>,
}

impl CollationRules {
    /// The collation `C`, which every Postgres has.
    pub fn c() -> CollationRules {
        CollationRules {
            id: 950,
            name: "C".into(),
            byte_order: true,
            case: Some(Arc::new(CaseMap::ascii())),
        }
    }
}

/// What a model may do with a column besides selecting it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Uses {
    /// Everything that its kind allows.
    All,
    /// The same, for a text or a `char(n)`.
    Text(Collation),
    NullTest,
    /// For composite types, whose text does not show whether they are NULL.
    Nothing,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceColumn {
    /// An id its source never gives to another column of the table, so that a
    /// column can be told from one that took its name. For Postgres, `attnum`.
    pub id: i64,
    /// Its declared type is `spec.source_type`.
    pub spec: ColumnSpec,
    pub uses: Uses,
    /// Whether the text it travels as is what a cast to `text` gives, whatever the
    /// server's settings are. Only asked of a column without a kind of its own.
    pub casts_to_text: bool,
    /// What its type is made of, when it is one of the source's own.
    pub own_type: Option<Arc<TypeTree>>,
    /// Why no model can read it: the rest of a sentence that starts with its name.
    pub unreadable: Option<String>,
}

impl SourceColumn {
    /// Its type as its source writes it.
    pub(super) fn declared(&self) -> &str {
        type_name(&self.spec)
    }
}

/// A column's type as its source writes it, or else what its kind is called.
fn type_name(column: &ColumnSpec) -> &str {
    match &column.source_type {
        Some(source) => &source.name,
        None => kind_name(column.kind),
    }
}

/// A table the source has, with every column it has, in table order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SourceTable {
    /// An id its source never gives to another table. For Postgres, the oid.
    pub id: i64,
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
    /// Those of the tables' columns, and the database's own.
    pub collations: Vec<CollationRules>,
    /// The encoding of the database's texts, as Postgres names it.
    pub encoding: String,
}

/// An output column of a model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Output {
    /// Its `source_type` is its column's, or `None` when it is computed.
    pub spec: ColumnSpec,
    pub expr: Expr,
    /// What its type is made of, when it is one of the source's own.
    pub own_type: Option<Arc<TypeTree>>,
    /// `SourceColumn::casts_to_text` of the column it is.
    pub casts_to_text: bool,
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

    /// What a destination is told: the copy of each model, in the models' order.
    pub fn copies(&self) -> Vec<CopyShape> {
        let column = |output: &Output| CopyField {
            spec: output.spec.clone(),
            own_type: output.own_type.clone(),
            type_name: type_name(&output.spec).to_string(),
        };
        let copy = |model: &CheckedModel| CopyShape {
            name: model.name.clone(),
            columns: model.outputs.iter().map(column).collect(),
            key: model.key.clone(),
        };
        self.models.iter().map(copy).collect()
    }

    pub fn recorded_models(&self) -> Vec<RecordedModel> {
        self.models
            .iter()
            .map(|model| RecordedModel {
                name: model.name.clone(),
                table: model.table.recorded(),
                sql: model.sql.clone(),
            })
            .collect()
    }

    pub fn recorded_tables(&self) -> Vec<RecordedTable> {
        self.tables
            .iter()
            .map(|shape| {
                let mut tables = self.catalog.tables.iter();
                let source = tables
                    .find(|table| table.name == shape.table)
                    .expect("a plan's table is in its catalog");
                let read = source
                    .columns
                    .iter()
                    .filter(|column| shape.columns.iter().any(|c| c.name == column.spec.name));
                RecordedTable {
                    table: shape.table.recorded(),
                    id: source.id,
                    key: shape.key_names(),
                    columns: read
                        .map(|column| RecordedColumn {
                            name: column.spec.name.clone(),
                            source_type: column.declared().to_string(),
                            id: column.id,
                        })
                        .collect(),
                }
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
            let difference = match recorded.iter().find(|r| r.table == now.table) {
                Some(before) => difference(before, &now),
                None => Some("the copies have no record of it".to_string()),
            };
            if let Some(difference) = difference {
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

/// The first difference between a table as it was recorded and as it is.
fn difference(before: &RecordedTable, now: &RecordedTable) -> Option<String> {
    if before.id != now.id {
        return Some("it was dropped and created again".to_string());
    }
    if before.key != now.key {
        return Some(format!(
            "its key was ({}) and is now ({})",
            before.key.join(", "),
            now.key.join(", ")
        ));
    }
    for was in &before.columns {
        match now.column(&was.name) {
            None => return Some(format!("column `{}` is gone", was.name)),
            Some(is) if is.source_type != was.source_type => {
                return Some(format!(
                    "column `{}` was {} and is now {}",
                    was.name, was.source_type, is.source_type
                ));
            }
            Some(_) => {}
        }
    }
    let mut columns = now.columns.iter();
    if let Some(new) = columns.find(|column| before.column(&column.name).is_none()) {
        return Some(format!(
            "the models now read column `{}`, which is new",
            new.name
        ));
    }
    // The same names and types, and still not the same columns: one was dropped
    // and another renamed to its name, or two swapped names. The copies hold the
    // values of what had the name before.
    let mut columns = before.columns.iter();
    let replaced = columns.find(|was| now.column(&was.name).is_some_and(|is| is.id != was.id));
    replaced.map(|was| {
        format!(
            "column `{}` was replaced by another column of that name",
            was.name
        )
    })
}

/// A model as the state records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedModel {
    pub name: String,
    /// The table's name, as `TableName::recorded` writes it, so that no
    /// two tables share one.
    pub table: String,
    pub sql: String,
}

/// A source table as the state records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedTable {
    /// The table's name, as `TableName::recorded` writes it.
    pub table: String,
    /// `SourceTable::id`.
    pub id: i64,
    pub key: Vec<String>,
    /// The columns the models read and the key's, in table order.
    pub columns: Vec<RecordedColumn>,
}

impl RecordedTable {
    fn column(&self, name: &str) -> Option<&RecordedColumn> {
        self.columns.iter().find(|column| column.name == name)
    }
}

/// A column of a source table as the state records it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordedColumn {
    pub name: String,
    /// Its declared type, as its source writes it.
    pub source_type: String,
    /// `SourceColumn::id`.
    pub id: i64,
}

/// A table's columns as the state records them, in this form:
/// `[{"name":"id","type":"bigint","id":1}]`.
pub fn columns_to_json(columns: &[RecordedColumn]) -> String {
    // Written by hand to keep the members in this order.
    let columns: Vec<String> = columns
        .iter()
        .map(|column| {
            format!(
                "{{\"name\":{},\"type\":{},\"id\":{}}}",
                Value::from(column.name.as_str()),
                Value::from(column.source_type.as_str()),
                column.id
            )
        })
        .collect();
    format!("[{}]", columns.join(","))
}

/// Reads `columns_to_json`'s form.
pub fn columns_from_json(value: &Value) -> Option<Vec<RecordedColumn>> {
    let column = |value: &Value| {
        Some(RecordedColumn {
            name: value.get("name")?.as_str()?.to_string(),
            source_type: value.get("type")?.as_str()?.to_string(),
            id: value.get("id")?.as_i64()?,
        })
    };
    value.as_array()?.iter().map(column).collect()
}

/// A table's key as the state records it: `["id"]`.
pub fn key_from_json(value: &Value) -> Option<Vec<String>> {
    let name = |value: &Value| Some(value.as_str()?.to_string());
    value.as_array()?.iter().map(name).collect()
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
    use crate::types::TypeName;

    /// The plan of `models`, each a name and its SQL, over `tables` in database
    /// `app`, for the tests of what runs one.
    pub(crate) fn plan_over(tables: Vec<TableShape>, models: &[(&str, &str)]) -> Arc<Plan> {
        let tables = (1..).zip(tables).map(|(id, shape)| SourceTable {
            id,
            key: shape.key_names(),
            name: shape.table,
            columns: (1..)
                .zip(shape.columns)
                .map(|(id, spec)| SourceColumn {
                    id,
                    uses: match spec.kind {
                        ValueKind::Text => Uses::NullTest,
                        _ => Uses::All,
                    },
                    spec,
                    casts_to_text: false,
                    own_type: None,
                    unreadable: None,
                })
                .collect(),
        });
        let catalog = Catalog {
            database: "app".into(),
            tables: tables.collect(),
            missing: Vec::new(),
            collations: Vec::new(),
            encoding: "UTF8".into(),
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
    fn copies_have_names_columns_types_and_keys() {
        let mood = Arc::new(TypeTree::Enum(
            TypeName {
                schema: "public".into(),
                name: "order_state".into(),
            },
            vec!["new".into(), "paid".into()],
        ));
        let mut catalog = catalog();
        let orders = &mut catalog.tables[0];
        orders.key = vec!["code".into(), "id".into()];
        let phase = orders.columns.iter_mut().find(|c| c.spec.name == "phase");
        phase.unwrap().own_type = Some(mood.clone());
        let plan = plan_in(
            catalog,
            &[
                (
                    "b",
                    "select id as k, phase, quantity * 2 as doubled, code from orders",
                ),
                ("a", "select id from customers where email is not null"),
            ],
        );
        let copies = plan.copies();

        // One for each model, in the models' order, so that an index means the same.
        let names: Vec<&str> = copies.iter().map(|copy| copy.name.as_str()).collect();
        assert_eq!(names, ["a", "b"]);
        // Of a filter's column there is no trace.
        assert_eq!(copies[0].columns.len(), 1);
        assert_eq!(copies[0].key, [0]);

        let b = &copies[1];
        let columns: Vec<(&str, ValueKind, &str)> = b
            .columns
            .iter()
            .map(|c| (c.spec.name.as_str(), c.spec.kind, c.type_name.as_str()))
            .collect();
        assert_eq!(
            columns,
            [
                ("k", ValueKind::Int64, "bigint"),
                ("phase", ValueKind::Enum, "order_state"),
                // computed, so the source has no name for it
                ("doubled", ValueKind::Int32, "integer"),
                ("code", ValueKind::Text, "character varying(10)"),
            ]
        );
        assert_eq!(b.key, [3, 0]);
        let own: Vec<_> = b.columns.iter().map(|c| c.own_type.as_ref()).collect();
        assert_eq!(own, [None, Some(&mood), None, None]);
    }

    fn recorded(name: &str, source_type: &str, id: i64) -> RecordedColumn {
        RecordedColumn {
            name: name.into(),
            source_type: source_type.into(),
            id,
        }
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
                    id: 502,
                    key: vec!["id".into()],
                    columns: vec![recorded("id", "bigint", 1)],
                },
                RecordedTable {
                    table: "public.orders".into(),
                    id: 501,
                    key: vec!["id".into()],
                    columns: vec![
                        recorded("id", "bigint", 1),
                        recorded("code", "character varying(10)", 8),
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

    /// How a table that was as `change` makes it differs from what it is.
    fn told(plan: &Plan, change: impl Fn(&mut RecordedTable)) -> TableChanged {
        let mut recorded = plan.recorded_tables();
        let orders = recorded.last_mut().unwrap();
        assert_eq!(orders.table, table_name("orders").to_string());
        change(orders);
        plan.compare_tables(&recorded).unwrap_err()
    }

    /// Its models read `id`, `status`, and `quantity` of orders.
    fn plan_of_two() -> Plan {
        plan(&[
            ("c", "select id from customers"),
            ("o", "select id, status from orders where quantity > 0"),
        ])
    }

    #[test]
    fn each_table_difference_is_told() {
        let plan = plan_of_two();
        let changed = told(&plan, |table| {
            table.columns[2].source_type = "bigint".into();
        });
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
        let changed = told(&plan, |table| {
            table.key = vec!["id".into(), "region".into()];
        });
        assert_eq!(
            changed.difference,
            "its key was (id, region) and is now (id)"
        );
        let changed = told(&plan, |table| {
            table.columns.push(recorded("note", "text", 20));
        });
        assert_eq!(changed.difference, "column `note` is gone");
        let changed = told(&plan, |table| {
            table.columns.remove(1);
        });
        assert_eq!(
            changed.difference,
            "the models now read column `status`, which is new"
        );
        let changed = told(&plan, |table| table.id = 77);
        assert_eq!(changed.difference, "it was dropped and created again");
        let changed = told(&plan, |table| table.columns[1].id = 77);
        assert_eq!(
            changed.difference,
            "column `status` was replaced by another column of that name"
        );
    }

    /// Another table differs in every way, and another column in its type.
    #[test]
    fn the_difference_that_says_most_is_told_first() {
        let plan = plan_of_two();
        let changed = told(&plan, |table| {
            table.id = 77;
            table.key = vec!["region".into()];
            table.columns = vec![recorded("region", "text", 1)];
        });
        assert_eq!(changed.difference, "it was dropped and created again");
        let changed = told(&plan, |table| {
            table.columns[1].id = 77;
            table.columns[2].source_type = "bigint".into();
        });
        assert_eq!(
            changed.difference,
            "column `quantity` was bigint and is now integer"
        );
    }

    /// Two columns swap their names. Their types may be alike, and then only
    /// the ids tell.
    #[test]
    fn columns_that_swapped_names_were_replaced() {
        let models = [("m", "select id, c1, c2 from orders")];
        let before = plan(&models);
        let mut catalog = catalog();
        let columns = &mut catalog.tables[0].columns;
        (columns[10].spec.name, columns[11].spec.name) = ("c2".into(), "c1".into());
        let now = plan_in(catalog, &models);
        assert_eq!(now.compare_models(&before.recorded_models()), Ok(()));
        let changed = now.compare_tables(&before.recorded_tables()).unwrap_err();
        assert_eq!(
            changed.to_string(),
            "public.orders changed on the source since the copies were made: column `c1` was \
             replaced by another column of that name"
        );
    }

    /// A common migration: a new column is filled, the old one is dropped, and
    /// the new one takes its name. A model that names its columns reads one of
    /// the same name, type, and place among them.
    #[test]
    fn a_column_dropped_for_one_that_took_its_name_was_replaced() {
        let models = [("m", "select id, email from customers")];
        let before = plan(&models);
        let mut catalog = catalog();
        catalog.tables[1].columns[1].id = 3;
        let now = plan_in(catalog, &models);
        let changed = now.compare_tables(&before.recorded_tables()).unwrap_err();
        assert_eq!(
            changed.difference,
            "column `email` was replaced by another column of that name"
        );
        // Nothing reads the column: it may change.
        let models = [("m", "select id from customers")];
        let (before, now) = (plan(&models), plan_in(now.catalog, &models));
        assert_eq!(now.compare_tables(&before.recorded_tables()), Ok(()));
    }

    #[test]
    fn columns_are_recorded_with_their_types_and_ids() {
        let columns = [
            recorded("id", "bigint", 1),
            recorded("Mixed \"Case\"", "character varying(10)", 7),
        ];
        let json = columns_to_json(&columns);
        assert_eq!(
            json,
            r#"[{"name":"id","type":"bigint","id":1},{"name":"Mixed \"Case\"","type":"character varying(10)","id":7}]"#
        );
        let read = |text: &str| columns_from_json(&serde_json::from_str(text).unwrap());
        assert_eq!(read(&json).unwrap(), columns);
        assert_eq!(read(r#"[{"name":"id","type":"bigint"}]"#), None);
        assert_eq!(read("{}"), None);
    }

    #[test]
    fn a_table_without_a_record_is_a_change() {
        let plan = plan_of_two();
        let mut recorded = plan.recorded_tables();
        recorded.remove(1);
        assert_eq!(
            plan.compare_tables(&recorded),
            Err(TableChanged {
                table: "public.orders".into(),
                difference: "the copies have no record of it".into(),
            })
        );
    }

    /// Without their quotes, `"a.b".c` and `a."b.c"` would share a name.
    #[test]
    fn tables_are_recorded_by_their_names_as_sql_writes_them() {
        let mut catalog = catalog();
        for (table, (schema, name)) in catalog.tables.iter_mut().zip([("a.b", "c"), ("a", "b.c")]) {
            table.name = TableName {
                schema: schema.into(),
                name: name.into(),
            };
        }
        let plan = plan_in(
            catalog,
            &[
                ("x", "select id from \"a.b\".c"),
                ("y", "select id from a.\"b.c\""),
            ],
        );
        let models: Vec<String> = plan
            .recorded_models()
            .into_iter()
            .map(|m| m.table)
            .collect();
        assert_eq!(models, ["\"a.b\".c", "a.\"b.c\""]);
        let mut recorded = plan.recorded_tables();
        let tables: Vec<&str> = recorded.iter().map(|t| t.table.as_str()).collect();
        assert_eq!(tables, ["a.\"b.c\"", "\"a.b\".c"]);
        assert_eq!(plan.compare_tables(&recorded), Ok(()));
        // Each is compared with its own record.
        recorded[1].id = 77;
        let changed = plan.compare_tables(&recorded).unwrap_err();
        assert_eq!(changed.table, "\"a.b\".c");
    }
}
