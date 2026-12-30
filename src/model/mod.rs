//! Models: the SQL files that say what the destination holds.

mod check;
mod compute;
mod eval;
mod expr;
mod parse;
mod plan;

use std::path::{Path, PathBuf};

use crate::config::TableName;

pub use check::check_models;
pub use eval::{Applied, Evaluator, Failure, FailureKind, Filtered, Place};
pub use expr::{Arith, Compare, Expr, Function};
pub use parse::Parsed;
pub use plan::{
    Catalog, CheckedModel, Collation, CollationRules, MissingTable, ModelsChanged, Output, Plan,
    RecordedColumn, RecordedModel, RecordedTable, SourceColumn, SourceTable, TableChanged, Uses,
    columns_from_json, columns_to_json, key_from_json,
};

#[cfg(test)]
pub(crate) use plan::tests::plan_over;

/// One model: a `.sql` file, parsed and found to hold nothing a model cannot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Model {
    pub name: String,
    pub path: PathBuf,
    pub sql: String,
    pub parsed: Parsed,
}

impl Model {
    /// Reads `sql`, the text of the file at `path`. Every problem comes back,
    /// in line order.
    pub fn parse(name: &str, path: &Path, sql: &str) -> Result<Model, Vec<ModelProblem>> {
        let parsed = parse::parse(path, sql)?;
        Ok(Model {
            name: name.to_string(),
            path: path.to_path_buf(),
            sql: sql.to_string(),
            parsed,
        })
    }

    /// Whether it may use `lower`, `upper`, or `ILIKE`. Too often rather than too
    /// seldom: it may only have a column with such a name.
    pub fn may_change_case(&self) -> bool {
        let sql = self.sql.to_ascii_lowercase();
        ["lower", "upper", "ilike"]
            .iter()
            .any(|word| sql.contains(word))
    }

    /// The one table the model reads.
    pub fn table(&self) -> &TableName {
        &self.parsed.table
    }
}

/// Something wrong with a model, at a line of its file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelProblem {
    pub path: PathBuf,
    pub line: usize,
    pub message: String,
}

impl std::fmt::Display for ModelProblem {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{} line {}: {}",
            self.path.display(),
            self.line,
            self.message
        )
    }
}
