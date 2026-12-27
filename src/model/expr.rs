//! What a model computes: expressions over the columns of its one table, in the
//! few forms that everything a model may write comes down to.

use std::collections::BTreeSet;

use crate::change::ValueKind;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    /// A column of the source table.
    Column(String),
    Int(i64, ValueKind),
    Bool(bool),
    Text(String),
    Null(ValueKind),
    /// Also a cast to the kind the value already has: only a bare `Column` is
    /// the column itself.
    Cast(Box<Expr>, ValueKind),
    /// Both sides are of the result's kind.
    Arith(Arith, Box<Expr>, Box<Expr>),
    /// Both sides are of one kind.
    Compare(Compare, Box<Expr>, Box<Expr>),
    /// Neither holds one of its own kind directly.
    And(Vec<Expr>),
    Or(Vec<Expr>),
    Not(Box<Expr>),
    IsNull(Box<Expr>),
    /// The first result whose condition is true, or else the last part, or NULL
    /// without one. Every result is of one kind.
    Case(Vec<(Expr, Expr)>, Option<Box<Expr>>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Arith {
    Add,
    Subtract,
    Multiply,
    Divide,
    Remainder,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Compare {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Distinct,
    NotDistinct,
}

impl Expr {
    pub(super) fn cast(value: Expr, kind: ValueKind) -> Expr {
        Expr::Cast(Box::new(value), kind)
    }

    pub(super) fn arith(op: Arith, left: Expr, right: Expr) -> Expr {
        Expr::Arith(op, Box::new(left), Box::new(right))
    }

    pub(super) fn compare(op: Compare, left: Expr, right: Expr) -> Expr {
        Expr::Compare(op, Box::new(left), Box::new(right))
    }

    pub(super) fn negated(value: Expr) -> Expr {
        Expr::Not(Box::new(value))
    }

    pub(super) fn is_null(value: Expr) -> Expr {
        Expr::IsNull(Box::new(value))
    }

    /// All of `parts`, of which there is at least one.
    pub(super) fn all(parts: Vec<Expr>) -> Expr {
        let mut flat = Vec::with_capacity(parts.len());
        for part in parts {
            match part {
                Expr::And(inner) => flat.extend(inner),
                other => flat.push(other),
            }
        }
        if flat.len() == 1 {
            flat.remove(0)
        } else {
            Expr::And(flat)
        }
    }

    /// Any of `parts`, of which there is at least one.
    pub(super) fn any(parts: Vec<Expr>) -> Expr {
        let mut flat = Vec::with_capacity(parts.len());
        for part in parts {
            match part {
                Expr::Or(inner) => flat.extend(inner),
                other => flat.push(other),
            }
        }
        if flat.len() == 1 {
            flat.remove(0)
        } else {
            Expr::Or(flat)
        }
    }

    /// The names of the columns it reads.
    pub(super) fn columns(&self) -> BTreeSet<&str> {
        let mut names = BTreeSet::new();
        let mut rest = vec![self];
        while let Some(expr) = rest.pop() {
            match expr {
                Expr::Column(name) => {
                    names.insert(name.as_str());
                }
                Expr::Int(..) | Expr::Bool(_) | Expr::Text(_) | Expr::Null(_) => {}
                Expr::Cast(value, _) | Expr::Not(value) | Expr::IsNull(value) => rest.push(value),
                Expr::Arith(_, left, right) | Expr::Compare(_, left, right) => {
                    rest.extend([&**left, &**right]);
                }
                Expr::And(parts) | Expr::Or(parts) => rest.extend(parts),
                Expr::Case(arms, otherwise) => {
                    rest.extend(arms.iter().flat_map(|(when, then)| [when, then]));
                    rest.extend(otherwise.as_deref());
                }
            }
        }
        names
    }
}

/// What a message calls a value of this kind.
pub(super) fn kind_name(kind: ValueKind) -> &'static str {
    match kind {
        ValueKind::Int16 => "smallint",
        ValueKind::Int32 => "integer",
        ValueKind::Int64 => "bigint",
        ValueKind::Boolean => "boolean",
        ValueKind::Text => "text",
    }
}
