//! What a model computes: expressions over the columns of its one table, in the
//! few forms that everything a model may write comes down to.

use std::collections::BTreeSet;

use crate::change::ValueKind;

/// The most operations that may be in one another, of which an `AND` or `OR`
/// of any length is one. Checking, folding, and computing an expression, and
/// dropping it, call themselves once for each. At this depth the worst of them,
/// checking a sum, takes 0.9 MB of stack in a debug build, and a thread has 2 MB.
pub(super) const MAX_DEPTH: usize = 100;

/// The message for a model that passes `MAX_DEPTH`.
pub(super) fn too_deep() -> String {
    format!("the expression nests more than {MAX_DEPTH} operations deep; split it up")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Expr {
    /// A column of the source table.
    Column(String),
    Int(i64, ValueKind),
    Bool(bool),
    Text(String),
    Null(ValueKind),
    /// Also a cast to the kind it already has, of a column or a text, because that
    /// can change its declared type. Around a condition it marks what Postgres
    /// treats as a construct of its own: the constants of an `IN` list, `IS TRUE`
    /// and `IS FALSE`, and what `COALESCE` tests.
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

impl Compare {
    /// The comparison that is true where this one is false.
    pub(super) fn negated(self) -> Compare {
        match self {
            Compare::Eq => Compare::Ne,
            Compare::Ne => Compare::Eq,
            Compare::Lt => Compare::Ge,
            Compare::Le => Compare::Gt,
            Compare::Gt => Compare::Le,
            Compare::Ge => Compare::Lt,
            Compare::Distinct => Compare::NotDistinct,
            Compare::NotDistinct => Compare::Distinct,
        }
    }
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
        let names = self.walk().filter_map(|(expr, _)| match expr {
            Expr::Column(name) => Some(name.as_str()),
            _ => None,
        });
        names.collect()
    }

    /// How many expressions it is made of, itself included.
    pub(super) fn parts(&self) -> usize {
        self.walk().count()
    }

    /// How many operations are in one another where that is most.
    pub(super) fn depth(&self) -> usize {
        self.walk().map(|(_, depth)| depth).max().unwrap_or(0)
    }

    /// Itself and all it is made of, each with the number of operations around it.
    fn walk(&self) -> impl Iterator<Item = (&Expr, usize)> {
        let mut rest = vec![(self, 0)];
        std::iter::from_fn(move || {
            let (expr, depth) = rest.pop()?;
            let mut push = |part| rest.push((part, depth + 1));
            match expr {
                Expr::Column(_) | Expr::Int(..) | Expr::Bool(_) | Expr::Text(_) | Expr::Null(_) => {
                }
                Expr::Cast(value, _) | Expr::Not(value) | Expr::IsNull(value) => push(value),
                Expr::Arith(_, left, right) | Expr::Compare(_, left, right) => {
                    push(left);
                    push(right);
                }
                Expr::And(parts) | Expr::Or(parts) => parts.iter().for_each(push),
                Expr::Case(arms, otherwise) => {
                    for (when, then) in arms {
                        push(when);
                        push(then);
                    }
                    otherwise.as_deref().into_iter().for_each(push);
                }
            }
            Some((expr, depth))
        })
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
