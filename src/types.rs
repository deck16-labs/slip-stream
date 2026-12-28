//! Types that a source's users made, or got from an extension, described so that
//! another Postgres can be given them.

use std::fmt;

use crate::config::names::quote_ident;

/// A type's name with its schema, in the source.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TypeName {
    pub schema: String,
    pub name: String,
}

impl fmt::Display for TypeName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}.{}",
            quote_ident(&self.schema),
            quote_ident(&self.name)
        )
    }
}

/// A type, down to the ones that Postgres ships with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TypeTree {
    /// One that Postgres ships with, as it writes it: `numeric(10,2)`.
    BuiltIn(String),
    Array(Box<TypeTree>),
    /// Its labels are in their order.
    Enum(TypeName, Vec<String>),
    /// Without its constraints: see the design's "Domains".
    Domain(TypeName, Box<TypeTree>),
    Composite(TypeName, Vec<(String, TypeTree)>),
    Extension {
        extension: String,
        /// The type's name, without the schema that the extension is in.
        name: String,
        /// Such as `(3)` in `vector(3)`, or nothing.
        modifier: String,
    },
    /// One that no other database can be given: a range over a type of the user's
    /// own, or a base type that belongs to no extension.
    Unknown,
}

impl TypeTree {
    /// Itself and all it is made of, the parts before what they make.
    pub fn parts(&self) -> Vec<&TypeTree> {
        let mut parts = match self {
            TypeTree::Array(element) => element.parts(),
            TypeTree::Domain(_, base) => base.parts(),
            TypeTree::Composite(_, fields) => {
                fields.iter().flat_map(|(_, field)| field.parts()).collect()
            }
            _ => Vec::new(),
        };
        parts.push(self);
        parts
    }

    /// The type under its domains.
    pub fn without_domains(&self) -> &TypeTree {
        match self {
            TypeTree::Domain(_, base) => base.without_domains(),
            other => other,
        }
    }
}
