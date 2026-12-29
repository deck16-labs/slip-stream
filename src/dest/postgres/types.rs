//! The source's own types in the destination: which of them the copies need, what
//! they are called there, and how they change.

use std::collections::BTreeMap;
use std::sync::Arc;

use serde_json::{Value, json};

use super::checks::fnv1a;
use super::sql::{OWN_TABLES, clip, hidden_name, is_unloadable};
use crate::config::names::quote_ident;
use crate::pg::sql_literal;
use crate::types::{TypeName, TypeTree};

/// An extension type: its extension and its name.
pub type ExtensionType = (String, String);

/// A type that slip-stream makes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnType {
    /// Its name in slip-stream's schema.
    pub name: String,
    /// Its name in the source, as SQL.
    pub source: String,
    pub definition: Definition,
}

/// Types in it are as SQL in the destination.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Definition {
    Enum(Vec<String>),
    Domain(String),
    Composite(Vec<(String, String)>),
}

/// The names that types of the source's own have in the destination.
#[derive(Debug, Clone, Default)]
pub struct TypeNames {
    schema: String,
    /// Each of the types to make, in the order to make them in.
    pub own: Vec<OwnType>,
    names: BTreeMap<TypeName, String>,
    /// The schema of each extension type.
    extensions: BTreeMap<ExtensionType, String>,
}

/// Whether the destination can be given the type: nothing in it is unknown there, or
/// has a text that cannot be loaded back.
pub fn is_restorable(tree: &TypeTree) -> bool {
    tree.parts().iter().all(|part| match part {
        TypeTree::Unknown => false,
        TypeTree::BuiltIn(name) => !is_unloadable(name),
        _ => true,
    })
}

/// The extension types that `trees` need, without repeats.
pub fn extension_types(trees: &[Arc<TypeTree>]) -> Vec<ExtensionType> {
    let mut found = Vec::new();
    for part in trees.iter().flat_map(|tree| tree.parts()) {
        if let TypeTree::Extension {
            extension, name, ..
        } = part
        {
            let of = (extension.clone(), name.clone());
            if !found.contains(&of) {
                found.push(of);
            }
        }
    }
    found
}

impl TypeNames {
    /// Names what `trees` need in `schema`, where every one of `copies` has a table.
    /// `extensions` gives the schema of each extension type.
    pub fn new(
        schema: &str,
        trees: &[Arc<TypeTree>],
        copies: &[String],
        extensions: BTreeMap<ExtensionType, String>,
    ) -> TypeNames {
        let mut made: Vec<(&TypeName, &TypeTree)> = Vec::new();
        for part in trees.iter().flat_map(|tree| tree.parts()) {
            if let TypeTree::Enum(name, _)
            | TypeTree::Domain(name, _)
            | TypeTree::Composite(name, _) = part
                && !made.iter().any(|(known, _)| *known == name)
            {
                made.push((name, part));
            }
        }
        // A table has a type of its name too.
        let is_taken = |name: &str| {
            copies.iter().any(|c| c == name || hidden_name(c) == name) || OWN_TABLES.contains(&name)
        };
        let mut names: BTreeMap<TypeName, String> = BTreeMap::new();
        for (of, _) in &made {
            let alike = made.iter().filter(|(other, _)| other.name == of.name);
            let with_schema = format!("{}_{}", of.schema, of.name);
            let others = || made.iter().map(|(other, _)| other.name.as_str());
            let name = if alike.count() == 1 && !is_taken(&of.name) {
                of.name.clone()
            } else if with_schema.len() <= 63
                && !is_taken(&with_schema)
                && !others().any(|name| name == with_schema)
                && !names.values().any(|name| *name == with_schema)
            {
                with_schema
            } else {
                let full = of.to_string();
                format!(
                    "_slip_stream_type_{}_{:08x}",
                    clip(&of.name, 36),
                    fnv1a(&full)
                )
            };
            names.insert((*of).clone(), name);
        }
        let mut types = TypeNames {
            schema: schema.to_string(),
            own: Vec::new(),
            names,
            extensions,
        };
        types.own = made
            .into_iter()
            .map(|(of, tree)| OwnType {
                name: types.names[of].clone(),
                source: of.to_string(),
                definition: match tree {
                    TypeTree::Enum(_, labels) => Definition::Enum(labels.clone()),
                    TypeTree::Domain(_, base) => Definition::Domain(types.sql(base)),
                    TypeTree::Composite(_, fields) => Definition::Composite(
                        fields
                            .iter()
                            .map(|(name, field)| (name.clone(), types.sql(field)))
                            .collect(),
                    ),
                    _ => unreachable!("only these were taken"),
                },
            })
            .collect();
        types
    }

    /// `tree` as SQL in the destination.
    pub fn sql(&self, tree: &TypeTree) -> String {
        match tree {
            TypeTree::BuiltIn(name) => name.clone(),
            TypeTree::Array(element) => format!("{}[]", self.sql(element)),
            TypeTree::Enum(name, _) | TypeTree::Domain(name, _) | TypeTree::Composite(name, _) => {
                self.qualified(&self.names[name])
            }
            TypeTree::Extension {
                extension,
                name,
                modifier,
            } => {
                let schema = self.extension_schema(extension, name).unwrap_or_default();
                format!("{}.{}{modifier}", quote_ident(schema), quote_ident(name))
            }
            TypeTree::Unknown => "text".to_string(),
        }
    }

    fn extension_schema(&self, extension: &str, name: &str) -> Option<&str> {
        let of = (extension.to_string(), name.to_string());
        self.extensions.get(&of).map(String::as_str)
    }

    /// The operator that finds a row by a key of the type. One of an extension is in
    /// its schema, which need not be on the session's `search_path`: without it
    /// Postgres would compare texts, and read the whole copy for every delete.
    pub fn equals(&self, tree: &TypeTree) -> String {
        match tree.without_domains() {
            TypeTree::Extension {
                extension, name, ..
            } => match self.extension_schema(extension, name) {
                Some(schema) => format!("OPERATOR({}.=)", quote_ident(schema)),
                None => "=".to_string(),
            },
            _ => "=".to_string(),
        }
    }

    fn qualified(&self, name: &str) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(name))
    }
}

impl OwnType {
    pub fn create_sql(&self, schema: &str) -> String {
        let name = format!("{}.{}", quote_ident(schema), quote_ident(&self.name));
        match &self.definition {
            Definition::Enum(labels) => {
                let labels: Vec<String> = labels.iter().map(|label| sql_literal(label)).collect();
                format!("CREATE TYPE {name} AS ENUM ({})", labels.join(", "))
            }
            Definition::Domain(base) => format!("CREATE DOMAIN {name} AS {base}"),
            Definition::Composite(fields) => {
                let fields: Vec<String> = fields
                    .iter()
                    .map(|(field, sql)| format!("{} {sql}", quote_ident(field)))
                    .collect();
                format!("CREATE TYPE {name} AS ({})", fields.join(", "))
            }
        }
    }

    /// The definition as it is recorded.
    pub fn to_json(&self) -> Value {
        match &self.definition {
            Definition::Enum(labels) => json!({ "enum": labels }),
            Definition::Domain(base) => json!({ "domain": base }),
            Definition::Composite(fields) => json!({ "composite": fields }),
        }
    }

    /// What to run so that the type recorded as `recorded` becomes this one. The
    /// error is the difference, when only starting over helps.
    pub fn changes(&self, schema: &str, recorded: &Value) -> Result<Vec<String>, String> {
        if *recorded == self.to_json() {
            return Ok(Vec::new());
        }
        let was = recorded.get("enum").and_then(Value::as_array);
        let (Definition::Enum(labels), Some(was)) = (&self.definition, was) else {
            return Err(match &self.definition {
                Definition::Composite(_) => "its fields are not the ones it had".to_string(),
                _ => "it is made of another type now".to_string(),
            });
        };
        let was: Vec<&str> = was.iter().filter_map(Value::as_str).collect();
        // Postgres can add a label anywhere, and neither drop nor move one.
        let kept: Vec<&str> = labels
            .iter()
            .map(String::as_str)
            .filter(|label| was.contains(label))
            .collect();
        if let Some(gone) = was.iter().find(|label| !kept.contains(*label)) {
            return Err(format!(
                "its label {} is gone or renamed",
                sql_literal(gone)
            ));
        }
        if kept != was {
            return Err("its labels are in another order".to_string());
        }
        let name = format!("{}.{}", quote_ident(schema), quote_ident(&self.name));
        let mut before: Option<&str> = None;
        let mut changes = Vec::new();
        for label in labels {
            if !was.contains(&label.as_str()) {
                let place = match (before, was.first()) {
                    (Some(before), _) => format!(" AFTER {}", sql_literal(before)),
                    (None, Some(first)) => format!(" BEFORE {}", sql_literal(first)),
                    (None, None) => String::new(),
                };
                changes.push(format!(
                    "ALTER TYPE {name} ADD VALUE IF NOT EXISTS {}{place}",
                    sql_literal(label)
                ));
            }
            before = Some(label);
        }
        Ok(changes)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn name(schema: &str, name: &str) -> TypeName {
        TypeName {
            schema: schema.into(),
            name: name.into(),
        }
    }

    fn mood(schema: &str) -> TypeTree {
        TypeTree::Enum(name(schema, "mood"), vec!["sad".into(), "it's ok".into()])
    }

    fn types(trees: Vec<TypeTree>, copies: &[&str]) -> TypeNames {
        let trees: Vec<Arc<TypeTree>> = trees.into_iter().map(Arc::new).collect();
        let copies: Vec<String> = copies.iter().map(|c| c.to_string()).collect();
        let extensions = extension_types(&trees)
            .into_iter()
            .map(|of| (of, "Ext".to_string()))
            .collect();
        TypeNames::new("search", &trees, &copies, extensions)
    }

    #[test]
    fn a_type_is_made_after_what_it_is_made_of() {
        let vector = TypeTree::Extension {
            extension: "vector".into(),
            name: "vector".into(),
            modifier: "(3)".into(),
        };
        let pair = TypeTree::Composite(
            name("public", "Pair"),
            vec![
                ("mood".into(), TypeTree::Array(Box::new(mood("public")))),
                ("at".into(), vector),
                ("n".into(), TypeTree::BuiltIn("numeric(10,2)".into())),
            ],
        );
        let code = TypeTree::Domain(
            name("public", "code"),
            Box::new(TypeTree::BuiltIn("character varying(5)".into())),
        );
        let types = types(vec![pair.clone(), code, mood("public")], &["orders"]);
        let made: Vec<String> = types.own.iter().map(|t| t.create_sql("search")).collect();
        assert_eq!(
            made,
            [
                "CREATE TYPE search.mood AS ENUM ('sad', 'it''s ok')",
                "CREATE TYPE search.\"Pair\" AS (mood search.mood[], at \"Ext\".vector(3), n numeric(10,2))",
                "CREATE DOMAIN search.code AS character varying(5)",
            ]
        );
        assert_eq!(
            types.sql(&TypeTree::Array(Box::new(pair))),
            "search.\"Pair\"[]"
        );
    }

    #[test]
    fn a_name_that_is_taken_gets_its_schema_in_front() {
        let named = |trees, copies: &[&str]| -> Vec<String> {
            types(trees, copies)
                .own
                .into_iter()
                .map(|t| t.name)
                .collect()
        };
        assert_eq!(named(vec![mood("public")], &["orders"]), ["mood"]);
        assert_eq!(named(vec![mood("public")], &["mood"]), ["public_mood"]);
        assert_eq!(
            named(vec![mood("public"), mood("billing")], &["orders"]),
            ["public_mood", "billing_mood"]
        );
        let [first, second]: [String; 2] =
            named(vec![mood("public"), mood("billing")], &["public_mood", "b"])
                .try_into()
                .unwrap();
        assert!(first.starts_with("_slip_stream_type_mood_"), "{first}");
        assert_eq!(second, "billing_mood");
    }

    #[test]
    fn a_key_of_an_extension_type_is_compared_by_its_own_operator() {
        let citext = TypeTree::Extension {
            extension: "citext".into(),
            name: "citext".into(),
            modifier: String::new(),
        };
        let email = TypeTree::Domain(name("public", "email"), Box::new(citext.clone()));
        let types = types(vec![citext.clone(), email.clone()], &[]);
        assert_eq!(types.equals(&citext), "OPERATOR(\"Ext\".=)");
        assert_eq!(types.equals(&email), "OPERATOR(\"Ext\".=)");
        assert_eq!(types.equals(&TypeTree::BuiltIn("text".into())), "=");
    }

    #[test]
    fn what_cannot_be_loaded_is_not_restored() {
        assert!(is_restorable(&mood("public")));
        let with = |field| TypeTree::Composite(name("public", "c"), vec![("f".into(), field)]);
        assert!(!is_restorable(&with(TypeTree::Unknown)));
        assert!(!is_restorable(&with(TypeTree::BuiltIn("regclass".into()))));
        assert!(is_restorable(&with(TypeTree::BuiltIn("jsonb".into()))));
    }

    #[test]
    fn a_new_label_is_added_in_its_place() {
        let of = |labels: &[&str]| OwnType {
            name: "mood".into(),
            source: "public.mood".into(),
            definition: Definition::Enum(labels.iter().map(|l| l.to_string()).collect()),
        };
        let changes = |was: &[&str], now: &[&str]| of(now).changes("s", &of(was).to_json());
        let add = |label: &str, place: &str| {
            format!("ALTER TYPE s.mood ADD VALUE IF NOT EXISTS '{label}'{place}")
        };
        assert_eq!(changes(&["a", "b"], &["a", "b"]), Ok(vec![]));
        assert_eq!(
            changes(&["a", "b"], &["x", "y", "a", "z", "b", "w"]),
            Ok(vec![
                add("x", " BEFORE 'a'"),
                add("y", " AFTER 'x'"),
                add("z", " AFTER 'a'"),
                add("w", " AFTER 'b'"),
            ])
        );
        assert_eq!(changes(&[], &["a"]), Ok(vec![add("a", "")]));
        assert_eq!(
            changes(&["a", "b"], &["a", "c"]),
            Err("its label 'b' is gone or renamed".into())
        );
        assert_eq!(
            changes(&["a", "b"], &["b", "a"]),
            Err("its labels are in another order".into())
        );
        let domain = OwnType {
            definition: Definition::Domain("text".into()),
            ..of(&[])
        };
        assert_eq!(
            domain.changes("s", &of(&["a"]).to_json()),
            Err("it is made of another type now".into())
        );
    }
}
