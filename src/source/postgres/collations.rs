//! What the source's collations decide, for the texts that models compute with.

use std::collections::BTreeMap;
use std::sync::Arc;

use pgwire_replication::ReplicationClient;

use super::checks::{CheckError, Row, SERVER, TableInfo, select};
use crate::config::names::quote_ident;
use crate::model::{CollationRules, Model};
use crate::value::text::CaseMap;

/// The oid of the collation that stands for the database's own.
const DATABASE_DEFAULT: u32 = 100;

/// Who sorts and maps letters for a collation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Provider {
    /// The server's operating system.
    Libc,
    Icu,
    /// Postgres itself, from version 17 on.
    Builtin,
}

/// How a collation maps letters.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Letters {
    /// Only A to Z.
    Ascii,
    /// One character at a time, whatever stands around it, by a table that only the
    /// server has.
    Each,
    /// By what stands around them too.
    InContext,
}

/// `order` and `letters` are the names of the locales for each.
fn rules(provider: Provider, order: &str, letters: &str) -> (bool, Letters) {
    let is_c = |locale: &str| matches!(locale, "C" | "POSIX");
    match provider {
        Provider::Libc => (
            is_c(order),
            match is_c(letters) {
                true => Letters::Ascii,
                false => Letters::Each,
            },
        ),
        Provider::Icu => (false, Letters::InContext),
        Provider::Builtin => (
            true,
            match letters {
                "C" => Letters::Ascii,
                "C.UTF-8" => Letters::Each,
                // `PG_UNICODE_FAST`, and whatever comes after it.
                _ => Letters::InContext,
            },
        ),
    }
}

/// The rules of the database's collation and of every one that a column of `tables`
/// has. What a collation makes of each letter is asked for only when a model may
/// want to know. With them comes the encoding of the database.
pub(super) async fn read_collations(
    client: &mut ReplicationClient,
    tables: &[TableInfo],
    models: &[Model],
    version_num: u32,
) -> Result<(Vec<CollationRules>, String), CheckError> {
    let mut oids = vec![DATABASE_DEFAULT];
    for column in tables.iter().flat_map(|table| &table.columns) {
        if let Some(collation) = column.collation
            && !oids.contains(&collation.id)
        {
            oids.push(collation.id);
        }
    }
    let oids: Vec<String> = oids.iter().map(u32::to_string).collect();
    // The ICU or built-in locale has had three names, and before 15 a database had
    // none.
    let of_collation = match version_num {
        170000.. => "l.colllocale",
        150000.. => "l.colliculocale",
        _ => "null",
    };
    let (of_provider, of_database) = match version_num {
        170000.. => ("d.datlocprovider", "d.datlocale"),
        150000.. => ("d.datlocprovider", "d.daticulocale"),
        _ => ("'c'", "null"),
    };
    let rows = select(
        client,
        SERVER,
        &format!(
            "select l.oid, n.nspname, l.collname, \
                    case when l.collprovider = 'd' then {of_provider} else l.collprovider end, \
                    case when l.collprovider = 'd' then d.datcollate else l.collcollate end, \
                    case when l.collprovider = 'd' then d.datctype else l.collctype end, \
                    case when l.collprovider = 'd' then {of_database} else {of_collation} end, \
                    pg_catalog.current_setting('server_encoding') \
             from pg_catalog.pg_collation l \
             join pg_catalog.pg_namespace n on n.oid = l.collnamespace \
             join pg_catalog.pg_database d on d.datname = pg_catalog.current_database() \
             where l.oid in ({})",
            oids.join(", ")
        ),
    )
    .await?;
    let asks = models.iter().any(Model::may_change_case);
    let mut collations = Vec::with_capacity(rows.len());
    let mut encoding = String::new();
    for row in &rows {
        let row = Row::new(row, SERVER);
        let id: u32 = row.parse(0)?;
        encoding = row.text(7)?.to_string();
        let provider = match row.text(3)? {
            "i" => Provider::Icu,
            "b" => Provider::Builtin,
            _ => Provider::Libc,
        };
        let locale = row.get(6)?;
        let (order, letters) = match provider {
            Provider::Libc => (row.text(4)?, row.text(5)?),
            _ => (locale.unwrap_or(""), locale.unwrap_or("")),
        };
        let (byte_order, how) = rules(provider, order, letters);
        let name = match id {
            DATABASE_DEFAULT => format!("{order} (the database's default)"),
            _ => row.text(2)?.to_string(),
        };
        let case = match how {
            Letters::Ascii => Some(CaseMap::ascii()),
            Letters::Each if asks && encoding == "UTF8" => {
                let sql = format!(
                    "{}.{}",
                    quote_ident(row.text(1)?),
                    quote_ident(row.text(2)?)
                );
                Some(read_letters(client, &sql).await?)
            }
            Letters::Each | Letters::InContext => None,
        };
        collations.push(CollationRules {
            id,
            name,
            byte_order,
            case: case.map(Arc::new),
        });
    }
    Ok((collations, encoding))
}

/// What the server makes of every letter there is under `collation`. Unicode has
/// letters with a case only in its first two planes, but for the surrogates, which
/// are no characters.
async fn read_letters(
    client: &mut ReplicationClient,
    collation: &str,
) -> Result<CaseMap, CheckError> {
    let rows = select(
        client,
        SERVER,
        &format!(
            "select c, l, u from ( \
               select c, pg_catalog.lower(c collate {collation}) as l, \
                      pg_catalog.upper(c collate {collation}) as u \
               from (select pg_catalog.chr(n) as c from pg_catalog.generate_series(1, 131071) n \
                     where n not between 55296 and 57343) characters) mapped \
             where l collate \"C\" <> c collate \"C\" or u collate \"C\" <> c collate \"C\""
        ),
    )
    .await?;
    let (mut lower, mut upper) = (BTreeMap::new(), BTreeMap::new());
    for row in &rows {
        let row = Row::new(row, SERVER);
        let Some(character) = row.text(0)?.chars().next() else {
            continue;
        };
        for (map, becomes) in [(&mut lower, row.text(1)?), (&mut upper, row.text(2)?)] {
            if !becomes.chars().eq([character]) {
                map.insert(character, becomes.to_string());
            }
        }
    }
    Ok(CaseMap { lower, upper })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_collation_is_followed_only_where_it_can_be() {
        use Provider::{Builtin, Icu, Libc};
        for (provider, locale, byte_order, letters) in [
            (Libc, "C", true, Letters::Ascii),
            (Libc, "POSIX", true, Letters::Ascii),
            (Libc, "en_US.utf8", false, Letters::Each),
            (Libc, "C.UTF-8", false, Letters::Each),
            (Icu, "en-US", false, Letters::InContext),
            (Builtin, "C", true, Letters::Ascii),
            (Builtin, "C.UTF-8", true, Letters::Each),
            (Builtin, "PG_UNICODE_FAST", true, Letters::InContext),
        ] {
            assert_eq!(
                rules(provider, locale, locale),
                (byte_order, letters),
                "{provider:?} {locale}"
            );
        }
        // A database may sort one way and map letters another.
        assert_eq!(rules(Libc, "C", "en_US.utf8"), (true, Letters::Each));
    }
}
