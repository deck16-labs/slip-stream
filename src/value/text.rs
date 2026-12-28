//! Those of Postgres's functions on text that DataFusion's differ from, or lack.

use std::collections::BTreeMap;

use super::ValueError;

/// What each character becomes under a collation, for those that change. Postgres
/// maps one character at a time, except under ICU, for which there is no `CaseMap`.
#[derive(Debug, Clone, PartialEq, Eq, Default, Hash)]
pub struct CaseMap {
    pub lower: BTreeMap<char, String>,
    pub upper: BTreeMap<char, String>,
}

impl CaseMap {
    /// That of the collation `C`: only A to Z.
    pub fn ascii() -> CaseMap {
        let letters = || (b'a'..=b'z').map(char::from);
        CaseMap {
            lower: letters()
                .map(|c| (c.to_ascii_uppercase(), c.to_string()))
                .collect(),
            upper: letters()
                .map(|c| (c, c.to_ascii_uppercase().to_string()))
                .collect(),
        }
    }

    pub fn lower(&self, text: &str) -> String {
        mapped(&self.lower, text)
    }

    pub fn upper(&self, text: &str) -> String {
        mapped(&self.upper, text)
    }
}

fn mapped(map: &BTreeMap<char, String>, text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        match map.get(&c) {
            Some(other) => out.push_str(other),
            None => out.push(c),
        }
    }
    out
}

/// Which ends of a text to trim.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Ends {
    Both,
    Left,
    Right,
}

/// A `char(n)` without the blanks that fill it, as it is cast to `text`.
pub fn unpadded(text: &str) -> &str {
    text.trim_end_matches(' ')
}

/// The field `number` of a text split at each `separator`, counted from 1, or
/// from the end for a negative `number`. DataFusion splits from the end then, which is
/// something else for a separator that can overlap itself.
pub fn split_part<'a>(text: &'a str, separator: &str, number: i32) -> Result<&'a str, ValueError> {
    if number == 0 {
        return Err(ValueError::Other);
    }
    let nth = number.unsigned_abs() as usize - 1;
    if separator.is_empty() {
        return Ok(if nth == 0 { text } else { "" });
    }
    // From the left also for a negative number: `aaa` splits at `aa` only once.
    let field = match number > 0 {
        true => text.split(separator).nth(nth),
        false => {
            let count = text.split(separator).count();
            let nth = count.checked_sub(nth + 1);
            nth.and_then(|nth| text.split(separator).nth(nth))
        }
    };
    Ok(field.unwrap_or(""))
}

/// `pattern` with a backslash in place of `escape`, as Postgres rewrites it before it
/// matches or lowers it. `None` is `ESCAPE ''`, under which nothing escapes.
pub fn escaped_by(pattern: &str, escape: Option<char>) -> String {
    let mut out = String::with_capacity(pattern.len());
    let mut after_escape = false;
    for c in pattern.chars() {
        if Some(c) == escape && !after_escape {
            out.push('\\');
            after_escape = true;
            continue;
        }
        if c == '\\' && !after_escape {
            out.push('\\');
        }
        out.push(c);
        after_escape = false;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn texts_are_split() {
        assert_eq!(split_part("a,b,c", ",", 2), Ok("b"));
        assert_eq!(split_part("a,b,c", ",", -1), Ok("c"));
        assert_eq!(split_part("a,b,c", ",", 4), Ok(""));
        assert_eq!(split_part("a,b,c", ",", -4), Ok(""));
        assert_eq!(split_part("aaa", "aa", -1), Ok("a"));
        assert_eq!(split_part("a,b", "", 1), Ok("a,b"));
        assert_eq!(split_part("a,b", "", 2), Ok(""));
        assert_eq!(split_part("a,b", ",", 0), Err(ValueError::Other));
    }

    #[test]
    fn a_pattern_escapes_with_a_backslash_instead() {
        for (pattern, escape, rewritten) in [
            ("a\\b", None, "a\\\\b"),
            ("a!%", Some('!'), "a\\%"),
            ("a!!", Some('!'), "a\\!"),
            ("a\\", Some('!'), "a\\\\"),
            // Signs that have a meaning of their own.
            ("100%%", Some('%'), "100\\%"),
            ("%__", Some('_'), "%\\_"),
        ] {
            assert_eq!(escaped_by(pattern, escape), rewritten, "{pattern}");
        }
    }

    #[test]
    fn letters_change_as_their_map_says() {
        let map = CaseMap::ascii();
        assert_eq!(map.lower("AbÉ"), "abÉ");
        assert_eq!(map.upper("abé"), "ABé");
    }
}
