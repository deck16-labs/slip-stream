//! The steps to start over, in three parts: the state file, the destination, and
//! the source. An error only says that they follow. Each part is worded by the side
//! that knows it, and here they are put together.

use std::fmt;
use std::path::{Path, PathBuf};

use crate::dest::Destination;
use crate::source::Source;
use crate::state::{self, StateDir};

/// The steps, as the end of a message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StartOver {
    /// The state file.
    pub state: PathBuf,
    /// The destination's part, which follows "then ".
    pub destination: String,
    /// The source's part, which follows "and ".
    pub source: String,
}

impl StartOver {
    /// The steps for this state, destination, and source together.
    pub fn of(state: &StateDir, source: &impl Source, dest: &impl Destination) -> StartOver {
        StartOver {
            state: state::file_in(state.path()),
            destination: dest.start_over(),
            source: source.start_over(),
        }
    }
}

impl fmt::Display for StartOver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "\n  To start over, delete the state file, if it is there:\n    rm -f {}\n  then {}\n  and {}",
            quoted(&self.state),
            self.destination,
            self.source
        )
    }
}

/// An error that may only be got past by starting over.
pub trait StartsOver {
    fn starts_over(&self) -> bool;
}

/// `path` as a POSIX shell reads it: in single quotes, unless every character of it
/// means itself there.
pub fn quoted(path: &Path) -> String {
    let path = path.display().to_string();
    let plain = |c: char| c.is_ascii_alphanumeric() || "_./-".contains(c);
    if !path.is_empty() && path.chars().all(plain) {
        path
    } else {
        format!("'{}'", path.replace('\'', r"'\''"))
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::process::Command;

    use super::*;

    #[test]
    fn the_steps_read_as_specified() {
        let postgres = StartOver {
            state: "/srv/slip/state/state.redb".into(),
            destination: "in the destination:\n    DROP TABLE IF EXISTS search.orders, search._slip_stream_progress;\n    DROP TYPE IF EXISTS search.order_status;".into(),
            source: "on the source:\n    SELECT pg_drop_replication_slot('slip_stream_app');\n    SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');".into(),
        };
        assert_eq!(
            postgres.to_string(),
            "\n  To start over, delete the state file, if it is there:\n    rm -f /srv/slip/state/state.redb\n  then in the destination:\n    DROP TABLE IF EXISTS search.orders, search._slip_stream_progress;\n    DROP TYPE IF EXISTS search.order_status;\n  and on the source:\n    SELECT pg_drop_replication_slot('slip_stream_app');\n    SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');"
        );
        let file = StartOver {
            destination:
                "move the change file aside:\n    mv /srv/changes.jsonl /srv/changes.jsonl.old"
                    .into(),
            ..postgres
        };
        assert_eq!(
            file.to_string(),
            "\n  To start over, delete the state file, if it is there:\n    rm -f /srv/slip/state/state.redb\n  then move the change file aside:\n    mv /srv/changes.jsonl /srv/changes.jsonl.old\n  and on the source:\n    SELECT pg_drop_replication_slot('slip_stream_app');\n    SELECT pg_create_logical_replication_slot('slip_stream_app', 'pgoutput');"
        );
    }

    #[test]
    fn a_path_is_quoted_for_the_shell() {
        assert_eq!(quoted(Path::new("/srv/a_b-c.d/9")), "/srv/a_b-c.d/9");
        for odd in ["/srv/a b", "/srv/$x", "/srv/a;b", "/srv/ü", "/srv/a~", ""] {
            assert_eq!(quoted(Path::new(odd)), format!("'{odd}'"), "{odd}");
        }
        assert_eq!(
            quoted(&state::file_in(Path::new("/srv/my state/it's"))),
            r"'/srv/my state/it'\''s/state.redb'"
        );

        // The printed line removes that file and no other.
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("my state/it's");
        fs::create_dir_all(&dir).unwrap();
        let file = state::file_in(&dir);
        // what the path's pieces would name, were it not quoted
        let others = [
            tmp.path().join("my"),
            tmp.path().join("state"),
            dir.join("other.redb"),
        ];
        for path in others.iter().chain([&file]) {
            fs::write(path, "").unwrap();
        }
        let steps = StartOver {
            state: file.clone(),
            destination: String::new(),
            source: String::new(),
        };
        let text = steps.to_string();
        let line = text.lines().find(|line| line.contains("rm -f ")).unwrap();
        let status = Command::new("sh")
            .args(["-c", line])
            .current_dir(tmp.path())
            .status()
            .unwrap();
        assert!(status.success(), "{line}");
        assert!(!file.exists(), "{line}");
        for other in others {
            assert!(other.exists(), "{}", other.display());
        }
    }
}
