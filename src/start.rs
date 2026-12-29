//! Starting: whose the state and the copies are, whether they belong together, and
//! whether the stream can go on from them. A new pipeline is made here too.

// A start ends with one `RunError`, once, so its size costs nothing.
#![expect(clippy::result_large_err)]

use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;

use crate::dest::{Destination, Found, Opening};
use crate::fill::Opened;
use crate::pairing::PairingId;
use crate::position::Position;
use crate::run::{Failed, RunError};
use crate::source::{Resume, ResumeError, Source, StreamNames};
use crate::start_over::{StartOver, StartsOver};
use crate::state::{self, NewPipeline, Saved, State, StateDir, StateError};

/// A pipeline that is ready to go on.
pub struct Started {
    pub state: State,
    pub opened: Opened,
}

/// Pairs `state`, the one in `dir`, with the destination's copies, and lets each side
/// judge whether they can go on. Makes a new pipeline when there is neither. Until it is
/// known that nothing is wrong, nothing is written.
///
/// `None` means that `stop` came while the source was asked, which can take long. Nothing
/// else here is dropped for it, because a save must not be.
pub async fn start<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    dir: &StateDir,
    state: Option<State>,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<Started>, RunError> {
    // Whose copies these are is not known, so an error gets no steps.
    let found = dest.look().await;
    let found = found.map_err(|error| RunError::new(error, Failed::destination, None))?;

    // First, because every other message may tell the user to delete what is there.
    let of_another = |recorded: &StreamNames, holder: Holder| {
        let difference = source.names().difference(recorded);
        difference.map(|(name, recorded, now)| StartError::OtherStream {
            holder,
            name,
            recorded,
            now,
        })
    };
    let in_state = state.as_ref().and_then(|state| {
        let folder = dir.path().to_path_buf();
        of_another(&state.saved().names, Holder::State(folder))
    });
    let in_copies = found
        .as_ref()
        .and_then(|found| of_another(&found.names, Holder::Copies(dest.place())));
    if let Some(error) = in_state.or(in_copies) {
        return Err(RunError::new(error, Failed::Start, None));
    }

    let pairing = match found {
        Some(found) => Some(found.pairing.map_err(|error| {
            let steps = StartOver::of(dir, source, dest);
            RunError::new(error, Failed::destination, Some(steps))
        })?),
        None => None,
    };
    let (place, folder) = (dest.place(), dir.path().to_path_buf());
    let refused = match (state, pairing) {
        (None, Some(_)) => StartError::StateLost { place, folder },
        (Some(state), Some(pairing)) if state.saved().pairing != pairing => {
            StartError::OtherCopies { place, folder }
        }
        (Some(state), None) if state.saved().destination_made => {
            StartError::CopiesGone { place, folder }
        }
        (Some(state), Some(_)) => return resume(source, dest, dir, state, stop).await,
        (state, None) => return make(source, dest, dir, state).await.map(Some),
    };
    let steps = StartOver::of(dir, source, dest);
    Err(RunError::new(refused, Failed::Start, Some(steps)))
}

/// Goes on with a state and the copies it belongs to.
async fn resume<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    dir: &StateDir,
    mut state: State,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<Started>, RunError> {
    let (names, plan) = (source.names().clone(), source.plan().clone());
    let saved = state.saved().position;
    let opening = Opening {
        pairing: state.saved().pairing,
        names: &names,
        plan: &plan,
        new: false,
        saved,
    };
    let opened = match dest.check(&opening).await {
        Ok(opened) => opened,
        Err(error) => {
            let steps = StartOver::of(dir, source, dest);
            return Err(RunError::new(error, Failed::destination, Some(steps)));
        }
    };
    let position = opened.position();
    // Without a position the copies are where the pipeline began.
    if position.unwrap_or(state.saved().first) < saved {
        let behind = StartError::Behind {
            place: dest.place(),
            folder: dir.path().to_path_buf(),
            position,
            saved,
        };
        let steps = StartOver::of(dir, source, dest);
        return Err(RunError::new(behind, Failed::Start, Some(steps)));
    }
    let judged = {
        let records = state.records();
        let resume = Resume {
            saved,
            destination: position,
            records: &records,
        };
        tokio::select! {
            biased;
            () = stop => return Ok(None),
            judged = source.check_resume(&resume) => judged,
        }
    };
    judged.map_err(|error| match error {
        ResumeError::Source(error) => {
            let steps = StartOver::of(dir, source, dest);
            RunError::new(error, Failed::source, Some(steps))
        }
        ResumeError::State(error) => RunError::from(error),
    })?;
    if let Err(error) = dest.open(&opening).await {
        let steps = StartOver::of(dir, source, dest);
        return Err(RunError::new(error, Failed::destination, Some(steps)));
    }
    // A run may have died after it made the copies, before it could note that.
    if !state.saved().destination_made {
        state.destination_made().await?;
    }
    Ok(Some(Started { state, opened }))
}

/// Makes a new pipeline, in place of the one in `state` if there is one: that one's
/// destination was never made. A run that dies between two of the steps leaves what the
/// next start can go on from.
async fn make<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    dir: &StateDir,
    state: Option<State>,
) -> Result<Started, RunError> {
    let (names, plan) = (source.names().clone(), source.plan().clone());
    let pairing = PairingId::random().map_err(|error| StateError::Io {
        path: state::file_in(dir.path()),
        action: "write",
        reason: format!("no random bytes for it: {error}"),
    })?;
    let (position, records) = source.begin();
    let opening = Opening {
        pairing,
        names: &names,
        plan: &plan,
        new: true,
        saved: position,
    };
    let destination = |error| RunError::new(error, Failed::destination, None);
    let opened = dest.check(&opening).await.map_err(destination)?;
    let new = NewPipeline {
        pairing,
        names: names.clone(),
        models: plan.recorded_models(),
        tables: plan.recorded_tables(),
        position,
        records,
    };
    let mut state = match state {
        Some(mut state) => {
            state.make_again(new).await?;
            state
        }
        None => State::make(dir, new).await?,
    };
    dest.open(&opening).await.map_err(destination)?;
    state.destination_made().await?;
    Ok(Started { state, opened })
}

/// `steps`, unless they could delete another pipeline's state or copies: `None` when the
/// state or the copies carry other names than `names`, or when both are there and are not
/// a pair (T5). `names` must be all that the stream is called, its server too.
pub fn steps_if_ours<E>(
    names: &StreamNames,
    state: Option<&Saved>,
    copies: Option<&Found<E>>,
    steps: StartOver,
) -> Option<StartOver> {
    let is_ours = |recorded: &StreamNames| names.difference(recorded).is_none();
    let ours = state.is_none_or(|state| is_ours(&state.names))
        && copies.is_none_or(|copies| is_ours(&copies.names));
    let paired = match (state, copies) {
        // Copies of an earlier slip-stream have no state.
        (Some(state), Some(copies)) => matches!(&copies.pairing, Ok(id) if *id == state.pairing),
        _ => true,
    };
    (ours && paired).then_some(steps)
}

/// What carries the names of another stream.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Holder {
    /// The state in this folder.
    State(PathBuf),
    /// The copies in this place.
    Copies(String),
}

/// Why the state and the copies do not go on together. `place` is where the copies are,
/// as the destination calls it, and `folder` the `state_dir`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StartError {
    /// T4
    StateLost { place: String, folder: PathBuf },
    /// T5
    OtherCopies { place: String, folder: PathBuf },
    /// T6
    CopiesGone { place: String, folder: PathBuf },
    /// T7
    Behind {
        place: String,
        folder: PathBuf,
        /// The destination's position. `None` when it has none.
        position: Option<Position>,
        saved: Position,
    },
    /// T8
    OtherStream {
        holder: Holder,
        name: String,
        recorded: String,
        now: String,
    },
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StartError::StateLost { place, folder } => write!(
                f,
                "{place} has copies slip-stream made, but {} has no state for them. If the state folder was moved, point `state_dir` at it. Otherwise start over.",
                folder.display()
            ),
            StartError::OtherCopies { place, folder } => write!(
                f,
                "the state in {} belongs to other copies than the ones in {place}. Correct `state_dir` or the destination's settings. If both are this pipeline's, start over as \"Starting over\" in docs/postgres-destination-setup.md says.",
                folder.display()
            ),
            StartError::CopiesGone { place, folder } => write!(
                f,
                "{} has the state of copies that are not in {place}. If the destination's settings changed, put them back. Otherwise start over.",
                folder.display()
            ),
            StartError::Behind {
                place,
                folder,
                position,
                saved,
            } => {
                write!(
                    f,
                    "{place} is behind the state in {}: it ",
                    folder.display()
                )?;
                match position {
                    Some(position) => write!(f, "is at {position}")?,
                    None => write!(f, "has no position")?,
                }
                write!(
                    f,
                    ", and the state at {saved}, for example after a restore of the destination. The changes in between are missing from it. Start over."
                )
            }
            StartError::OtherStream {
                holder,
                name,
                recorded,
                now,
            } => {
                match holder {
                    Holder::State(folder) => write!(f, "the state in {} is", folder.display())?,
                    Holder::Copies(place) => write!(f, "the copies in {place} are")?,
                }
                write!(
                    f,
                    " of a stream with {name} {recorded}, but the source has {name} {now}. Each pipeline needs its own `state_dir` and destination."
                )
            }
        }
    }
}

impl std::error::Error for StartError {}

impl StartsOver for StartError {
    fn starts_over(&self) -> bool {
        match self {
            StartError::StateLost { .. }
            | StartError::CopiesGone { .. }
            | StartError::Behind { .. } => true,
            // One of the two may be another pipeline's.
            StartError::OtherCopies { .. } | StartError::OtherStream { .. } => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::engine::fake::*;
    use Call::*;

    /// The steps of the fakes, as they end a message.
    const STEPS: &str = "\n  To start over, delete the state file, if it is there:\n    rm -f /srv/slip/state/state.redb\n  then in the destination:\n    DROP TABLE search.orders;\n  and on the source:\n    SELECT drop_the_slot('slot_a');";

    const T4: &str = "schema search has copies slip-stream made, but /srv/slip/state has no state for them. If the state folder was moved, point `state_dir` at it. Otherwise start over.";
    const T5: &str = "the state in /srv/slip/state belongs to other copies than the ones in schema search. Correct `state_dir` or the destination's settings. If both are this pipeline's, start over as \"Starting over\" in docs/postgres-destination-setup.md says.";
    const T6: &str = "/srv/slip/state has the state of copies that are not in schema search. If the destination's settings changed, put them back. Otherwise start over.";

    /// The pairing that `state_at` gives its state.
    const PAIRING: [u8; 16] = [7; 16];

    fn copies(slot: &str, pairing: [u8; 16]) -> Result<Option<Found<FakeError>>, FakeError> {
        Ok(Some(Found {
            names: names(slot),
            pairing: Ok(PairingId::from_bytes(pairing)),
        }))
    }

    /// A source whose slot is at 0/100, and a destination without copies.
    fn sides() -> (FakeSource, FakeDest) {
        let recorder = Recorder::new();
        let source = FakeSource::new(&recorder, 0x100);
        let mut dest = FakeDest::new(&recorder, None);
        dest.checked = Ok(Opened::NOTHING_FILLED);
        (source, dest)
    }

    /// The same with this pipeline's copies, which are at `position`.
    fn sides_at(position: u64) -> (FakeSource, FakeDest) {
        let (source, mut dest) = sides();
        dest.found = copies("slot_a", PAIRING);
        dest.checked = Ok(Opened::Current {
            position: Some(Position(position)),
        });
        (source, dest)
    }

    /// Starts, and gives what was called.
    async fn run(
        (mut source, mut dest): (FakeSource, FakeDest),
        state: Option<State>,
    ) -> (Result<Started, RunError>, Vec<Call>) {
        let recorder = source.recorder.clone();
        let dir = state_dir(&recorder, None);
        let stop = std::pin::pin!(std::future::pending());
        let started = start(&mut source, &mut dest, &dir, state, stop).await;
        let started = started.map(|started| started.expect("nothing stops it"));
        (started, recorder.made())
    }

    fn refused(started: Result<Started, RunError>) -> String {
        match started {
            Ok(_) => panic!("it started"),
            Err(error) => error.to_string(),
        }
    }

    /// The states and the copies all name this stream.
    #[tokio::test]
    async fn every_row_of_the_pairing_table() {
        // none, and none: a new pipeline
        let sides_ = sides();
        let (tables, models) = (
            sides_.0.plan.recorded_tables(),
            sides_.0.plan.recorded_models(),
        );
        let (started, calls) = run(sides_, None).await;
        let Started { state, opened } = started.unwrap();
        let new_pipeline = [Look, Begin, CheckCopies(true), Make, Open(true), Made];
        assert_eq!(calls, new_pipeline);
        assert_eq!(opened, Opened::NOTHING_FILLED);
        let saved = state.saved();
        assert_eq!(saved.names, names("slot_a"));
        assert_eq!((&saved.tables, &saved.models), (&tables, &models));
        assert_eq!(
            (saved.first, saved.position),
            (Position(0x100), Position(0x100))
        );
        assert!(saved.destination_made);

        // none, and copies: T4
        let (started, calls) = run(sides_at(0x300), None).await;
        assert_eq!(refused(started), format!("{T4}{STEPS}"));
        assert_eq!(calls, [Look]);

        // there, and copies with its pairing ID: go on
        let sides_ = sides_at(0x300);
        let state = state_at(&sides_.0, 0x200, None).await;
        let (started, calls) = run(sides_, Some(state)).await;
        let Started { state, opened } = started.unwrap();
        let goes_on = [
            Look,
            CheckCopies(false),
            CheckResume(0x200, Some(0x300)),
            Open(false),
        ];
        assert_eq!(calls, goes_on);
        assert_eq!(opened.position(), Some(Position(0x300)));
        assert_eq!(state.saved().pairing, PairingId::from_bytes(PAIRING));
        // It jumps nowhere.
        assert_eq!(state.saved().position, Position(0x200));

        // The run that made them died before it could note that.
        let sides_ = sides_at(0x300);
        let state = unmade_state_at(&sides_.0, 0x200, None).await;
        let (started, calls) = run(sides_, Some(state)).await;
        assert!(started.unwrap().state.saved().destination_made);
        assert_eq!(calls, [&goes_on[..], &[Made]].concat());

        // there, and copies with another: T5
        for made in [true, false] {
            let (source, mut dest) = sides_at(0x300);
            dest.found = copies("slot_a", [8; 16]);
            let state = match made {
                true => state_at(&source, 0x200, None).await,
                false => unmade_state_at(&source, 0x200, None).await,
            };
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), T5);
            assert_eq!(calls, [Look]);
        }

        // there with its destination made, and none: T6
        let sides_ = sides();
        let state = state_at(&sides_.0, 0x100, None).await;
        let (started, calls) = run(sides_, Some(state)).await;
        assert_eq!(refused(started), format!("{T6}{STEPS}"));
        assert_eq!(calls, [Look]);

        // there before that, and none: a new pipeline in its place
        let sides_ = sides();
        let state = unmade_state_at(&sides_.0, 0x50, None).await;
        let (started, calls) = run(sides_, Some(state)).await;
        let state = started.unwrap().state;
        assert_eq!(
            calls,
            [Look, Begin, CheckCopies(true), MakeAgain, Open(true), Made]
        );
        assert_ne!(state.saved().pairing, PairingId::from_bytes(PAIRING));
        assert_eq!(state.saved().first, Position(0x100));
        assert!(state.saved().destination_made);
    }

    #[tokio::test]
    async fn other_names_are_told_before_anything_else() {
        let state = |recorded: &str| {
            format!(
                "the state in /srv/slip/state is of a stream with slot {recorded}, but the source has slot slot_a. Each pipeline needs its own `state_dir` and destination."
            )
        };
        let copies_ = |recorded: &str| {
            format!(
                "the copies in schema search are of a stream with slot {recorded}, but the source has slot slot_a. Each pipeline needs its own `state_dir` and destination."
            )
        };
        // An earlier slip-stream made the copies: starting over would be the way on, were
        // they this pipeline's.
        let earlier = |slot: &str| {
            Ok(Some(Found {
                names: names(slot),
                pairing: Err(FakeError { starts_over: true }),
            }))
        };
        let cases = [
            // each with something else that would be told
            (Some("slot_b"), Ok(None), state("slot_b")),
            (Some("slot_b"), copies("slot_a", [8; 16]), state("slot_b")),
            (Some("slot_b"), copies("slot_c", [8; 16]), state("slot_b")),
            (Some("slot_b"), earlier("slot_a"), state("slot_b")),
            (Some("slot_a"), copies("slot_c", [8; 16]), copies_("slot_c")),
            (Some("slot_a"), earlier("slot_c"), copies_("slot_c")),
            (None, copies("slot_c", PAIRING), copies_("slot_c")),
            (None, earlier("slot_c"), copies_("slot_c")),
        ];
        for (slot, found, expected) in cases {
            let (mut source, mut dest) = sides();
            dest.found = found;
            let state = match slot {
                Some(slot) => {
                    source.names = names(slot);
                    let state = state_at(&source, 0x100, None).await;
                    source.names = names("slot_a");
                    Some(state)
                }
                None => None,
            };
            let (started, calls) = run((source, dest), state).await;
            assert_eq!(refused(started), expected);
            assert_eq!(calls, [Look]);
        }

        // With the names of this stream, it is the way on.
        let (source, mut dest) = sides();
        dest.found = earlier("slot_a");
        let (started, calls) = run((source, dest), None).await;
        assert_eq!(refused(started), format!("fake failure{STEPS}"));
        assert_eq!(calls, [Look]);
    }

    #[test]
    fn every_message_reads_as_specified() {
        let place = || "schema search".to_string();
        let folder = || PathBuf::from("/srv/slip/state");
        let behind = |position| StartError::Behind {
            place: place(),
            folder: folder(),
            position,
            saved: Position(0x300),
        };
        let other = |holder, name: &str, recorded: &str, now: &str| StartError::OtherStream {
            holder,
            name: name.into(),
            recorded: recorded.into(),
            now: now.into(),
        };
        let cases = [
            (
                StartError::StateLost {
                    place: place(),
                    folder: folder(),
                },
                T4,
                true,
            ),
            (
                StartError::OtherCopies {
                    place: place(),
                    folder: folder(),
                },
                T5,
                false,
            ),
            (
                StartError::CopiesGone {
                    place: place(),
                    folder: folder(),
                },
                T6,
                true,
            ),
            (
                behind(Some(Position(0x200))),
                "schema search is behind the state in /srv/slip/state: it is at 0/200, and the state at 0/300, for example after a restore of the destination. The changes in between are missing from it. Start over.",
                true,
            ),
            (
                behind(None),
                "schema search is behind the state in /srv/slip/state: it has no position, and the state at 0/300, for example after a restore of the destination. The changes in between are missing from it. Start over.",
                true,
            ),
            (
                other(Holder::State(folder()), "database", "shop", "app"),
                "the state in /srv/slip/state is of a stream with database shop, but the source has database app. Each pipeline needs its own `state_dir` and destination.",
                false,
            ),
            (
                other(Holder::Copies(place()), "slot", "(none)", "slot_a"),
                "the copies in schema search are of a stream with slot (none), but the source has slot slot_a. Each pipeline needs its own `state_dir` and destination.",
                false,
            ),
        ];
        for (error, text, starts_over) in cases {
            assert_eq!(error.to_string(), text);
            assert_eq!(error.starts_over(), starts_over, "{text}");
        }
    }

    /// T5 and T8 are in the tests above. These are the steps of an error that came
    /// before anything was paired.
    #[tokio::test]
    async fn messages_about_another_pipeline_have_no_steps() {
        let steps = || StartOver {
            state: "/srv/slip/state/state.redb".into(),
            destination: "in the destination:\n    DROP TABLE search.orders;".into(),
            source: "on the source:\n    SELECT drop_the_slot('slot_a');".into(),
        };
        let stream = |server: &str, slot: &str| {
            let mut names = names(slot);
            names.0.insert(0, ("system_id".into(), server.into()));
            names
        };
        let saved = state_at(&sides().0, 0x100, None).await.saved().clone();
        let state = |server: &str, slot: &str| {
            let names = stream(server, slot);
            Some(Saved {
                names,
                ..saved.clone()
            })
        };
        let copies = |server: &str, slot: &str, pairing: Result<[u8; 16], FakeError>| {
            Some(Found {
                names: stream(server, slot),
                pairing: pairing.map(PairingId::from_bytes),
            })
        };
        let earlier = || Err(FakeError { starts_over: true });
        // Earlier copies name their table too.
        let mut with_table = copies("7555", "slot_a", earlier());
        let names = &mut with_table.as_mut().unwrap().names;
        names.0.push(("table".into(), "public.orders".into()));

        let ours = || state("7555", "slot_a");
        let our_copies = || copies("7555", "slot_a", Ok(PAIRING));
        for (what, state, copies, printed) in [
            ("nothing", None, None, true),
            ("our state", ours(), None, true),
            ("our copies", None, our_copies(), true),
            ("both", ours(), our_copies(), true),
            ("our earlier copies", None, with_table, true),
            ("another slot's state", state("7555", "slot_b"), None, false),
            (
                "another slot's state, our copies",
                state("7555", "slot_b"),
                our_copies(),
                false,
            ),
            (
                "another slot's copies",
                None,
                copies("7555", "slot_b", Ok(PAIRING)),
                false,
            ),
            (
                "our state, another slot's copies",
                ours(),
                copies("7555", "slot_b", Ok(PAIRING)),
                false,
            ),
            (
                "another slot's state and copies",
                state("7555", "slot_b"),
                copies("7555", "slot_b", Ok(PAIRING)),
                false,
            ),
            // The database and the slot have the same names there.
            (
                "another server's state",
                state("7556", "slot_a"),
                None,
                false,
            ),
            (
                "another server's state, our copies",
                state("7556", "slot_a"),
                our_copies(),
                false,
            ),
            (
                "another server's copies",
                None,
                copies("7556", "slot_a", Ok(PAIRING)),
                false,
            ),
            (
                "our state, another server's copies",
                ours(),
                copies("7556", "slot_a", Ok(PAIRING)),
                false,
            ),
            (
                "another server's state and copies",
                state("7556", "slot_a"),
                copies("7556", "slot_a", Ok(PAIRING)),
                false,
            ),
            // T5
            (
                "our state, the copies of another run",
                ours(),
                copies("7555", "slot_a", Ok([8; 16])),
                false,
            ),
            (
                "our state, earlier copies",
                ours(),
                copies("7555", "slot_a", earlier()),
                false,
            ),
        ] {
            let ours = stream("7555", "slot_a");
            assert_eq!(
                steps_if_ours(&ours, state.as_ref(), copies.as_ref(), steps()),
                printed.then(steps),
                "{what}"
            );
        }
    }

    #[tokio::test]
    async fn a_destination_without_a_position_is_behind_a_state_that_moved() {
        let behind = |it: &str| {
            format!(
                "schema search is behind the state in /srv/slip/state: it {it}, and the state at 0/200, for example after a restore of the destination. The changes in between are missing from it. Start over.{STEPS}"
            )
        };
        let without = Opened::CatchingUp {
            fill_end: Position(0x150),
            position: None,
        };
        let at = |position| Opened::Current {
            position: Some(Position(position)),
        };
        for (first, checked, expected) in [
            (0x100, without.clone(), Some(behind("has no position"))),
            (
                0x100,
                Opened::NOTHING_FILLED,
                Some(behind("has no position")),
            ),
            (0x100, at(0x1FF), Some(behind("is at 0/1FF"))),
            (0x100, at(0x200), None),
            // The state is still where the pipeline began.
            (0x200, without, None),
            (0x200, Opened::NOTHING_FILLED, None),
        ] {
            let (mut source, mut dest) = sides_at(0x200);
            let mut state = state_at(&source, first, None).await;
            if first < 0x200 {
                let records = source.remember(Position(0x200));
                state.save(Position(0x200), records).await.unwrap();
            }
            source.recorder.clear();
            let position = checked.position().map(|position| position.0);
            dest.checked = Ok(checked);
            let (started, calls) = run((source, dest), Some(state)).await;
            match expected {
                Some(expected) => {
                    assert_eq!(refused(started), expected);
                    assert_eq!(calls, [Look, CheckCopies(false)]);
                }
                None => {
                    assert!(started.is_ok(), "{first:x}");
                    let resumed = CheckResume(0x200, position);
                    assert_eq!(calls, [Look, CheckCopies(false), resumed, Open(false)]);
                }
            }
        }
    }

    /// The error of each side gets the steps when it says that they follow. When the
    /// destination cannot say whose copies it has, they never do.
    #[tokio::test]
    async fn a_refused_start_writes_nothing() {
        for starts_over in [true, false] {
            let error = FakeError { starts_over };
            let expected = match starts_over {
                true => format!("fake failure{STEPS}"),
                false => "fake failure".to_string(),
            };

            let (source, mut dest) = sides_at(0x300);
            dest.found = Err(error);
            let state = state_at(&source, 0x200, None).await;
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), "fake failure");
            assert_eq!(calls, [Look]);

            let (source, mut dest) = sides_at(0x300);
            dest.checked = Err(error);
            let state = state_at(&source, 0x200, None).await;
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), expected);
            assert_eq!(calls, [Look, CheckCopies(false)]);

            let (mut source, dest) = sides_at(0x300);
            source.refuses = Some(error);
            // Also what is only a note.
            let state = unmade_state_at(&source, 0x200, None).await;
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), expected);
            let asked = CheckResume(0x200, Some(0x300));
            assert_eq!(calls, [Look, CheckCopies(false), asked]);

            // A new pipeline has nothing to start over from.
            let (source, mut dest) = sides();
            dest.checked = Err(error);
            let (started, calls) = run((source, dest), None).await;
            assert_eq!(refused(started), "fake failure");
            assert_eq!(calls, [Look, Begin, CheckCopies(true)]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_source_is_asked_ends_the_start() {
        let (mut source, mut dest) = sides_at(0x300);
        source.resume_takes = Duration::from_secs(3600);
        let state = state_at(&source, 0x200, None).await;
        let recorder = source.recorder.clone();
        let dir = state_dir(&recorder, None);
        let stop = std::pin::pin!(tokio::time::sleep(Duration::from_millis(300)));
        let started = start(&mut source, &mut dest, &dir, Some(state), stop).await;
        assert!(matches!(started, Ok(None)));
        let asked = CheckResume(0x200, Some(0x300));
        assert_eq!(
            recorder.calls(),
            [(0, Look), (0, CheckCopies(false)), (0, asked)]
        );
    }
}
