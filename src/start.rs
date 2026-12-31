//! Starting: whose the state and the copies are, whether they belong together, whether
//! the models and tables are still the ones they were made from, and whether the stream
//! can go on from them. A new pipeline is made here too.

// A start ends with one `RunError`, once, so its size costs nothing.
#![expect(clippy::result_large_err)]

use std::fmt;
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;

use crate::config::names::quote_ident;
use crate::dest::{ColumnRefused, Destination, Found, OpenError, Opening, Reached, Standing};
use crate::model::{Expr, ModelsChanged, Plan, TableChanged};
use crate::pairing::PairingId;
use crate::position::Position;
use crate::run::{Failed, RunError};
use crate::source::{Resume, ResumeError, Source, StreamNames};
use crate::start_over::{StartOver, StartsOver};
use crate::state::{self, FirstCopy, NewPipeline, Opened, Saved, State, StateDir, StateError};

/// A pipeline that is ready to go on.
pub struct Started {
    pub state: State,
    /// How far the destination is.
    pub reached: Reached,
}

/// Pairs `state`, the one in `dir`, with the destination's copies, and lets each side
/// judge whether they can go on. Makes a new pipeline when there is neither. Until it is
/// known that nothing is wrong, nothing is written but a new pipeline's state file, which the
/// next start replaces if this one ends there.
///
/// `None` means that `stop` came while the source was asked, which can take long. Nothing
/// else here is dropped for it, because a save must not be.
pub async fn start<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    dir: &StateDir,
    state: Option<Opened>,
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
        of_another(state.whose().0, Holder::State(folder))
    });
    let in_copies = found
        .as_ref()
        .and_then(|found| of_another(&found.names, Holder::Copies(dest.place())));
    if let Some(error) = in_state.or(in_copies) {
        return Err(RunError::new(error, Failed::Start, None));
    }

    let (place, folder) = (dest.place(), dir.path().to_path_buf());
    let refused = match (state, found.map(|found| found.pairing)) {
        (None, Some(Ok(_))) => StartError::StateLost { place, folder },
        (None, Some(Err(error))) => {
            return Err(refuse(error, Failed::destination, dir, source, dest));
        }
        // Copies whose pairing cannot be told never had this state, whatever made them.
        (Some(state), Some(pairing)) if pairing.as_ref().ok() != Some(&state.whose().1) => {
            StartError::OtherCopies { place, folder }
        }
        (Some(Opened::Older(older)), _) => StartError::OlderState {
            path: state::file_in(dir.path()),
            format: older.format,
        },
        (Some(Opened::State(state)), Some(_)) => {
            return resume(source, dest, dir, state, stop).await;
        }
        (Some(Opened::State(state)), None) => match state.saved().destination_made {
            true => StartError::CopiesGone { place, folder },
            false => return make(source, dest, dir, Some(state), stop).await,
        },
        (None, None) => return make(source, dest, dir, None, stop).await,
    };
    Err(refuse(refused, Failed::Start, dir, source, dest))
}

/// The start ends with `error`, which `what` makes a failure of. It is known that the
/// state and the copies carry this stream's names, so the steps follow if it says so.
fn refuse<E: StartsOver>(
    error: E,
    what: impl FnOnce(E) -> Failed,
    dir: &StateDir,
    source: &impl Source,
    dest: &impl Destination,
) -> RunError {
    RunError::new(error, what, Some(StartOver::of(dir, source, dest)))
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
    if let Err(changed) = compare(&plan, state.saved(), dest.place()) {
        return Err(refuse(changed, Failed::Start, dir, source, dest));
    }
    let opening = Opening {
        pairing: state.saved().pairing,
        names: &names,
        copies: &plan.copies(),
        standing: standing(state.saved()),
    };
    let reached = match dest.check(&opening).await {
        Ok(reached) => reached,
        Err(OpenError::Other(error)) => {
            return Err(refuse(error, Failed::destination, dir, source, dest));
        }
        Err(OpenError::Column(refused)) => {
            let refused = column_refused(&plan, refused);
            return Err(refuse(refused, Failed::Start, dir, source, dest));
        }
    };
    if let Err(behind) = compare_reached(source, &reached, state.saved(), dest.place(), dir) {
        return Err(refuse(behind, Failed::Start, dir, source, dest));
    }
    match can_stream(source, &state, reached.position, stop).await {
        Ok(true) => {}
        Ok(false) => return Ok(None),
        Err(ResumeError::Source(error)) => {
            return Err(refuse(error, Failed::source, dir, source, dest));
        }
        Err(ResumeError::State(error)) => return Err(RunError::from(error)),
    }
    if let Err(error) = dest.open(&opening).await {
        return Err(refuse(error, Failed::destination, dir, source, dest));
    }
    // A run may have died after it made the copies, before it could note that.
    if !state.saved().destination_made {
        state.destination_made().await?;
    }
    Ok(Some(Started { state, reached }))
}

/// Whether the source can stream from where `state` is, with a destination that is at
/// `destination`. False when `stop` came first: the source may wait for itself, if it is only
/// behind.
async fn can_stream<S: Source>(
    source: &mut S,
    state: &State,
    destination: Option<Position>,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<bool, ResumeError<S::Error>> {
    let records = state.records();
    let resume = Resume {
        saved: state.saved().position,
        destination,
        records: &records,
    };
    tokio::select! {
        biased;
        () = stop => Ok(false),
        judged = source.check_resume(&resume) => judged.map(|()| true),
    }
}

/// T9 and T10: whether the models and the tables they read are still the ones that the
/// copies in `place` were made from.
fn compare(plan: &Plan, saved: &Saved, place: String) -> Result<(), StartError> {
    plan.compare_models(&saved.models)
        .map_err(|changed| StartError::ModelsChanged { place, changed })?;
    plan.compare_tables(&saved.tables)
        .map_err(|changed| StartError::TableChanged { changed })
}

/// Where the state stands, for the destination.
fn standing(saved: &Saved) -> Standing {
    let flush = saved.flush;
    match saved.first_copy {
        // Before the copies are written it has none of their rows, at flush 0.
        FirstCopy::Read | FirstCopy::CatchUp { .. } | FirstCopy::Write => {
            Standing::Filling { flush }
        }
        FirstCopy::Written { end, .. } => Standing::Filled {
            flush,
            fill_end: end,
            saved: saved.position,
        },
    }
}

/// T7 and T11: whether the destination has everything that the state says it has, and nothing
/// that no run with this state can have written.
fn compare_reached(
    source: &impl Source,
    reached: &Reached,
    saved: &Saved,
    place: String,
    dir: &StateDir,
) -> Result<(), StartError> {
    let folder = dir.path().to_path_buf();
    if let Some(flush) = reached.flush.filter(|flush| *flush < saved.flush) {
        return Err(StartError::BehindInFill {
            place,
            folder,
            flush,
            saved: saved.flush,
        });
    }
    if is_older(saved, reached) {
        return Err(StartError::OlderThanCopies { place, folder });
    }
    // Until the copies are written, the saved position is only the mirrors'.
    let FirstCopy::Written { at, .. } = saved.first_copy else {
        return Ok(());
    };
    // Without a position the copies are as they were written.
    if reached.position.unwrap_or(at) < saved.position {
        return Err(StartError::Behind {
            place,
            folder,
            position: reached.position.map(|position| source.show(position)),
            saved: source.show(saved.position),
        });
    }
    Ok(())
}

/// T11: whether the state is from before the copies got what they hold. The state is saved
/// before the first of them gets a row, and again after the last row and before any of them
/// gets a position. So a run that was killed leaves none of this.
fn is_older(saved: &Saved, reached: &Reached) -> bool {
    if reached.cuts_back {
        return false;
    }
    let has_position = reached.position.is_some();
    match saved.first_copy {
        // Rows that are gone since then would stay: the copies get rows here, and lose none.
        FirstCopy::Read | FirstCopy::CatchUp { .. } => has_position || reached.flush > Some(0),
        // Rows would be written as they were before that position. With every table written there
        // are none left, and the changes up to there go into the mirrors alone.
        FirstCopy::Write => has_position && saved.written.iter().any(|table| !table.done),
        FirstCopy::Written { .. } => false,
    }
}

/// D22: the destination knows what it lacks for a column, and the plan what the model can
/// do about it.
fn column_refused(plan: &Plan, refused: ColumnRefused) -> StartError {
    let model = &plan.models[refused.copy];
    let output = &model.outputs[refused.column];
    let column = match &output.expr {
        Expr::Column(column) => column,
        // An enum that is computed, from a column that is one.
        _ => &output.spec.name,
    };
    StartError::ColumnRefused {
        model: model.name.clone(),
        column: column.clone(),
        casts_to_text: output.casts_to_text,
        reason: refused.reason,
        step: refused.step,
    }
}

/// Makes a new pipeline, in place of the one in `state` if there is one: that one's
/// destination was never made. A run that dies between two of the steps leaves what the
/// next start can go on from, and so does one that ends here.
///
/// The source is asked too. One that has crashed can be behind the position that the stream
/// begins at, and what is read from it then lacks changes that never come again.
async fn make<S: Source, D: Destination>(
    source: &mut S,
    dest: &mut D,
    dir: &StateDir,
    state: Option<State>,
    stop: Pin<&mut impl Future<Output = ()>>,
) -> Result<Option<Started>, RunError> {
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
        copies: &plan.copies(),
        standing: Standing::New,
    };
    // There is nothing yet to start over from.
    let destination = |error| RunError::new(error, Failed::destination, None);
    let reached = dest.check(&opening).await.map_err(|error| match error {
        OpenError::Other(error) => destination(error),
        OpenError::Column(refused) => {
            RunError::new(column_refused(&plan, refused), Failed::Start, None)
        }
    })?;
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
    match can_stream(source, &state, None, stop).await {
        Ok(true) => {}
        Ok(false) => return Ok(None),
        // The destination has nothing yet, so the steps would have nothing to delete there.
        Err(ResumeError::Source(error)) => return Err(RunError::new(error, Failed::source, None)),
        Err(ResumeError::State(error)) => return Err(RunError::from(error)),
    }
    dest.open(&opening).await.map_err(destination)?;
    state.destination_made().await?;
    Ok(Some(Started { state, reached }))
}

/// `steps`, unless they could delete another pipeline's state or copies: `None` when the
/// state or the copies carry other names than `names`, or when both are there and are not
/// a pair (T5). `names` must be all that the stream is called, its server too. `state` is
/// whose the state file is, as `Opened::whose` has it.
pub fn steps_if_ours<E>(
    names: &StreamNames,
    state: Option<(&StreamNames, PairingId)>,
    copies: Option<&Found<E>>,
    steps: StartOver,
) -> Option<StartOver> {
    let is_ours = |recorded: &StreamNames| names.difference(recorded).is_none();
    let ours = state.is_none_or(|(names, _)| is_ours(names))
        && copies.is_none_or(|copies| is_ours(&copies.names));
    let paired = match (state, copies) {
        // Copies of an earlier slip-stream have no state.
        (Some((_, pairing)), Some(copies)) => matches!(&copies.pairing, Ok(id) if *id == pairing),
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
    /// T3: an earlier slip-stream wrote the state file.
    OlderState { path: PathBuf, format: u32 },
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
        position: Option<String>,
        saved: String,
    },
    /// T7, for the rows of the first copy.
    BehindInFill {
        place: String,
        folder: PathBuf,
        /// The last flush that the destination has, and the state.
        flush: u64,
        saved: u64,
    },
    /// T11
    OlderThanCopies { place: String, folder: PathBuf },
    /// T8
    OtherStream {
        holder: Holder,
        name: String,
        recorded: String,
        now: String,
    },
    /// T9
    ModelsChanged {
        place: String,
        changed: ModelsChanged,
    },
    /// T10
    TableChanged { changed: TableChanged },
    /// D22: the destination cannot hold a column as it is.
    ColumnRefused {
        model: String,
        column: String,
        /// Whether the model can select the column's text instead.
        casts_to_text: bool,
        /// As `ColumnRefused` has them.
        reason: String,
        step: String,
    },
}

impl fmt::Display for StartError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            StartError::OlderState { path, format } => write!(
                f,
                "the state file {} was written by an earlier slip-stream (format {format}), which kept no mirrors of the source's tables. Start over.",
                path.display()
            ),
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
            StartError::BehindInFill {
                place,
                folder,
                flush,
                saved,
            } => write!(
                f,
                "{place} is behind the state in {}: it has flush {flush} of the first copy, and the state flush {saved}, for example after a restore of the destination. Rows are missing from it. Start over.",
                folder.display()
            ),
            StartError::OlderThanCopies { place, folder } => write!(
                f,
                "the state in {} is older than the copies in {place}, for example after an older state file was put back. Rows that changed since then would go back to what they were. Start over.",
                folder.display()
            ),
            StartError::ModelsChanged { place, changed } => write!(
                f,
                "the models are not the ones the copies in {place} were made from:{changed}\n  Put the model files back as they were, or start over."
            ),
            StartError::TableChanged { changed } => write!(
                f,
                "{changed}. The copies may hold rows that no longer match."
            ),
            StartError::ColumnRefused {
                model,
                column,
                casts_to_text,
                reason,
                step,
            } => {
                write!(
                    f,
                    "column {column}, which model {model} selects, {reason}. {step}\n  or "
                )?;
                match casts_to_text {
                    true => write!(f, "have the model select {}::text", quote_ident(column)),
                    false => write!(f, "leave the column out of the model"),
                }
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
            StartError::OlderState { .. }
            | StartError::StateLost { .. }
            | StartError::CopiesGone { .. }
            | StartError::Behind { .. }
            | StartError::BehindInFill { .. }
            | StartError::OlderThanCopies { .. }
            | StartError::ModelsChanged { .. }
            | StartError::TableChanged { .. } => true,
            // One of the two may be another pipeline's.
            StartError::OtherCopies { .. } | StartError::OtherStream { .. } => false,
            // The destination can get what it lacks.
            StartError::ColumnRefused { .. } => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;
    use crate::change::ValueKind;
    use crate::engine::fake::*;
    use crate::position::at;
    use Call::*;

    /// The steps of the fakes, as they end a message.
    const STEPS: &str = "\n  To start over, delete the state file, if it is there:\n    rm -f /srv/slip/state/state.redb\n  then in the destination:\n    DROP TABLE search.orders;\n  and on the source:\n    SELECT drop_the_slot('slot_a');";

    const T3: &str = "the state file /srv/slip/state/state.redb was written by an earlier slip-stream (format 1), which kept no mirrors of the source's tables. Start over.";
    const T4: &str = "schema search has copies slip-stream made, but /srv/slip/state has no state for them. If the state folder was moved, point `state_dir` at it. Otherwise start over.";
    const T5: &str = "the state in /srv/slip/state belongs to other copies than the ones in schema search. Correct `state_dir` or the destination's settings. If both are this pipeline's, start over as \"Starting over\" in docs/postgres-destination-setup.md says.";
    const T6: &str = "/srv/slip/state has the state of copies that are not in schema search. If the destination's settings changed, put them back. Otherwise start over.";

    const T11: &str = "the state in /srv/slip/state is older than the copies in schema search, for example after an older state file was put back. Rows that changed since then would go back to what they were. Start over.";

    /// The pairing that `state_at` gives its state.
    const PAIRING: [u8; 16] = [7; 16];

    fn copies(slot: &str, pairing: [u8; 16]) -> Result<Option<Found<FakeError>>, FakeError> {
        Ok(Some(Found {
            names: names(slot),
            pairing: Ok(PairingId::from_bytes(pairing)),
        }))
    }

    /// A source whose slot is at 0x100, and a destination without copies.
    fn sides() -> (FakeSource, FakeDest) {
        let recorder = Recorder::new();
        let source = FakeSource::new(&recorder, 0x100);
        let mut dest = FakeDest::new(&recorder, None);
        dest.checked = Ok(Reached::default());
        (source, dest)
    }

    /// The same with this pipeline's copies, which are at `position` and have every flush
    /// that `state_of` has.
    fn sides_at(position: u64) -> (FakeSource, FakeDest) {
        let (source, mut dest) = sides();
        dest.found = copies("slot_a", PAIRING);
        dest.checked = reached(Some(position), Some(2));
        (source, dest)
    }

    fn reached(position: Option<u64>, flush: Option<u64>) -> Result<Reached, OpenError<FakeError>> {
        Ok(Reached {
            position: position.map(at),
            flush,
            cuts_back: false,
        })
    }

    /// The state of such copies, which were written where it is saved, at `saved`, with flush
    /// 2. They go live at 0x180.
    async fn state_of(source: &FakeSource, saved: u64) -> State {
        filled(state_at(source, saved, None).await, source).await
    }

    /// The same before it is noted that the destination has its copies.
    async fn unmade_state_of(source: &FakeSource, saved: u64) -> State {
        filled(unmade_state_at(source, saved, None).await, source).await
    }

    async fn filled(mut state: State, source: &FakeSource) -> State {
        write_copies(&mut state, source, 2, 0x180).await;
        state
    }

    /// The check that a start with `state_of` asks for.
    fn check_filled(saved: u64) -> Call {
        CheckCopies(Standing::Filled {
            flush: 2,
            fill_end: at(0x180),
            saved: at(saved),
        })
    }

    /// The one for new copies.
    const CHECK_NEW: Call = CheckCopies(Standing::New);

    /// What a new pipeline with its source at 0x100 calls when it takes the place of one whose
    /// destination was never made.
    const MADE_AGAIN: [Call; 7] = [
        Look,
        Begin,
        CHECK_NEW,
        MakeAgain,
        CheckResume(0x100, None),
        Open(true),
        Made,
    ];

    /// Starts, and gives what was called.
    async fn run(
        (source, dest): (FakeSource, FakeDest),
        state: Option<State>,
    ) -> (Result<Started, RunError>, Vec<Call>) {
        run_with((source, dest), state.map(Opened::State)).await
    }

    /// The same with a state file of any format.
    async fn run_with(
        (mut source, mut dest): (FakeSource, FakeDest),
        state: Option<Opened>,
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
        let Started { state, reached } = started.unwrap();
        let new_pipeline = [
            Look,
            Begin,
            CHECK_NEW,
            Make,
            CheckResume(0x100, None),
            Open(true),
            Made,
        ];
        assert_eq!(calls, new_pipeline);
        assert_eq!(reached, Reached::default());
        let saved = state.saved();
        assert_eq!(saved.names, names("slot_a"));
        assert_eq!((&saved.tables, &saved.models), (&tables, &models));
        assert_eq!(saved.first_copy, FirstCopy::Read);
        assert_eq!(saved.position, at(0x100));
        assert!(saved.destination_made);

        // none, and copies: T4
        let (started, calls) = run(sides_at(0x300), None).await;
        assert_eq!(refused(started), format!("{T4}{STEPS}"));
        assert_eq!(calls, [Look]);

        // there, and copies with its pairing ID: go on
        let sides_ = sides_at(0x300);
        let state = state_of(&sides_.0, 0x200).await;
        let (started, calls) = run(sides_, Some(state)).await;
        let Started { state, reached } = started.unwrap();
        let goes_on = [
            Look,
            check_filled(0x200),
            CheckResume(0x200, Some(0x300)),
            Open(false),
        ];
        assert_eq!(calls, goes_on);
        assert_eq!(reached.position, Some(at(0x300)));
        assert_eq!(state.saved().pairing, PairingId::from_bytes(PAIRING));
        // It jumps nowhere.
        assert_eq!(state.saved().position, at(0x200));

        // The run that made them died before it could note that.
        let sides_ = sides_at(0x300);
        let state = unmade_state_of(&sides_.0, 0x200).await;
        let (started, calls) = run(sides_, Some(state)).await;
        assert!(started.unwrap().state.saved().destination_made);
        assert_eq!(calls, [&goes_on[..], &[Made]].concat());

        // there, and copies with another: T5
        for made in [true, false] {
            let (source, mut dest) = sides_at(0x300);
            dest.found = copies("slot_a", [8; 16]);
            let state = match made {
                true => state_of(&source, 0x200).await,
                false => unmade_state_of(&source, 0x200).await,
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
        assert_eq!(calls, MADE_AGAIN);
        assert_ne!(state.saved().pairing, PairingId::from_bytes(PAIRING));
        assert_eq!(state.saved().position, at(0x100));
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
        let behind = |position: Option<&str>| StartError::Behind {
            place: place(),
            folder: folder(),
            position: position.map(String::from),
            saved: "0/300".to_string(),
        };
        let refused_column = |casts_to_text| {
            StartError::ColumnRefused {
            model: "orders".into(),
            column: "Tags".into(),
            casts_to_text,
            reason: "needs the type hstore from the extension hstore, which the destination postgres@db:5432/search does not have".into(),
            step: "Install it there:\n  CREATE EXTENSION hstore;".into(),
        }
        };
        let other = |holder, name: &str, recorded: &str, now: &str| StartError::OtherStream {
            holder,
            name: name.into(),
            recorded: recorded.into(),
            now: now.into(),
        };
        let cases = [
            (
                StartError::OlderState {
                    path: "/srv/slip/state/state.redb".into(),
                    format: 1,
                },
                T3,
                true,
            ),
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
                behind(Some("0/200")),
                "schema search is behind the state in /srv/slip/state: it is at 0/200, and the state at 0/300, for example after a restore of the destination. The changes in between are missing from it. Start over.",
                true,
            ),
            (
                behind(None),
                "schema search is behind the state in /srv/slip/state: it has no position, and the state at 0/300, for example after a restore of the destination. The changes in between are missing from it. Start over.",
                true,
            ),
            (
                StartError::BehindInFill {
                    place: place(),
                    folder: folder(),
                    flush: 7,
                    saved: 12,
                },
                "schema search is behind the state in /srv/slip/state: it has flush 7 of the first copy, and the state flush 12, for example after a restore of the destination. Rows are missing from it. Start over.",
                true,
            ),
            (
                StartError::OlderThanCopies {
                    place: place(),
                    folder: folder(),
                },
                T11,
                true,
            ),
            (
                StartError::ModelsChanged {
                    place: place(),
                    changed: ModelsChanged {
                        edited: vec!["Order Lines".into()],
                        added: vec!["b".into(), "c".into()],
                        removed: vec!["orders".into()],
                    },
                },
                "the models are not the ones the copies in schema search were made from:\n  edited: Order Lines\n  added: b, c\n  removed: orders\n  Put the model files back as they were, or start over.",
                true,
            ),
            (
                StartError::TableChanged {
                    changed: TableChanged {
                        table: "public.orders".into(),
                        difference: "column `n` was integer and is now bigint".into(),
                    },
                },
                "public.orders changed on the source since the copies were made: column `n` was integer and is now bigint. The copies may hold rows that no longer match.",
                true,
            ),
            (
                refused_column(true),
                "column Tags, which model orders selects, needs the type hstore from the extension hstore, which the destination postgres@db:5432/search does not have. Install it there:\n  CREATE EXTENSION hstore;\n  or have the model select \"Tags\"::text",
                false,
            ),
            (
                refused_column(false),
                "column Tags, which model orders selects, needs the type hstore from the extension hstore, which the destination postgres@db:5432/search does not have. Install it there:\n  CREATE EXTENSION hstore;\n  or leave the column out of the model",
                false,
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
    #[test]
    fn messages_about_another_pipeline_have_no_steps() {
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
        let state =
            |server: &str, slot: &str| Some((stream(server, slot), PairingId::from_bytes(PAIRING)));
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
            let state = state.as_ref().map(|(names, pairing)| (names, *pairing));
            assert_eq!(
                steps_if_ours(&ours, state, copies.as_ref(), steps()),
                printed.then(steps),
                "{what}"
            );
        }
    }

    /// Where the state is when a start finds it, for T7 and T11.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum In {
        Reading,
        CatchingUp,
        Writing,
        /// Every table is, and the end of that is not saved.
        EveryRowWritten,
        /// The copies are written, and nothing is saved since.
        Written,
        /// They were written before the saved position.
        Streaming,
    }

    const EVERY_STEP: [In; 6] = [
        In::Reading,
        In::CatchingUp,
        In::Writing,
        In::EveryRowWritten,
        In::Written,
        In::Streaming,
    ];

    /// A state in this step, saved at 0x200, with `flush` flushes. The pipeline began at
    /// 0x100, and in the last step the copies were written there too.
    async fn state_in(step: In, source: &mut FakeSource, flush: u64) -> State {
        let mut state = state_at(source, 0x100, None).await;
        // The destination had everything then. What it has now, `dest.checked` says.
        source.recorder.reached(at(0x200));
        source.recorder.flushed(flush);
        let records = source.remember(at(0x200));
        if step == In::Streaming {
            write_copies(&mut state, source, flush, 0x180).await;
        }
        if step != In::Reading {
            // Reading does not move the saved position.
            state.save(at(0x200), records).await.unwrap();
        }
        match step {
            In::Reading | In::Streaming => {}
            In::CatchingUp => state.read_ended(at(0x300)).await.unwrap(),
            In::Writing | In::EveryRowWritten => {
                state.read_ended(at(0x200)).await.unwrap();
                state.caught_up().await.unwrap();
                // Never the last table before.
                let last = state.saved().written.len() - 1;
                for place in 0..=last {
                    let mut written = state.saved().written[place].clone();
                    written.done = step == In::EveryRowWritten || place < last;
                    state.rows_written(flush, place, written).await.unwrap();
                }
            }
            In::Written => write_copies(&mut state, source, flush, 0x180).await,
        }
        source.recorder.clear();
        state
    }

    /// The check that a start with such a state asks for, and where that is saved.
    fn check_in(step: In, flush: u64) -> (Call, u64) {
        let saved = if step == In::Reading { 0x100 } else { 0x200 };
        let standing = match step {
            In::Reading | In::CatchingUp => Standing::Filling { flush: 0 },
            In::Writing | In::EveryRowWritten => Standing::Filling { flush },
            In::Written | In::Streaming => Standing::Filled {
                flush,
                fill_end: at(0x180),
                saved: at(saved),
            },
        };
        (CheckCopies(standing), saved)
    }

    #[tokio::test]
    async fn a_destination_behind_the_saved_position_is_t7_once_the_copies_are_written() {
        let behind = |it: &str| {
            format!(
                "schema search is behind the state in /srv/slip/state: it {it}, and the state at at 0x200, for example after a restore of the destination. The changes in between are missing from it. Start over.{STEPS}"
            )
        };
        // The others are for T11.
        for step in [In::EveryRowWritten, In::Written, In::Streaming] {
            let written = step != In::EveryRowWritten;
            for (position, expected) in [
                // It has the copies as they were written.
                (
                    None,
                    (step == In::Streaming).then(|| behind("has no position")),
                ),
                (Some(0x1FF), written.then(|| behind("is at at 0x1FF"))),
                (Some(0x200), None),
            ] {
                let (mut source, mut dest) = sides_at(0x200);
                let state = state_in(step, &mut source, 2).await;
                dest.checked = reached(position, Some(2));
                let (started, calls) = run((source, dest), Some(state)).await;
                let (check, saved) = check_in(step, 2);
                match expected {
                    Some(expected) => {
                        assert_eq!(refused(started), expected, "{step:?}");
                        assert_eq!(calls, [Look, check]);
                    }
                    None => {
                        assert!(started.is_ok(), "{step:?} {position:x?}");
                        let resumed = CheckResume(saved, position);
                        assert_eq!(calls, [Look, check, resumed, Open(false)]);
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn a_destination_with_fewer_flushes_is_t7() {
        let behind = |flush: u64| {
            format!(
                "schema search is behind the state in /srv/slip/state: it has flush {flush} of the first copy, and the state flush 2, for example after a restore of the destination. Rows are missing from it. Start over.{STEPS}"
            )
        };
        for step in EVERY_STEP {
            // The state has none until rows are written, so none can be missing. That there are
            // some is T11.
            let has_some = !matches!(step, In::Reading | In::CatchingUp);
            for (flush, expected) in [
                (Some(0), has_some.then(|| behind(0))),
                // Before its position is told, which it has lost too.
                (Some(1), has_some.then(|| behind(1))),
                (Some(2), None),
                // A run died before the state had its last one.
                (Some(3), None),
                // It has them all, and cannot say their number.
                (None, None),
            ] {
                if !has_some && flush > Some(0) {
                    continue;
                }
                let (mut source, mut dest) = sides_at(0x200);
                let state = state_in(step, &mut source, 2).await;
                // Only the last step needs more than the copies as they were written.
                let position = (step == In::Streaming && expected.is_none()).then_some(0x200);
                dest.checked = reached(position, flush);
                let (started, calls) = run((source, dest), Some(state)).await;
                let (check, saved) = check_in(step, 2);
                match expected {
                    Some(expected) => {
                        assert_eq!(refused(started), expected, "{step:?}");
                        assert_eq!(calls, [Look, check]);
                    }
                    None => {
                        assert_eq!(started.unwrap().reached.flush, flush, "{step:?}");
                        let resumed = CheckResume(saved, position);
                        assert_eq!(calls, [Look, check, resumed, Open(false)]);
                    }
                }
            }
        }
    }

    /// What no run leaves: the copies have rows before the state says that they are written, or
    /// a position before it says that all of them are.
    #[tokio::test]
    async fn a_state_from_before_the_copies_is_t11() {
        let expected = format!("{T11}{STEPS}");
        for step in EVERY_STEP {
            let (reads, writes) = (
                matches!(step, In::Reading | In::CatchingUp),
                step == In::Writing,
            );
            for (position, flush, is_older) in [
                // as a run leaves them that made them, or that died after a flush of theirs
                (None, Some(0), false),
                (None, Some(1), reads),
                (None, Some(2), reads),
                (None, Some(3), reads),
                (Some(0x200), Some(0), reads || writes),
                (Some(0x200), Some(2), reads || writes),
                (Some(0x300), Some(3), reads || writes),
            ] {
                // The last step's own position is not of interest here.
                if step == In::Streaming && position.is_none() {
                    continue;
                }
                // The state has 2 flushes, or fewer if the destination has. That is T7.
                let in_state = flush.unwrap().min(2);
                for cuts_back in [false, true] {
                    let (mut source, mut dest) = sides_at(0x200);
                    source.plan = plan(
                        &["a", "b"],
                        &[("a", "select id from a"), ("b", "select id from b")],
                    );
                    let state = state_in(step, &mut source, in_state).await;
                    dest.checked = Ok(Reached {
                        position: position.map(at),
                        flush,
                        cuts_back,
                    });
                    let (started, calls) = run((source, dest), Some(state)).await;
                    let (check, saved) = check_in(step, in_state);
                    let what = format!("{step:?}, {position:x?}, {flush:?}, {cuts_back}");
                    // One that is cut back has nothing that the state does not have.
                    if is_older && !cuts_back {
                        assert_eq!(refused(started), expected, "{what}");
                        assert_eq!(calls, [Look, check], "{what}");
                    } else {
                        assert!(started.is_ok(), "{what}");
                        let resumed = CheckResume(saved, position);
                        assert_eq!(calls, [Look, check, resumed, Open(false)], "{what}");
                    }
                }
            }
        }
    }

    /// Copies of an earlier format never had a state, so this one is of others: which of
    /// the two is this pipeline's, nobody can say. Without a state they are, by their
    /// names, and the steps are the way on.
    #[tokio::test]
    async fn a_state_beside_copies_of_an_earlier_format_is_t5() {
        let earlier = || {
            Ok(Some(Found {
                names: names("slot_a"),
                pairing: Err(FakeError { starts_over: true }),
            }))
        };
        for made in [true, false] {
            let (source, mut dest) = sides();
            dest.found = earlier();
            let state = match made {
                true => state_of(&source, 0x200).await,
                false => unmade_state_at(&source, 0x200, None).await,
            };
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), T5);
            assert_eq!(calls, [Look]);
        }

        let (source, mut dest) = sides();
        dest.found = earlier();
        let (started, calls) = run((source, dest), None).await;
        assert_eq!(refused(started), format!("fake failure{STEPS}"));
        assert_eq!(calls, [Look]);
    }

    /// Of a file that is another pipeline's, or may be, no step says to delete it.
    #[tokio::test]
    async fn an_older_file_starts_over_unless_it_is_another_pipelines() {
        let earlier = Ok(Some(Found {
            names: names("slot_a"),
            pairing: Err(FakeError { starts_over: true }),
        }));
        let other = |holder: &str| {
            format!(
                "{holder} of a stream with slot slot_b, but the source has slot slot_a. Each pipeline needs its own `state_dir` and destination."
            )
        };
        let state_is = other("the state in /srv/slip/state is");
        let copies_are = other("the copies in schema search are");
        let t3 = format!("{T3}{STEPS}");
        for (slot, found, expected) in [
            // T8, whatever else is wrong
            ("slot_b", Ok(None), &state_is[..]),
            ("slot_b", copies("slot_b", PAIRING), &state_is),
            ("slot_b", copies("slot_a", [8; 16]), &state_is),
            ("slot_a", copies("slot_b", PAIRING), &copies_are),
            // T5
            ("slot_a", copies("slot_a", [8; 16]), T5),
            ("slot_a", earlier, T5),
            // T3, with its copies and without any
            ("slot_a", copies("slot_a", PAIRING), &t3),
            ("slot_a", Ok(None), &t3),
        ] {
            let (source, mut dest) = sides();
            dest.found = found;
            let state = older_state(slot, PAIRING);
            let (started, calls) = run_with((source, dest), Some(state)).await;
            assert_eq!(refused(started), expected);
            assert_eq!(calls, [Look]);
        }
    }

    /// Two models over public.orders, whose key is `id`.
    fn models(sql: &str) -> std::sync::Arc<Plan> {
        plan(
            &["orders"],
            &[("orders", sql), ("same", "select id from orders")],
        )
    }

    #[tokio::test]
    async fn other_models_are_t9() {
        let made_from = "select id from orders where id > 0";
        for made in [true, false] {
            let (mut source, dest) = sides_at(0x300);
            source.plan = models(made_from);
            // Also when only the note is missing that the copies were made.
            let state = match made {
                true => state_of(&source, 0x200).await,
                false => unmade_state_of(&source, 0x200).await,
            };
            source.plan = plan(
                &["orders"],
                &[
                    ("new", "select id from orders"),
                    ("orders", "select id from orders where id > 1"),
                ],
            );
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(
                refused(started),
                format!(
                    "the models are not the ones the copies in schema search were made from:\n  edited: orders\n  added: new\n  removed: same\n  Put the model files back as they were, or start over.{STEPS}"
                )
            );
            assert_eq!(calls, [Look]);
        }

        // The same models, written another way.
        let (mut source, dest) = sides_at(0x300);
        source.plan = models(made_from);
        let state = state_of(&source, 0x200).await;
        source.plan = models("SELECT id -- the key\nFROM public.orders WHERE (id > 0)");
        let (started, _) = run((source, dest), Some(state)).await;
        assert!(started.is_ok());
    }

    #[tokio::test]
    async fn a_changed_table_is_t10() {
        let sql = "select * from orders";
        let retyped = |kind| {
            let mut shape = plan(&["orders"], &[("orders", sql)]).tables[0].clone();
            shape.columns[0].kind = kind;
            crate::model::plan_over(vec![shape], &[("orders", sql)])
        };
        let (mut source, dest) = sides_at(0x300);
        source.plan = retyped(ValueKind::Int32);
        let state = state_of(&source, 0x200).await;
        source.plan = retyped(ValueKind::Int64);
        let (started, calls) = run((source, dest), Some(state)).await;
        assert_eq!(
            refused(started),
            format!(
                "public.orders changed on the source since the copies were made: column `id` was integer and is now bigint. The copies may hold rows that no longer match.{STEPS}"
            )
        );
        assert_eq!(calls, [Look]);
    }

    /// Nothing was made from the models it began with.
    #[tokio::test]
    async fn a_start_that_was_cut_short_takes_other_models() {
        let (mut source, dest) = sides();
        let state = unmade_state_at(&source, 0x50, None).await;
        source.plan = models("select id from orders where id > 0");
        let now = source.plan.recorded_models();
        let (started, calls) = run((source, dest), Some(state)).await;
        assert_eq!(started.unwrap().state.saved().models, now);
        assert_eq!(calls, MADE_AGAIN);
    }

    /// The destination knows what it lacks, and the plan the model: together they say
    /// which column it is and what else can be done.
    #[tokio::test]
    async fn a_missing_extension_offers_the_text() {
        let refusal = || {
            Err(OpenError::Column(ColumnRefused {
                copy: 1,
                column: 0,
                reason: "needs the type ltree from the extension ltree, which it does not have"
                    .into(),
                step: "Install it there:\n  CREATE EXTENSION ltree;".into(),
            }))
        };
        let expected = |instead: &str| {
            format!(
                "column id, which model same selects, needs the type ltree from the extension ltree, which it does not have. Install it there:\n  CREATE EXTENSION ltree;\n  or {instead}"
            )
        };
        let sql = "select id as k from orders";
        // Whether the column's text is what a cast gives, only the source knows.
        for (casts_to_text, instead) in [
            (true, "have the model select id::text"),
            (false, "leave the column out of the model"),
        ] {
            let the_plan = || {
                let mut plan = (*plan(&["orders"], &[("orders", sql), ("same", sql)])).clone();
                plan.models[1].outputs[0].casts_to_text = casts_to_text;
                std::sync::Arc::new(plan)
            };
            // For new copies, where nothing is made, and for ones that are there. The
            // extension can be had, so nobody has to start over.
            let (mut source, mut dest) = sides();
            source.plan = the_plan();
            dest.checked = refusal();
            let (started, calls) = run((source, dest), None).await;
            assert_eq!(refused(started), expected(instead));
            assert_eq!(calls, [Look, Begin, CHECK_NEW]);

            let (mut source, mut dest) = sides_at(0x300);
            source.plan = the_plan();
            dest.checked = refusal();
            let state = state_of(&source, 0x200).await;
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), expected(instead));
            assert_eq!(calls, [Look, check_filled(0x200)]);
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
            let state = state_of(&source, 0x200).await;
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), "fake failure");
            assert_eq!(calls, [Look]);

            let (source, mut dest) = sides_at(0x300);
            dest.checked = Err(OpenError::Other(error));
            let state = state_of(&source, 0x200).await;
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), expected);
            assert_eq!(calls, [Look, check_filled(0x200)]);

            let (mut source, dest) = sides_at(0x300);
            source.refuses = Some(error);
            // Also what is only a note.
            let state = unmade_state_of(&source, 0x200).await;
            let (started, calls) = run((source, dest), Some(state)).await;
            assert_eq!(refused(started), expected);
            let asked = CheckResume(0x200, Some(0x300));
            assert_eq!(calls, [Look, check_filled(0x200), asked]);

            // A new pipeline has nothing to start over from.
            let (source, mut dest) = sides();
            dest.checked = Err(OpenError::Other(error));
            let (started, calls) = run((source, dest), None).await;
            assert_eq!(refused(started), "fake failure");
            assert_eq!(calls, [Look, Begin, CHECK_NEW]);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_stop_while_the_source_is_asked_ends_the_start() {
        let (mut source, mut dest) = sides_at(0x300);
        source.resume_takes = Duration::from_secs(3600);
        let state = state_of(&source, 0x200).await;
        let recorder = source.recorder.clone();
        let dir = state_dir(&recorder, None);
        let stop = std::pin::pin!(tokio::time::sleep(Duration::from_millis(300)));
        let state = Some(Opened::State(state));
        let started = start(&mut source, &mut dest, &dir, state, stop).await;
        assert!(matches!(started, Ok(None)));
        let asked = CheckResume(0x200, Some(0x300));
        assert_eq!(
            recorder.calls(),
            [(0, Look), (0, check_filled(0x200)), (0, asked)]
        );
    }

    /// A source that is asked for a new pipeline has a state by then, and the destination has
    /// nothing. The next start makes the pipeline again.
    #[tokio::test(start_paused = true)]
    async fn a_new_pipeline_is_made_again_after_the_source_ended_its_start() {
        let asked = [Look, Begin, CHECK_NEW, Make, CheckResume(0x100, None)];
        let failure = |starts_over| Some(FakeError { starts_over });
        for refuses in [None, failure(false), failure(true)] {
            let (mut source, mut dest) = sides();
            source.refuses = refuses;
            source.resume_takes = Duration::from_secs(1);
            let recorder = source.recorder.clone();
            let dir = state_dir(&recorder, None);
            let stops_after = match refuses {
                Some(_) => Duration::from_secs(3600),
                None => Duration::from_millis(300),
            };
            let stop = std::pin::pin!(tokio::time::sleep(stops_after));
            match start(&mut source, &mut dest, &dir, None, stop).await {
                Ok(started) => assert!(started.is_none() && refuses.is_none()),
                // There is nothing yet to start over from.
                Err(error) => assert_eq!(error.to_string(), "fake failure"),
            }
            assert_eq!(recorder.made(), asked);

            let left = recorder.files().pop().expect("the state is made");
            let sides_ = sides();
            let state = state_from(&sides_.0.recorder, left, None);
            assert!(!state.saved().destination_made);
            let (started, calls) = run(sides_, Some(state)).await;
            assert!(started.unwrap().state.saved().destination_made);
            assert_eq!(calls, MADE_AGAIN);
        }
    }
}
