mod support;

use std::fs;
use std::path::Path;
use std::process::Command;

use slip_stream::pairing::PairingId;
use slip_stream::position::Position;
use slip_stream::source::StreamNames;
use slip_stream::state::{NewPipeline, State, StateDir, StateError};
use support::pg::free_port;
use support::{cases::cases, *};

/// A destination that nothing can reach, whatever the machine: a Unix socket
/// folder that does not exist. It keeps the tests off the network.
const OFFLINE_DEST_URL: &str =
    "postgres://search:pw-dst-91c2@%2Fno-such-place/search?sslmode=require";

/// What `run` says, after the summary, when it cannot reach `OFFLINE_DEST_URL`.
const OFFLINE_START: &str =
    "error: cannot connect to the destination search@/no-such-place:5432/search: io error: ";

/// The binary, with only the fixture's environment, run from its folder.
fn command(f: &Fixture) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_slip-stream"));
    command.env_clear().envs(&f.env).current_dir(f.dir());
    command
}

#[test]
fn run_prints_the_pipeline_it_loaded() {
    let mut f = Fixture::valid();
    f.set_env("SEARCH_DATABASE_URL", OFFLINE_DEST_URL);
    let out = command(&f)
        .arg("run")
        .arg("--config")
        .arg(f.config_path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    assert_eq!(
        String::from_utf8(out.stdout.clone()).unwrap(),
        f.expand(concat!(
            "loaded {dir}/pipeline.toml\n",
            "  source       app     postgres  replicator@db.internal:5432/app    password from $APP_PG_PASSWORD  sslmode prefer\n",
            "  destination  search  postgres  search@/no-such-place:5432/search  from $SEARCH_DATABASE_URL       sslmode require  schema search\n",
            "  stream       publication slip_stream  slot slip_stream_app\n",
            "  state dir    {dir}/state\n",
            "  models       2 in {dir}/models\n",
            "    customers  from public.customers\n",
            "    orders     from public.orders\n",
        ))
    );
    let stderr = String::from_utf8(out.stderr.clone()).unwrap();
    assert!(stderr.starts_with(OFFLINE_START), "{stderr}");
    assert_no_secrets(&out);
}

/// The state file is opened first, so nothing has to be reached for this.
#[test]
fn a_state_file_that_makes_redb_panic_ends_the_run_with_its_damage() {
    const REASON: &str = "redb stopped with an internal error";
    let f = Fixture::valid();
    let (dir, path) = (StateDir::new(&f.path("state")), f.path("state/state.redb"));
    fs::create_dir(dir.path()).unwrap();
    let new = NewPipeline {
        pairing: PairingId::random().unwrap(),
        names: StreamNames(vec![("database".to_string(), "secret".to_string())]),
        models: Vec::new(),
        tables: Vec::new(),
        position: Position::from_bytes([0; 16]),
        records: Vec::new(),
    };
    let runtime = tokio::runtime::Runtime::new().unwrap();
    drop(runtime.block_on(State::make(&dir, new)).unwrap());

    // One of its pages says that it has more entries than fit in it.
    let whole = fs::read(&path).unwrap();
    let panics = |page: &usize| {
        let mut altered = whole.clone();
        altered[page * 4096 + 2] = 0xF0;
        fs::write(&path, &altered).unwrap();
        let panics = matches!(State::open(&dir), Err(StateError::Damaged { reason, .. }) if reason == REASON);
        fs::write(&path, &altered).unwrap();
        panics
    };
    let page = (1..whole.len() / 4096).find(panics);
    assert!(page.is_some(), "redb does not panic for any page");

    let out = command(&f)
        .arg("run")
        .arg("--config")
        .arg(f.config_path())
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8(out.stderr).unwrap();
    let mut lines: Vec<&str> = stderr.lines().collect();
    assert_eq!(
        lines.pop().unwrap(),
        format!(
            "error: the state file {} is damaged: {REASON}. Start slip-stream again. If it ends the same way and the file is this pipeline's, move the file aside and start once more: slip-stream then gives the steps to start over.",
            path.display()
        )
    );
    assert!(!lines.is_empty());
    for line in lines {
        let start = "redb, which keeps the state file, stopped with an internal error at ";
        let place = line.strip_prefix(start).and_then(|at| at.rsplit_once(':'));
        let (file, number) = place.unwrap_or_else(|| panic!("{stderr}"));
        assert!(file.ends_with(".rs"), "{stderr}");
        assert!(number.parse::<u32>().is_ok(), "{stderr}");
    }
}

#[test]
fn the_config_path_can_come_from_slip_stream_config() {
    let mut f = Fixture::valid();
    f.set_env("SEARCH_DATABASE_URL", OFFLINE_DEST_URL);
    let out = command(&f)
        .arg("run")
        .env("SLIP_STREAM_CONFIG", f.config_path())
        .output()
        .unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    assert!(
        String::from_utf8(out.stdout)
            .unwrap()
            .starts_with(&f.expand("loaded {dir}/pipeline.toml\n"))
    );
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.starts_with(OFFLINE_START), "{stderr}");
}

#[test]
fn no_config_path_is_a_config_error() {
    let out = command(&Fixture::valid()).arg("run").output().unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        String::from_utf8(out.stderr).unwrap(),
        "error: no config file given: pass --config <path> or set SLIP_STREAM_CONFIG\n"
    );
}

#[test]
fn a_missing_config_file_is_a_config_error() {
    let f = Fixture::valid();
    f.remove("pipeline.toml");
    let out = command(&f)
        .arg("run")
        .arg("--config")
        .arg(f.config_path())
        .output()
        .unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    assert!(out.stdout.is_empty());
    assert_eq!(
        String::from_utf8(out.stderr).unwrap(),
        f.expand(
            "error: cannot read {dir}/pipeline.toml: No such file or directory (os error 2)\n"
        )
    );
}

#[test]
fn command_line_mistakes_exit_with_2() {
    let out = command(&Fixture::valid()).arg("launch").output().unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(2));
}

#[test]
fn usage_errors_are_never_colored() {
    let out = command(&Fixture::valid())
        .arg("launch")
        .env("CLICOLOR_FORCE", "1")
        .output()
        .unwrap();
    assert_eq!(out.status.code(), Some(2));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.starts_with("error:"), "{stderr:?}");
    assert!(!stderr.contains('\x1b'), "{stderr:?}");
}

#[test]
fn every_config_mistake_exits_with_1_and_names_the_problem() {
    for case in cases() {
        let mut f = Fixture::valid();
        (case.setup)(&mut f);
        let out = command(&f)
            .arg("run")
            .arg("--config")
            .arg(f.config_path())
            .output()
            .unwrap();
        assert_eq!(out.status.code(), Some(1), "case: {}", case.name);
        assert!(out.stdout.is_empty(), "case: {}", case.name);
        assert_eq!(
            String::from_utf8(out.stderr.clone()).unwrap(),
            f.expand(&format!(
                "error: {{dir}}/pipeline.toml has 1 problem\n  {}\n",
                case.expect
            )),
            "case: {}",
            case.name
        );
        assert_no_secrets(&out);
    }
}

#[test]
fn relative_config_path_resolves_against_the_config_folder() {
    let mut f = Fixture::valid();
    f.set_env("SEARCH_DATABASE_URL", OFFLINE_DEST_URL);
    let out = command(&f)
        .current_dir(f.path("models"))
        .args(["run", "--config", "../pipeline.toml"])
        .output()
        .unwrap();
    assert_no_secrets(&out);
    assert_eq!(out.status.code(), Some(1));
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert!(stderr.starts_with(OFFLINE_START), "{stderr}");
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&f.expand("loaded {dir}/pipeline.toml\n")),
        "{stdout}"
    );
    assert!(
        stdout.contains(&f.expand("  state dir    {dir}/state\n")),
        "{stdout}"
    );
}

/// A copy of the example loads, then the destination is refused by a local port
/// that nothing listens on. The copy keeps the test off the network: the example's own
/// host is made up.
#[test]
fn the_example_pipeline_loads() {
    let example = Path::new(env!("CARGO_MANIFEST_DIR")).join("example");
    let tmp = tempfile::tempdir().unwrap();
    let dir = fs::canonicalize(tmp.path()).unwrap();
    let port = free_port();
    let config = fs::read_to_string(example.join("pipeline.toml")).unwrap();
    for line in [
        "host         = \"db.internal\"\n",
        "host         = \"search.internal\"\n",
        "port         = 5432\n",
    ] {
        assert!(config.contains(line), "the example no longer has {line:?}");
    }
    let config = config
        .replace("\"db.internal\"", "\"127.0.0.1\"")
        .replace("\"search.internal\"", "\"127.0.0.1\"")
        .replace("= 5432\n", &format!("= {port}\n"));
    fs::write(dir.join("pipeline.toml"), config).unwrap();
    fs::create_dir(dir.join("models")).unwrap();
    for entry in fs::read_dir(example.join("models")).unwrap() {
        let path = entry.unwrap().path();
        fs::copy(&path, dir.join("models").join(path.file_name().unwrap())).unwrap();
    }

    let out = Command::new(env!("CARGO_BIN_EXE_slip-stream"))
        .env_clear()
        .env("APP_PG_PASSWORD", SOURCE_PASSWORD)
        .env("SEARCH_PG_PASSWORD", "pw-dst-91c2")
        .current_dir(&dir)
        .args(["run", "--config", "pipeline.toml"])
        .output()
        .unwrap();
    assert_no_secrets(&out);
    let stderr = String::from_utf8(out.stderr).unwrap();
    assert_eq!(out.status.code(), Some(1), "{stderr}");
    assert!(
        stderr.starts_with(&format!(
            "error: cannot connect to the destination slip_stream@127.0.0.1:{port}/search: "
        )),
        "{stderr}"
    );
    let stdout = String::from_utf8(out.stdout).unwrap();
    assert!(
        stdout.starts_with(&format!("loaded {}/pipeline.toml\n", dir.display())),
        "{stdout}"
    );
    assert!(stdout.contains("  models       2 in "), "{stdout}");
}
