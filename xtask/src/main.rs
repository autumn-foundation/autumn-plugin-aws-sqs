//! `cargo xtask`: the task runner of this repository.
//!
//! Each CI step runs one task of this binary. A local run and a CI run thus
//! use the same commands. `src/repo.rs` lists the tasks of this repository.
//! The alias in `.cargo/config.toml` maps `cargo xtask <task>` to
//! `cargo run --locked --package xtask -- <task>`.
//!
//! `src/main.rs` and `src/guard.rs` are the same in each Autumn plugin
//! repository. Change them in all repositories, or in none.

use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use smop::cli::clap;
use smop::prelude::*;

mod guard;
mod repo;
mod verus;

/// One step of a task.
#[derive(Clone, Copy, Debug)]
pub enum Step {
    /// `cargo <args>` with the toolchain that runs this binary.
    Cargo(&'static [&'static str]),
    /// `cargo <args>` with more environment variables.
    CargoEnv(
        &'static [(&'static str, &'static str)],
        &'static [&'static str],
    ),
    /// `cargo <args>` with another rustup toolchain, for example the MSRV.
    Toolchain(&'static str, &'static [&'static str]),
    /// A program and its arguments.
    Cmd(&'static str, &'static [&'static str]),
    /// A program, its environment variables and its arguments.
    CmdEnv(
        &'static str,
        &'static [(&'static str, &'static str)],
        &'static [&'static str],
    ),
    /// A program and its arguments in a directory of the repository.
    CmdIn(&'static str, &'static str, &'static [&'static str]),
    /// Rust code of this repository, with a name for the log.
    Run(&'static str, fn(&Path) -> Result<()>),
    /// All steps of another task.
    Task(&'static str),
}

/// A named list of steps. `cargo xtask <name>` runs the steps in order and
/// stops at the first failure.
#[derive(Clone, Copy, Debug)]
pub struct Task {
    /// The subcommand name.
    pub name: &'static str,
    /// One line of help.
    pub about: &'static str,
    /// The steps, in order.
    pub steps: &'static [Step],
}

/// The tasks that each repository has, with these names.
pub const REQUIRED: &[&str] = &["fmt", "clippy", "test", "self-check"];

/// The built-in task that runs [`repo::CI`] in order.
const CI_TASK: &str = "ci";

/// The built-in task that lists the tasks.
const LIST_TASK: &str = "list";

/// The steps of the `self-check` task: lint and test this crate.
pub const SELF_CHECK: &[Step] = &[
    Step::Cargo(&[
        "clippy",
        "--locked",
        "--package",
        "xtask",
        "--all-targets",
        "--",
        "-D",
        "warnings",
    ]),
    Step::Cargo(&["test", "--locked", "--package", "xtask"]),
];

/// The repository root: the parent of this crate's manifest directory.
fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .map_or_else(|| PathBuf::from("."), Path::to_path_buf)
}

/// Finds a task of [`repo::TASKS`] by name.
fn task(name: &str) -> Option<&'static Task> {
    repo::TASKS.iter().find(|task| task.name == name)
}

/// The `cargo` of this toolchain, in `root`.
fn cargo(root: &Path) -> sh::CommandBuilder {
    sh::cargo().dir(root).echo()
}

fn run_step(root: &Path, step: &Step, depth: usize) -> Result<()> {
    match *step {
        Step::Cargo(args) => cargo(root).args(args).run(),
        Step::CargoEnv(env, args) => env
            .iter()
            .fold(cargo(root), |cmd, (key, value)| cmd.env(key, value))
            .args(args)
            .run(),
        // `rustup run` picks the toolchain and installs it when it is
        // missing. `RUSTUP_TOOLCHAIN` of the outer cargo must not pick it.
        Step::Toolchain(toolchain, args) => sh::cmd("rustup")
            .args(["run", "--install", toolchain, "cargo"])
            .args(args)
            .env_remove("RUSTUP_TOOLCHAIN")
            .dir(root)
            .echo()
            .run(),
        Step::Cmd(program, args) => sh::cmd(program).args(args).dir(root).echo().run(),
        Step::CmdEnv(program, env, args) => env
            .iter()
            .fold(sh::cmd(program).dir(root).echo(), |cmd, (key, value)| {
                cmd.env(key, value)
            })
            .args(args)
            .run(),
        Step::CmdIn(dir, program, args) => {
            sh::cmd(program).args(args).dir(root.join(dir)).echo().run()
        }
        Step::Run(name, body) => {
            eprintln!("$ <{name}>");
            body(root).with_context(|| format!("step <{name}> failed"))
        }
        Step::Task(name) => {
            ensure!(depth < 8, "task {name} nests too deep");
            let inner = task(name).with_context(|| format!("no task {name}"))?;
            run_task(root, inner, depth + 1)
        }
    }
}

fn run_task(root: &Path, task: &Task, depth: usize) -> Result<()> {
    task.steps
        .iter()
        .try_for_each(|step| run_step(root, step, depth))
        .with_context(|| format!("cargo xtask {} failed", task.name))
}

fn command() -> clap::Command {
    let tasks = repo::TASKS
        .iter()
        .map(|task| clap::Command::new(task.name).about(task.about));
    clap::Command::new("xtask")
        .about("The task runner of this repository. CI runs the same tasks.")
        .subcommand_required(true)
        .arg_required_else_help(true)
        .subcommand(
            clap::Command::new(CI_TASK).about("Run the tasks of CI in order: see `src/repo.rs`."),
        )
        .subcommand(clap::Command::new(LIST_TASK).about("List the tasks and their steps."))
        .subcommands(tasks)
}

fn list() {
    for task in repo::TASKS {
        let local = if repo::LOCAL.contains(&task.name) {
            " (local only)"
        } else {
            ""
        };
        println!("{:<14} {}{local}", task.name, task.about);
        for step in task.steps {
            println!("{:<14}   {}", "", describe(step));
        }
    }
    println!("{CI_TASK:<14} {}", repo::CI.join(", "));
}

/// The command line of a step, for `cargo xtask list`.
fn describe(step: &Step) -> String {
    let env = |env: &[(&str, &str)]| {
        env.iter().fold(String::new(), |mut line, (key, value)| {
            let _ = write!(line, "{key}={value} ");
            line
        })
    };
    match *step {
        Step::Cargo(args) => format!("cargo {}", args.join(" ")),
        Step::CargoEnv(vars, args) => format!("{}cargo {}", env(vars), args.join(" ")),
        Step::Toolchain(toolchain, args) => format!("cargo +{toolchain} {}", args.join(" ")),
        Step::Cmd(program, args) => format!("{program} {}", args.join(" ")),
        Step::CmdEnv(program, vars, args) => {
            format!("{}{program} {}", env(vars), args.join(" "))
        }
        Step::CmdIn(dir, program, args) => format!("(in {dir}) {program} {}", args.join(" ")),
        Step::Run(name, _) => format!("<{name}>"),
        Step::Task(name) => format!("cargo xtask {name}"),
    }
}

fn run(name: &str) -> Result<()> {
    let root = repo_root();
    match name {
        CI_TASK => repo::CI.iter().try_for_each(|name| {
            let task = task(name).with_context(|| format!("no task {name}"))?;
            run_task(&root, task, 0)
        }),
        LIST_TASK => {
            list();
            Ok(())
        }
        _ => run_task(
            &root,
            task(name).with_context(|| format!("no task {name}"))?,
            0,
        ),
    }
}

fn main() -> ExitCode {
    let matches = command().get_matches();
    let Some(name) = matches.subcommand_name() else {
        return ExitCode::FAILURE;
    };
    match run(name) {
        Ok(()) => ExitCode::SUCCESS,
        Err(err) => {
            eprintln!("error: {err:#}");
            ExitCode::FAILURE
        }
    }
}
