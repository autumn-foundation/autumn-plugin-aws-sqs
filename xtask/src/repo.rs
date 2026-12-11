//! The tasks of this repository. Each CI step runs one of them.

use crate::{SELF_CHECK, Step, Task};

use std::path::Path;
use std::time::Duration;

use smop::prelude::*;

/// The specs of the `verus` task: files, or directories of `.rs` specs.
pub const VERUS_SPECS: &[&str] = &["verus/policy.rs"];

/// The `LocalStack` health URL.
const LOCALSTACK_HEALTH: &str = "http://localhost:4566/_localstack/health";

/// True when the `LocalStack` health report shows SQS as up.
fn sqs_up(health: &str) -> bool {
    health.contains(r#""sqs": "available""#) || health.contains(r#""sqs": "running""#)
}

/// Waits up to two minutes for SQS in `LocalStack`.
fn wait_localstack(_root: &Path) -> Result<()> {
    for _ in 0..60 {
        if http::get(LOCALSTACK_HEALTH).is_ok_and(|health| sqs_up(&health)) {
            println!("LocalStack SQS is up");
            return Ok(());
        }
        std::thread::sleep(Duration::from_secs(2));
    }
    bail!("SQS in LocalStack is not up after 120 s: {LOCALSTACK_HEALTH}")
}

/// The tasks, in the order of `cargo xtask list`.
pub const TASKS: &[Task] = &[
    Task {
        name: "fmt",
        about: "Check the format of each crate.",
        steps: &[Step::Cargo(&["fmt", "--all", "--", "--check"])],
    },
    Task {
        name: "clippy",
        about: "Lint each target with warnings denied.",
        steps: &[Step::Cargo(&[
            "clippy",
            "--locked",
            "--all-targets",
            "--",
            "-D",
            "warnings",
        ])],
    },
    Task {
        name: "self-check",
        about: "Lint and test the xtask crate: the task table and the CI guards.",
        steps: SELF_CHECK,
    },
    Task {
        name: "test",
        about: "Run each test: unit, integration and doc tests. The LocalStack tests need AWS_SQS_IT_ENDPOINT.",
        steps: &[Step::Cargo(&["test", "--locked"])],
    },
    Task {
        name: "wait-localstack",
        about: "Wait for SQS in LocalStack (localhost:4566).",
        steps: &[Step::Run("wait-localstack", wait_localstack)],
    },
    Task {
        name: "coverage",
        about: "Run the tests with coverage. Fail under 85% of the lines. Writes lcov.info.",
        steps: &[Step::Cargo(&[
            "llvm-cov",
            "--locked",
            "--all-targets",
            "--fail-under-lines",
            "85",
            "--lcov",
            "--output-path",
            "lcov.info",
        ])],
    },
    Task {
        name: "doctest",
        about: "Run the README and API doc examples. Coverage does not run them.",
        steps: &[Step::Cargo(&["test", "--locked", "--doc"])],
    },
    Task {
        name: "verus",
        about: "Build Verus at the pinned commit and verify the policy spec.",
        steps: &[Step::Run("verus", crate::verus::run)],
    },
    Task {
        name: "pre-commit",
        about: "Run fmt, clippy and test. The git hook runs this task.",
        steps: &[Step::Task("fmt"), Step::Task("clippy"), Step::Task("test")],
    },
];

/// The tasks of `cargo xtask ci`, in the order of the CI jobs.
pub const CI: &[&str] = &[
    "fmt",
    "clippy",
    "self-check",
    "wait-localstack",
    "coverage",
    "doctest",
    "verus",
];

/// The tasks that only run locally. CI does not run them.
pub const LOCAL: &[&str] = &["test", "pre-commit"];

#[cfg(test)]
mod tests {
    #[test]
    fn sqs_up_reads_the_health_report() {
        assert!(super::sqs_up(r#"{"services": {"sqs": "available"}}"#));
        assert!(super::sqs_up(r#"{"services": {"sqs": "running"}}"#));
        assert!(!super::sqs_up(r#"{"services": {"sqs": "starting"}}"#));
    }
}
