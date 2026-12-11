//! The `verus` step: build Verus at the pinned commit and verify the spec.
//!
//! Verus builds from source at [`VERUS_REV`], with the z3 binary from the
//! pinned `PyPI` wheel. Local runs and CI use the same build. The build goes
//! to `~/verus-src`, outside the repository: in the repository, cargo takes
//! it as a member of the workspace. CI caches
//! `~/verus-src/source/target-verus`. `VERUS_SRC` names another directory.
//!
//! `VERUS` names a local verus binary instead. Then `VERUS_Z3_PATH` must
//! name its z3, as Verus needs. `VERUS_Z3_WHEEL` names a wheel that is
//! already on disk, for a machine whose proxy the HTTP client does not
//! trust. Its SHA-256 is checked too.

use std::path::{Path, PathBuf};

use smop::prelude::*;
use smop::serde_json::Value;

/// The pinned Verus commit.
pub const VERUS_REV: &str = "2c9bf54cfa6391ee3769f23d8d173b96a0b70560";

/// The z3 version that the Verus commit expects.
const Z3_VERSION: &str = "4.16.0.0";

/// The wheel of [`Z3_VERSION`] for `x86_64` Linux.
const Z3_WHEEL: &str = "z3_solver-4.16.0.0-py3-none-manylinux_2_27_x86_64.whl";

/// The SHA-256 of [`Z3_WHEEL`], from `PyPI`.
const Z3_SHA256: &str = "afae2551f795670f0522cfce82132d129c408a2694adff71eb01ba0f2ece44f9";

/// The specs that Verus checks: files, or directories whose `.rs` files
/// Verus checks one by one.
const SPECS: &[&str] = crate::repo::VERUS_SPECS;

/// Finds the download URL of [`Z3_WHEEL`] in the `PyPI` JSON of a release.
pub fn wheel_url(pypi: &str) -> Result<String> {
    let doc: Value = smop::serde_json::from_str(pypi).context("PyPI JSON")?;
    let files = doc["urls"].as_array().context("PyPI JSON has no urls")?;
    let file = files
        .iter()
        .find(|f| f["filename"] == Z3_WHEEL)
        .with_context(|| format!("PyPI has no {Z3_WHEEL}"))?;
    ensure!(
        file["digests"]["sha256"] == Z3_SHA256,
        "the PyPI digest of {Z3_WHEEL} is not the pinned one"
    );
    file["url"]
        .as_str()
        .map(str::to_string)
        .context("the wheel has no url")
}

/// True when the log reports at least one verified item and no error.
pub fn verified(log: &str) -> bool {
    log.lines().any(|line| {
        line.strip_prefix("verification results:: ")
            .and_then(|rest| rest.strip_suffix(" verified, 0 errors"))
            .and_then(|n| n.parse::<u64>().ok())
            .is_some_and(|n| n > 0)
    })
}

/// Runs `cargo`-like tools in `dir` with the toolchain of `dir`. `cargo
/// xtask` runs under rustup, which sets `RUSTUP_TOOLCHAIN`. Verus must pick
/// its own toolchain.
fn tool(program: impl AsRef<std::ffi::OsStr>, dir: &Path) -> sh::CommandBuilder {
    sh::cmd(program)
        .dir(dir)
        .env_remove("RUSTUP_TOOLCHAIN")
        .echo()
}

/// Puts the z3 binary of the pinned wheel at `dest`.
fn install_z3(dest: &Path) -> Result<()> {
    let work = fs::temp_dir()?;
    let wheel = if let Some(wheel) = std::env::var_os("VERUS_Z3_WHEEL") {
        PathBuf::from(wheel)
    } else {
        let pypi = http::get(&format!(
            "https://pypi.org/pypi/z3-solver/{Z3_VERSION}/json"
        ))?;
        let wheel = work.path().join(Z3_WHEEL);
        http::download(&wheel_url(&pypi)?, &wheel)?;
        wheel
    };
    hash::verify_sha256_file(&wheel, Z3_SHA256)?;
    let unpacked = work.path().join("wheel");
    archive::extract_zip(&wheel, &unpacked)?;
    fs::copy(
        unpacked.join(format!("z3_solver-{Z3_VERSION}.data/data/bin/z3")),
        dest,
    )?;
    make_executable(dest)
}

#[cfg(unix)]
fn make_executable(path: &Path) -> Result<()> {
    use std::os::unix::fs::PermissionsExt as _;
    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o755))?;
    Ok(())
}

#[cfg(not(unix))]
fn make_executable(_path: &Path) -> Result<()> {
    bail!("cargo xtask verus builds Verus on x86_64 Linux only")
}

/// Fetches the pinned commit into `src`, and builds vargo, then Verus.
/// Gives the verus binary and its z3.
fn build(src: &Path) -> Result<(PathBuf, PathBuf)> {
    fs::create_dir_all(src)?;
    let git = |args: &[&str]| sh::cmd("git").args(args).dir(src).quiet().run();
    git(&["init", "-q"])?;
    git(&[
        "fetch",
        "-q",
        "--depth",
        "1",
        "https://github.com/verus-lang/verus",
        VERUS_REV,
    ])?;
    git(&["checkout", "-q", "FETCH_HEAD"])?;
    let source = src.join("source");
    let z3 = source.join("z3");
    install_z3(&z3)?;
    tool("rustup", &source)
        .args(["toolchain", "install"])
        .run()?;
    // `tools/activate` builds vargo and puts it on PATH. These two steps
    // do the same without a shell.
    let vargo_dir = src.join("tools/vargo");
    tool("cargo", &vargo_dir)
        .args(["build", "--release"])
        .run()?;
    let vargo_bin = vargo_dir.join("target/release");
    let path = std::env::join_paths(
        std::iter::once(vargo_bin.clone()).chain(
            std::env::var_os("PATH")
                .iter()
                .flat_map(std::env::split_paths),
        ),
    )?;
    tool(vargo_bin.join("vargo"), &source)
        .args(["build", "--release"])
        .env("PATH", path)
        .run()?;
    Ok((source.join("target-verus/release/verus"), z3))
}

/// The spec files of [`SPECS`], in order. A directory gives its `.rs`
/// files, sorted. A directory with no `.rs` file is an error.
fn spec_files(root: &Path) -> Result<Vec<PathBuf>> {
    let mut files = Vec::new();
    for spec in SPECS {
        let path = root.join(spec);
        if path.is_dir() {
            let mut found: Vec<PathBuf> = std::fs::read_dir(&path)
                .with_context(|| format!("read {spec}"))?
                .filter_map(|entry| entry.ok().map(|entry| entry.path()))
                .filter(|file| file.extension().is_some_and(|ext| ext == "rs"))
                .collect();
            ensure!(!found.is_empty(), "no Verus spec in {spec}");
            found.sort();
            files.extend(found);
        } else {
            ensure!(path.is_file(), "no Verus spec {spec}");
            files.push(path);
        }
    }
    Ok(files)
}

/// Builds Verus when needed and verifies each spec of [`SPECS`].
pub fn run(root: &Path) -> Result<()> {
    let (verus, z3) = if let Some(verus) = std::env::var_os("VERUS") {
        let z3 = std::env::var_os("VERUS_Z3_PATH").context("set VERUS_Z3_PATH with VERUS")?;
        (PathBuf::from(verus), PathBuf::from(z3))
    } else {
        let src = std::env::var_os("VERUS_SRC")
            .map_or_else(|| path::home().join("verus-src"), PathBuf::from);
        build(&src)?
    };
    for spec in spec_files(root)? {
        let result = tool(&verus, root)
            .arg(&spec)
            .env("VERUS_Z3_PATH", &z3)
            .keep_output()
            .capture()?;
        let log = format!("{}{}", result.stdout(), result.stderr());
        print!("{log}");
        ensure!(
            result.success(),
            "verus exited with code {} on {}",
            result.code(),
            spec.display()
        );
        ensure!(
            verified(&log),
            "{}: want: verification results:: <n> verified, 0 errors",
            spec.display()
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_result_line_needs_a_verified_item_and_no_error() {
        assert!(verified(
            "x\nverification results:: 64 verified, 0 errors\n"
        ));
        assert!(!verified("verification results:: 0 verified, 0 errors\n"));
        assert!(!verified("verification results:: 3 verified, 1 errors\n"));
        assert!(!verified(""));
    }

    #[test]
    fn the_wheel_url_needs_the_pinned_digest() {
        let good = format!(
            r#"{{"urls":[{{"filename":"other.whl","url":"x","digests":{{"sha256":"0"}}}},{{"filename":"{Z3_WHEEL}","url":"https://f/z3.whl","digests":{{"sha256":"{Z3_SHA256}"}}}}]}}"#
        );
        assert_eq!(wheel_url(&good).unwrap(), "https://f/z3.whl");
        let bad = good.replace(Z3_SHA256, "00");
        assert!(wheel_url(&bad).is_err());
        assert!(wheel_url(r#"{"urls":[]}"#).is_err());
    }

    #[test]
    fn each_spec_exists() {
        assert_ne!(SPECS.len(), 0, "no Verus spec");
        let files = spec_files(&crate::repo_root()).unwrap();
        assert_ne!(files.len(), 0, "no spec file");
    }
}
