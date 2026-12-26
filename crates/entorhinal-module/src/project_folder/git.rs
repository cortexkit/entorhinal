use std::{
    io,
    path::{Path, PathBuf},
    process::Stdio,
    time::Duration,
};

use base64::{engine::general_purpose::STANDARD, Engine as _};
use cortexkit_claustrum_client::Secret;
use tokio::{
    io::{AsyncBufReadExt, BufReader},
    process::Command,
    sync::watch,
};
use tokio_util::sync::CancellationToken;

use super::{HandlerError, Source};

#[cfg(not(windows))]
use tokio::process::Child;
#[cfg(windows)]
mod windows;
#[cfg(windows)]
use windows::{spawn, Child};

const NULL_DEVICE: &str = if cfg!(windows) { "NUL" } else { "/dev/null" };

#[derive(Clone, Default)]
pub(super) struct Git {
    #[cfg(test)]
    pub fixture: Option<super::tests::GitFixture>,
}

pub(super) struct LocatedGit {
    program: PathBuf,
    #[cfg(test)]
    fixture: Option<super::tests::GitFixture>,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Progress {
    pub received_bytes: Option<u64>,
    pub objects: Option<u64>,
    pub total_objects: Option<u64>,
}

#[derive(Default)]
pub(super) struct Contents {
    pub has_submodules: bool,
    pub has_lfs: bool,
}

const MAX_LINE: usize = 4096;

fn cancelled() -> HandlerError {
    HandlerError::new("cancelled", "folder creation was cancelled")
}

pub(super) fn io_error(error: io::Error) -> HandlerError {
    if error.kind() == io::ErrorKind::StorageFull {
        HandlerError::new(
            "disk_full",
            "there is not enough space for this project folder",
        )
    } else {
        HandlerError::new("clone_failed", error.to_string())
    }
}

fn spawn_error(error: io::Error) -> HandlerError {
    if error.kind() == io::ErrorKind::NotFound {
        HandlerError::new("git_missing", "install Git on this computer and try again")
    } else {
        io_error(error)
    }
}

pub(super) fn git_command(program: &Path) -> Command {
    let mut command = Command::new(program);
    command.env_clear();
    // Keep only OS paths needed to find Git and its runtime. In particular,
    // inherited GIT_*, tracing, proxy, askpass and SSH settings are not trusted.
    let paths = std::env::var_os("PATH").unwrap_or_default();
    if let Ok(path) =
        std::env::join_paths(std::env::split_paths(&paths).filter(|path| path.is_absolute()))
    {
        command.env("PATH", path);
    }
    for key in ["SystemRoot", "WINDIR", "TEMP", "TMP", "TMPDIR"] {
        if let Some(value) = std::env::var_os(key) {
            command.env(key, value);
        }
    }
    command
        .env("LC_ALL", "C")
        .env("GIT_CONFIG_GLOBAL", NULL_DEVICE)
        .env("GIT_CONFIG_SYSTEM", NULL_DEVICE)
        .env("GIT_CONFIG_NOSYSTEM", "1")
        .env("GIT_ATTR_NOSYSTEM", "1")
        .env("GIT_TERMINAL_PROMPT", "0")
        .env("GIT_ALLOW_PROTOCOL", "https")
        .env("GIT_LFS_SKIP_SMUDGE", "1")
        .args([
            "-c",
            "credential.helper=",
            "-c",
            "credential.interactive=never",
        ])
        .args(["-c", &format!("core.hooksPath={NULL_DEVICE}")])
        .args([
            "-c",
            "http.followRedirects=false",
            "-c",
            "submodule.recurse=false",
        ])
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    command
}

fn in_checkout(command: &mut Command, directory: &Path) -> Result<(), HandlerError> {
    let parent = directory.parent().expect("a staging checkout has a parent");
    // The workspace can itself sit inside a Git repository. Never read an
    // ancestor's local config while the staging checkout is still empty.
    let ceiling = std::env::join_paths([parent]).map_err(|_| {
        HandlerError::new(
            "clone_failed",
            "Git cannot isolate the workspace folder path",
        )
    })?;
    command
        .current_dir(directory)
        .env("GIT_CEILING_DIRECTORIES", ceiling);
    Ok(())
}

impl Git {
    pub(super) async fn preflight(&self) -> Result<LocatedGit, HandlerError> {
        #[cfg(test)]
        if self
            .fixture
            .as_ref()
            .is_some_and(|fixture| fixture.missing())
        {
            return Err(spawn_error(io::Error::from(io::ErrorKind::NotFound)));
        }
        // Resolve Git before using a checkout as the working directory. A
        // repository must not be able to supply a Git executable of its own.
        let paths = std::env::var_os("PATH").unwrap_or_default();
        let executable = if cfg!(windows) { "git.exe" } else { "git" };
        for dir in std::env::split_paths(&paths).filter(|path| path.is_absolute()) {
            let program = dir.join(executable);
            let mut command = git_command(&program);
            command.arg("--version");
            let result = tokio::time::timeout(Duration::from_secs(5), command.output())
                .await
                .map_err(|_| HandlerError::new("clone_failed", "Git did not respond"))?;
            match result {
                Ok(result) if result.status.success() => {
                    return Ok(LocatedGit {
                        program,
                        #[cfg(test)]
                        fixture: self.fixture.clone(),
                    })
                }
                Ok(_) => return Err(HandlerError::new("clone_failed", "Git could not start")),
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::NotFound | io::ErrorKind::PermissionDenied
                    ) =>
                {
                    continue
                }
                Err(error) => return Err(spawn_error(error)),
            }
        }
        Err(spawn_error(io::Error::from(io::ErrorKind::NotFound)))
    }
}

impl LocatedGit {
    pub(super) async fn prepare(
        &self,
        source: &Source,
        directory: &Path,
        token: Option<Secret<String>>,
        progress: &watch::Sender<Progress>,
        cancel: &CancellationToken,
    ) -> Result<(), HandlerError> {
        if cancel.is_cancelled() {
            return Err(cancelled());
        }
        let mut command = git_command(&self.program);
        if let Some(url) = source.url() {
            command.args([
                "clone",
                "--progress",
                "--no-checkout",
                "--no-recurse-submodules",
                "--template=",
                "--",
                &url,
                ".",
            ]);
        } else {
            command.args(["init", "--quiet", "--template=", "."]);
        }
        let sensitive = token.is_some();
        if let Some(token) = token {
            // Git reads the header from the environment, not argv or the saved
            // repository config. Only the clone child receives this variable.
            let credentials = Secret::new(format!("x-access-token:{}", token.expose()));
            let auth = Secret::new(STANDARD.encode(credentials.expose()));
            let header = Secret::new(format!("Authorization: Basic {}", auth.expose()));
            command
                .env("GIT_CONFIG_COUNT", "1")
                .env("GIT_CONFIG_KEY_0", "http.https://github.com/.extraHeader")
                .env("GIT_CONFIG_VALUE_0", header.expose());
        }
        #[cfg(test)]
        let input = self
            .fixture
            .as_ref()
            .and_then(|fixture| fixture.clone_command(&mut command, source));
        in_checkout(&mut command, directory)?;
        let child = spawn(command).await.map_err(spawn_error)?;
        #[cfg(all(test, windows))]
        assert!(input.is_none(), "the Windows launcher uses NUL for stdin");
        #[cfg(all(test, not(windows)))]
        let (child, _held_input) = if let Some(input) = input {
            let mut child = child;
            let mut stdin = child.stdin.take().expect("fixture stdin is piped");
            if input.is_empty() {
                (child, Some(stdin))
            } else {
                use tokio::io::AsyncWriteExt;
                stdin.write_all(input).await.map_err(io_error)?;
                (child, None)
            }
        } else {
            (child, None)
        };
        let result = run(child, Some(progress), cancel).await?;
        result.success(matches!(source, Source::Url { .. }), sensitive)?;
        Ok(())
    }

    pub(super) async fn checkout(
        &self,
        directory: &Path,
        cancel: &CancellationToken,
    ) -> Result<Contents, HandlerError> {
        let local = |args: &[&str]| {
            let mut command = git_command(&self.program);
            let configured = in_checkout(&mut command, directory);
            command.args(args);
            async move {
                configured?;
                let child = spawn(command).await.map_err(spawn_error)?;
                run(child, None, cancel).await
            }
        };
        let head = local(&["rev-parse", "--verify", "--quiet", "HEAD"]).await?;
        if head.code == Some(1) {
            return Ok(Contents::default());
        }
        head.success(false, false)?;
        local(&["checkout", "--force", "--no-recurse-submodules", "HEAD"])
            .await?
            .success(false, false)?;
        let index = local(&["ls-files", "--stage", "-z"]).await?;
        index.success(false, false)?;
        let lfs = local(&[
            "grep",
            "-I",
            "-l",
            "--no-textconv",
            "-e",
            "^version https://git-lfs.github.com/spec/v1$",
            "-e",
            "filter=lfs",
            "HEAD",
            "--",
            ".gitattributes",
            ":(glob)**/.gitattributes",
        ])
        .await?;
        if lfs.code != Some(1) {
            lfs.success(false, false)?;
        }
        let pointers = if lfs.code == Some(1) {
            let output = local(&[
                "grep",
                "-I",
                "-l",
                "--no-textconv",
                "-e",
                "^version https://git-lfs.github.com/spec/v1$",
                "HEAD",
                "--",
            ])
            .await?;
            if output.code != Some(1) {
                output.success(false, false)?;
            }
            output.code == Some(0)
        } else {
            true
        };
        Ok(Contents {
            has_submodules: index.submodules,
            has_lfs: pointers,
        })
    }
}

#[derive(Default)]
struct Output {
    code: Option<i32>,
    last: String,
    auth: bool,
    full: bool,
    submodules: bool,
}

impl Output {
    fn success(&self, public: bool, sensitive: bool) -> Result<(), HandlerError> {
        if self.code == Some(0) {
            Ok(())
        } else if self.full {
            Err(HandlerError::new(
                "disk_full",
                "there is not enough space for this project folder",
            ))
        } else if public && self.auth {
            Err(HandlerError::new(
                "url_not_public",
                "the server requires credentials",
            ))
        } else if sensitive || self.last.is_empty() {
            // A credential-bearing process may echo its authorization header in
            // arbitrary forms. Never persist or return its untrusted output.
            Err(HandlerError::new(
                "clone_failed",
                "Git could not clone the repository",
            ))
        } else {
            Err(HandlerError::new("clone_failed", &self.last))
        }
    }
}

#[cfg(not(windows))]
async fn spawn(mut command: Command) -> io::Result<Child> {
    // Git's helpers, such as `git-remote-https` and `index-pack`, join its
    // process group, so ending the group ends all of them.
    command.process_group(0).spawn()
}

/// How long to wait for killed helpers to exit. They do so at once unless one
/// is stuck in the kernel, and then the cleanup of its folder retries anyway.
#[cfg(not(windows))]
const GROUP_EXIT_WAIT: Duration = Duration::from_secs(2);

/// Kill an unfinished Git with every helper in its group, and wait until they
/// are gone, so nothing writes into the staging folder while it is deleted.
#[cfg(not(windows))]
async fn stop_group(child: &mut Child) {
    // The group's number is Git's process id. It can't be reused while Git is
    // unreaped, and `id` is `None` afterwards, so the signal must come before
    // the wait and can never reach an unrelated group.
    let Some(group) = child.id() else { return };
    if let Some(leader) = i32::try_from(group)
        .ok()
        .and_then(rustix::process::Pid::from_raw)
    {
        let _ = rustix::process::kill_process_group(leader, rustix::process::Signal::KILL);
    }
    let _ = child.kill().await;
    let deadline = tokio::time::Instant::now() + GROUP_EXIT_WAIT;
    while group_running(group) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Whether a process of the group still runs. One that has exited but was not
/// reaped yet no longer writes anything, so it doesn't count.
#[cfg(not(windows))]
fn group_running(group: u32) -> bool {
    use subc_os::process_group::{inspect, members};
    members(group).is_ok_and(|members| {
        members.into_iter().any(|pid| {
            matches!(inspect(pid), Ok(Some(process)) if process.pgid == group && !process.exited)
        })
    })
}

async fn run(
    mut child: Child,
    progress: Option<&watch::Sender<Progress>>,
    cancel: &CancellationToken,
) -> Result<Output, HandlerError> {
    #[cfg(not(windows))]
    let (stdout, stderr) = (
        child.stdout.take().expect("Git stdout is piped"),
        child.stderr.take().expect("Git stderr is piped"),
    );
    #[cfg(windows)]
    let (stdout, stderr) = child.take_output();
    let wait = async {
        let mut output = Output::default();
        // Read both pipes to their end before waiting for Git: a helper can
        // hold them open after Git exits, and until Git is waited for, its
        // process id still names its group, which a cancellation must kill.
        let (err, submodules) =
            tokio::try_join!(stderr_output(stderr, progress), submodules_in(stdout),)?;
        let status = child.wait().await?;
        output.code = status.code();
        let (last, auth, full) = err;
        output.last = last;
        output.auth = auth;
        output.full = full;
        output.submodules = submodules;
        Ok(output)
    };
    let result = tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(cancelled()),
        result = wait => result.map_err(io_error),
    };
    #[cfg(windows)]
    child.stop().await.map_err(io_error)?;
    #[cfg(not(windows))]
    if result.is_err() {
        stop_group(&mut child).await;
    }
    result
}

async fn stderr_output(
    input: impl tokio::io::AsyncRead + Unpin,
    progress: Option<&watch::Sender<Progress>>,
) -> io::Result<(String, bool, bool)> {
    let mut input = BufReader::new(input);
    let mut record = Vec::new();
    let (mut last, mut auth, mut full) = (String::new(), false, false);
    loop {
        let bytes = input.fill_buf().await?;
        if bytes.is_empty() {
            break;
        }
        let size = bytes
            .iter()
            .position(|byte| matches!(byte, b'\r' | b'\n'))
            .unwrap_or(bytes.len());
        let delimited = size < bytes.len();
        record.extend_from_slice(&bytes[..size.min(MAX_LINE.saturating_sub(record.len()))]);
        input.consume(size + usize::from(delimited));
        if delimited {
            let line = String::from_utf8_lossy(&record);
            let line = line.trim();
            if !line.is_empty() {
                let lower = line.to_ascii_lowercase();
                auth |= [
                    "terminal prompts disabled",
                    "authentication failed",
                    "authentication required",
                    "could not read username",
                    "unable to get password from user",
                    "requested url returned error: 401",
                ]
                .iter()
                .any(|needle| lower.contains(needle));
                full |= lower.contains("no space left on device")
                    || lower.contains("not enough space on the disk");
                if let Some(progress) = progress {
                    progress.send_if_modified(|value| parse_progress(value, line));
                }
                last = line.chars().filter(|c| !c.is_control()).collect();
            }
            record.clear();
        }
    }
    if !record.is_empty() {
        last = String::from_utf8_lossy(&record)
            .chars()
            .filter(|c| !c.is_control())
            .collect();
    }
    Ok((last, auth, full))
}

async fn submodules_in(input: impl tokio::io::AsyncRead + Unpin) -> io::Result<bool> {
    let mut input = BufReader::new(input);
    let mut prefix = Vec::new();
    let mut found = false;
    loop {
        let bytes = input.fill_buf().await?;
        if bytes.is_empty() {
            return Ok(found);
        }
        let size = bytes
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(bytes.len());
        let delimited = size < bytes.len();
        prefix.extend_from_slice(&bytes[..size.min(7usize.saturating_sub(prefix.len()))]);
        if delimited {
            found |= prefix == b"160000 ";
            prefix.clear();
        }
        input.consume(size + usize::from(delimited));
    }
}

fn parse_progress(progress: &mut Progress, line: &str) -> bool {
    let Some(line) = line.strip_prefix("Receiving objects:") else {
        return false;
    };
    let Some((_, rest)) = line.split_once('(') else {
        return false;
    };
    let Some((counts, rest)) = rest.split_once(')') else {
        return false;
    };
    let Some((objects, total)) = counts.split_once('/') else {
        return false;
    };
    let (Ok(objects), Ok(total_objects)) = (objects.parse::<u64>(), total.parse::<u64>()) else {
        return false;
    };
    let old = *progress;
    progress.objects = Some(objects);
    progress.total_objects = Some(total_objects);
    if let Some(rest) = rest.strip_prefix(',') {
        let mut fields = rest.split_whitespace();
        if let (Some(amount), Some(unit)) = (fields.next(), fields.next()) {
            let factor = match unit.trim_end_matches(',') {
                "bytes" | "B" => 1.0,
                "KiB" => 1024.0,
                "MiB" => 1048576.0,
                "GiB" => 1073741824.0,
                _ => 0.0,
            };
            if let Ok(amount) = amount.parse::<f64>() {
                if factor > 0.0 && amount.is_finite() && amount >= 0.0 {
                    progress.received_bytes = Some((amount * factor).round() as u64);
                }
            }
        }
    }
    *progress != old
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn project_folder_progress_reads_git_counts_and_binary_units() {
        let mut progress = Progress::default();
        assert!(!parse_progress(
            &mut progress,
            "remote: Counting objects: 100% (10/10)"
        ));
        assert!(parse_progress(
            &mut progress,
            "Receiving objects:  60% (6/10), 1.50 MiB | 200 KiB/s"
        ));
        assert_eq!(progress.objects, Some(6));
        assert_eq!(progress.total_objects, Some(10));
        assert_eq!(progress.received_bytes, Some(1_572_864));
        assert!(!parse_progress(
            &mut progress,
            "Receiving objects:  60% (6/10), 1.50 MiB | 200 KiB/s"
        ));
    }

    #[tokio::test]
    async fn project_folder_reports_git_progress_when_present() {
        use crate::project_folder::{copy_progress, Status};

        let stderr = concat!(
            "Receiving objects:  25% (1/4)\r",
            "Receiving objects: 100% (4/4), 363 bytes | 363 KiB/s, done.\n"
        );
        let (tx, rx) = watch::channel(Progress::default());
        stderr_output(stderr.as_bytes(), Some(&tx)).await.unwrap();

        let mut status = Status::preparing("folder-fixture-01".into());
        copy_progress(&mut status, *rx.borrow());
        assert_eq!(status.received_bytes, Some(363));
        assert_eq!(status.objects, Some(4));
        assert_eq!(status.total_objects, Some(4));
    }
}
