//! Live stdio transport for one agent process. Frames are newline-delimited
//! JSON over the containment seam: stdin is written on the async side behind a
//! mutex, while stdout and stderr are drained by blocking std threads. The
//! Tokio process module is deliberately not used.

use crate::{
    containment::{prepare_command, ContainedProcess, SpawnPolicy},
    error::{AppError, AppResult},
    harness::transport::{encode_frame, FrameError, FrameReader, StderrRing},
    tools::process::environment_key_is_allowed,
};
use serde_json::Value;
use std::{
    future::Future,
    io::{Read, Write},
    path::Path,
    process::{ChildStdin, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::mpsc::{Receiver, Sender};

/// The stdout read size. One read may contain several frames or part of one;
/// [`FrameReader`] keeps the remainder until the newline arrives.
const READ_BUFFER_BYTES: usize = 8 * 1024;

/// Frames the reader may queue ahead of the consumer. A full queue blocks the
/// reader, so the agent's stdout pipe applies backpressure instead of memory
/// growing without limit.
const FRAME_QUEUE_CAPACITY: usize = 256;

/// One live agent process and its framed stdio channels.
pub struct AgentProcess {
    process: ContainedProcess,
    stdin: Arc<Mutex<Option<ChildStdin>>>,
    frames: Receiver<Result<Value, FrameError>>,
    stderr: Arc<Mutex<StderrRing>>,
}

impl AgentProcess {
    /// Start an agent through the containment seam.
    ///
    /// The environment is cleared and rebuilt from the standard execution
    /// allowlist plus `env`, so provider credentials from the parent process
    /// never reach the agent by accident.
    pub fn spawn(
        policy: SpawnPolicy,
        program: &str,
        args: &[String],
        cwd: &Path,
        env: &[(String, String)],
    ) -> AppResult<Self> {
        let mut command = prepare_command(policy, program)?
            .args(args)
            .current_dir(cwd)
            .env_clear()
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        for (key, value) in std::env::vars_os() {
            if environment_key_is_allowed(&key) {
                command = command.env(key, value);
            }
        }
        for (key, value) in env {
            command = command.env(key, value);
        }

        let mut process = command.spawn().map_err(|_| {
            AppError::new(
                "agent_spawn_failed",
                "The agent process could not be started.",
            )
        })?;
        let stdin = process.take_stdin().ok_or_else(|| {
            AppError::new(
                "agent_spawn_failed",
                "The agent process did not provide standard input.",
            )
        })?;
        let stdout = process.take_stdout().ok_or_else(|| {
            AppError::new(
                "agent_spawn_failed",
                "The agent process did not provide standard output.",
            )
        })?;
        let stderr = process.take_stderr().ok_or_else(|| {
            AppError::new(
                "agent_spawn_failed",
                "The agent process did not provide standard error.",
            )
        })?;

        let (sender, frames) = tokio::sync::mpsc::channel(FRAME_QUEUE_CAPACITY);
        std::thread::Builder::new()
            .name("harness-agent-stdout".into())
            .spawn(move || read_stdout(stdout, sender))
            .map_err(|_| {
                AppError::new(
                    "agent_spawn_failed",
                    "The agent output reader could not be started.",
                )
            })?;

        let stderr_ring = Arc::new(Mutex::new(StderrRing::default()));
        let reader_ring = Arc::clone(&stderr_ring);
        std::thread::Builder::new()
            .name("harness-agent-stderr".into())
            .spawn(move || read_stderr(stderr, reader_ring))
            .map_err(|_| {
                AppError::new(
                    "agent_spawn_failed",
                    "The agent error reader could not be started.",
                )
            })?;

        Ok(Self {
            process,
            stdin: Arc::new(Mutex::new(Some(stdin))),
            frames,
            stderr: stderr_ring,
        })
    }

    /// Encode and write one frame, then flush so the agent sees it immediately.
    /// A frame that cannot be encoded is refused before any byte is written.
    ///
    /// The returned future owns everything it needs, so it is `Send` and can be
    /// awaited from any task even though `AgentProcess` itself is not `Sync`.
    /// The write runs on a blocking thread, so a stalled agent cannot hold a
    /// runtime worker.
    pub fn send(&self, frame: &Value) -> impl Future<Output = AppResult<()>> + Send + 'static {
        let encoded = encode_frame(frame).map_err(frame_encode_error);
        let stdin = Arc::clone(&self.stdin);
        async move {
            let bytes = encoded?;
            tokio::task::spawn_blocking(move || {
                let mut guard = stdin.lock().map_err(|_| disconnected())?;
                let Some(stdin) = guard.as_mut() else {
                    return Err(disconnected());
                };
                stdin
                    .write_all(&bytes)
                    .and_then(|_| stdin.flush())
                    .map_err(|_| disconnected())
            })
            .await
            .map_err(|_| disconnected())?
        }
    }

    /// The next decoded frame, in order. Returns `None` after stdout closes and
    /// every delivered frame has been received.
    pub async fn next_frame(&mut self) -> Option<Result<Value, FrameError>> {
        self.frames.recv().await
    }

    /// The retained tail of the agent's stderr, for diagnostics.
    pub fn stderr_tail(&self) -> String {
        match self.stderr.lock() {
            Ok(ring) => ring.text(),
            Err(poisoned) => poisoned.into_inner().text(),
        }
    }

    /// Close stdin, give the agent `grace` to exit, then kill the tree.
    pub async fn shutdown(mut self, grace: Duration) {
        self.close_stdin();
        match tokio::time::timeout(grace, self.process.wait_async()).await {
            Ok(Ok(_)) => {}
            Ok(Err(_)) | Err(_) => {
                let _ = self.process.kill();
                let _ = self.process.wait();
            }
        }
    }

    fn close_stdin(&mut self) {
        if let Ok(mut stdin) = self.stdin.lock() {
            stdin.take();
        }
    }
}

impl Drop for AgentProcess {
    fn drop(&mut self) {
        // The containment layer kills the tree on Windows; the uncontained test
        // path and an early return from `spawn` need the explicit kill.
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

/// Drain stdout on a blocking thread, decoding every complete frame and
/// forwarding it to the async receiver. Dropping the sender after EOF is what
/// makes [`AgentProcess::next_frame`] return `None`.
fn read_stdout(mut stdout: std::process::ChildStdout, sender: Sender<Result<Value, FrameError>>) {
    let mut reader = FrameReader::new();
    let mut buffer = [0u8; READ_BUFFER_BYTES];
    loop {
        match stdout.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(count) => {
                for frame in reader.push(&buffer[..count]) {
                    if sender.blocking_send(frame).is_err() {
                        return;
                    }
                }
            }
        }
    }
    if let Some(frame) = reader.finish() {
        let _ = sender.blocking_send(frame);
    }
}

/// Drain stderr on a blocking thread into the shared bounded ring.
fn read_stderr(mut stderr: std::process::ChildStderr, ring: Arc<Mutex<StderrRing>>) {
    let mut buffer = [0u8; READ_BUFFER_BYTES];
    loop {
        match stderr.read(&mut buffer) {
            Ok(0) | Err(_) => break,
            Ok(count) => match ring.lock() {
                Ok(mut ring) => ring.push(&buffer[..count]),
                Err(_) => break,
            },
        }
    }
}

fn frame_encode_error(error: FrameError) -> AppError {
    match error {
        FrameError::Oversized => AppError::new(
            "agent_frame_oversized",
            "The agent frame exceeds the 8 MiB frame limit.",
        ),
        FrameError::Malformed { .. } | FrameError::Unencodable => AppError::new(
            "agent_frame_unencodable",
            "The agent frame could not be encoded.",
        ),
    }
}

fn disconnected() -> AppError {
    AppError::new(
        "agent_disconnected",
        "The agent process is no longer connected.",
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{containment::ProfileKind, harness::transport::MAX_FRAME_BYTES};
    use serde_json::json;
    use std::time::Instant;

    const FAKE_AGENT_STDERR: &str = "fake agent stderr ready";

    #[cfg(windows)]
    const FAKE_AGENT_SCRIPT: &str = r#"$ErrorActionPreference = 'Stop'
[Console]::Error.WriteLine('fake agent stderr ready')
[Console]::Out.WriteLine('not json')
[Console]::Out.Flush()
while ($true) {
    $line = [Console]::In.ReadLine()
    if ($null -eq $line) {
        Start-Sleep -Milliseconds 50
        continue
    }
    [Console]::Out.WriteLine($line)
    [Console]::Out.Flush()
    if ($line.Contains('"exit":true')) {
        exit 0
    }
}
"#;

    #[cfg(unix)]
    const FAKE_AGENT_SCRIPT: &str = r#"#!/bin/sh
echo 'fake agent stderr ready' >&2
echo 'not json'
while IFS= read -r line; do
    printf '%s\n' "$line"
    case "$line" in
        *'"exit":true'*) exit 0 ;;
    esac
done
while :; do sleep 1; done
"#;

    fn write_script(path: &Path, body: &str) {
        std::fs::write(path, body).expect("write the fake agent script");
    }

    #[cfg(windows)]
    fn fake_agent_command(directory: &Path) -> (String, Vec<String>) {
        let script = directory.join("fake-agent.ps1");
        write_script(&script, FAKE_AGENT_SCRIPT);
        (
            "powershell.exe".into(),
            vec![
                "-NoProfile".into(),
                "-ExecutionPolicy".into(),
                "Bypass".into(),
                "-File".into(),
                script.to_string_lossy().into_owned(),
            ],
        )
    }

    #[cfg(unix)]
    fn fake_agent_command(directory: &Path) -> (String, Vec<String>) {
        let script = directory.join("fake-agent.sh");
        write_script(&script, FAKE_AGENT_SCRIPT);
        ("sh".into(), vec![script.to_string_lossy().into_owned()])
    }

    fn spawn_fake_agent() -> (tempfile::TempDir, AgentProcess) {
        let directory = tempfile::tempdir().expect("create the fake agent directory");
        let (program, args) = fake_agent_command(directory.path());
        let agent = AgentProcess::spawn(
            SpawnPolicy::uncontained_for_tests(ProfileKind::Harness),
            &program,
            &args,
            directory.path(),
            &[],
        )
        .expect("spawn the fake agent");
        (directory, agent)
    }

    async fn next_non_error_frame(agent: &mut AgentProcess) -> Value {
        loop {
            match agent.next_frame().await {
                Some(Ok(frame)) => return frame,
                Some(Err(_)) => continue,
                None => panic!("the fake agent closed stdout before echoing the frame"),
            }
        }
    }

    #[tokio::test]
    async fn a_sent_frame_comes_back_unchanged() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let (_directory, mut agent) = spawn_fake_agent();
            let frame = json!({"id": 1, "method": "ping", "params": {"text": "hello"}});
            agent.send(&frame).await.expect("send the frame");
            assert_eq!(next_non_error_frame(&mut agent).await, frame);
        })
        .await
        .expect("the frame roundtrip timed out");
    }

    #[tokio::test]
    async fn a_malformed_first_output_does_not_stop_the_next_frame() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let (_directory, mut agent) = spawn_fake_agent();
            let greeting = agent
                .next_frame()
                .await
                .expect("the agent closed stdout before its greeting");
            assert!(matches!(greeting, Err(FrameError::Malformed { .. })));

            let frame = json!({"id": 2, "method": "ping"});
            agent.send(&frame).await.expect("send the frame");
            assert_eq!(next_non_error_frame(&mut agent).await, frame);
        })
        .await
        .expect("the malformed-frame test timed out");
    }

    #[tokio::test]
    async fn an_exit_frame_ends_the_agent_and_then_stdout_closes() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let (_directory, mut agent) = spawn_fake_agent();
            agent
                .send(&json!({"exit": true}))
                .await
                .expect("send the exit frame");

            let closed = tokio::time::timeout(Duration::from_secs(5), async {
                loop {
                    match agent.next_frame().await {
                        Some(Ok(frame)) => assert_eq!(frame, json!({"exit": true})),
                        Some(Err(_)) => {}
                        None => return,
                    }
                }
            })
            .await;
            assert!(
                closed.is_ok(),
                "next_frame did not return None within 5 seconds"
            );
        })
        .await
        .expect("the exit test timed out");
    }

    #[tokio::test]
    async fn shutdown_ends_a_non_exiting_agent_within_the_deadline() {
        let (_directory, agent) = spawn_fake_agent();
        let started = Instant::now();
        tokio::time::timeout(
            Duration::from_secs(5),
            agent.shutdown(Duration::from_millis(200)),
        )
        .await
        .expect("shutdown did not return within 5 seconds");
        assert!(started.elapsed() < Duration::from_secs(5));
    }

    #[tokio::test]
    async fn the_stderr_line_reaches_the_tail_within_five_seconds() {
        let (_directory, agent) = spawn_fake_agent();
        let tail = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let tail = agent.stderr_tail();
                if tail.contains(FAKE_AGENT_STDERR) {
                    return tail;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("the stderr line did not appear within 5 seconds");
        assert!(tail.contains(FAKE_AGENT_STDERR));
    }

    #[tokio::test]
    async fn an_oversized_outgoing_frame_is_refused_without_reaching_the_agent() {
        tokio::time::timeout(Duration::from_secs(10), async {
            let (_directory, mut agent) = spawn_fake_agent();
            let oversized = json!({ "text": "a".repeat(MAX_FRAME_BYTES) });
            let error = agent
                .send(&oversized)
                .await
                .expect_err("an oversized frame must be refused");
            assert_eq!(error.code, "agent_frame_oversized");

            // If any byte of the refused frame had reached the agent, the next
            // line would be corrupted rather than echoed as one whole frame.
            let frame = json!({"id": 3, "method": "after-oversize"});
            agent.send(&frame).await.expect("send the next frame");
            assert_eq!(next_non_error_frame(&mut agent).await, frame);
        })
        .await
        .expect("the oversized-frame test timed out");
    }

    #[test]
    fn a_blocked_policy_starts_no_agent() {
        let directory = tempfile::tempdir().expect("create the test directory");
        let result = AgentProcess::spawn(
            SpawnPolicy::new(ProfileKind::Harness, false, true),
            "jevcode-fake-agent-that-does-not-exist",
            &[],
            directory.path(),
            &[],
        );
        let error = match result {
            Ok(_) => panic!("a blocked policy must not start an agent"),
            Err(error) => error,
        };
        assert_eq!(error.code, "containment_unavailable");
    }
}
