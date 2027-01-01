//! Cross-platform OS subprocess management with deterministic process-tree cleanup.
//!
//! - **Windows:** Assigns each child process to an anonymous Win32 Job Object configured with
//!   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and an associated I/O Completion Port (IOCP), spawns
//!   with `CREATE_NO_WINDOW`, and on `kill_tree()` explicitly calls `TerminateJobObject` and waits
//!   (bounded) for `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` on the IOCP so grandchildren
//!   (`dart.bat`/`npx` -> `cmd.exe` -> child) release CWD and file handles before return.
//! - **Unix:** Places each child into its own process group (`setpgid(0, 0)`) and tears down the
//!   entire process group via `killpg` on kill/drop.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use tokio::process::{Child, ChildStderr, ChildStdin, ChildStdout, Command};

use crate::error::{AcpdError, Result};

/// Configuration for spawning an ACP agent subprocess.
#[derive(Debug, Clone)]
pub struct SpawnConfig {
    pub command: String,
    pub args: Vec<String>,
    pub working_dir: Option<PathBuf>,
    pub env: BTreeMap<String, String>,
    pub fallback_search_paths: Vec<String>,
}

/// Expands `${VAR}` placeholders in a path or env template against `env_overrides` and `std::env`.
pub fn expand_template(template: &str, env_overrides: Option<&BTreeMap<String, String>>) -> String {
    let mut out = String::with_capacity(template.len());
    let bytes = template.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'$' && i + 1 < bytes.len() && bytes[i + 1] == b'{' {
            if let Some(close_rel) = template[i + 2..].find('}') {
                let var_name = &template[i + 2..i + 2 + close_rel];
                let resolved = lookup_env(var_name, env_overrides).unwrap_or_default();
                out.push_str(&resolved);
                i = i + 2 + close_rel + 1;
                continue;
            }
        }
        let ch = template[i..].chars().next().unwrap();
        out.push(ch);
        i += ch.len_utf8();
    }
    out
}

fn lookup_env(key: &str, env_overrides: Option<&BTreeMap<String, String>>) -> Option<String> {
    if let Some(map) = env_overrides {
        if let Some(val) = map.get(key) {
            return Some(val.clone());
        }
    }
    if let Ok(val) = std::env::var(key) {
        if !val.is_empty() {
            return Some(val);
        }
    }
    if key == "HOME" {
        if let Ok(profile) = std::env::var("USERPROFILE") {
            if !profile.is_empty() {
                return Some(profile);
            }
        }
    }
    None
}

/// Resolves `command` to a concrete executable path on disk by checking:
/// 1. Direct path (when `command` contains a path separator or exists directly)
/// 2. `PATH` entries (prioritizing `.exe`/`.cmd`/`.bat`/`.com` over extensionless POSIX shims on Windows)
/// 3. Expanded `fallback_search_paths`
pub fn resolve_executable(
    command: &str,
    fallback_search_paths: &[String],
    env_overrides: Option<&BTreeMap<String, String>>,
) -> Option<PathBuf> {
    let trimmed = command.trim();
    if trimmed.is_empty() {
        return None;
    }

    if trimmed.contains('\\') || trimmed.contains('/') {
        return resolve_candidate_file(Path::new(trimmed));
    }
    if let Some(hit) = resolve_candidate_file(Path::new(trimmed)) {
        return Some(hit);
    }

    if let Some(path_var) =
        lookup_env("PATH", env_overrides).or_else(|| lookup_env("Path", env_overrides))
    {
        for dir in std::env::split_paths(&path_var) {
            if dir.as_os_str().is_empty() {
                continue;
            }
            if let Some(hit) = resolve_candidate_file(&dir.join(trimmed)) {
                return Some(hit);
            }
        }
    }

    for template in fallback_search_paths {
        let expanded = expand_template(template, env_overrides);
        let candidate = PathBuf::from(expanded.trim());
        if let Some(hit) = resolve_candidate_file(&candidate) {
            return Some(hit);
        }
        if candidate.is_dir() {
            if let Some(hit) = resolve_candidate_file(&candidate.join(trimmed)) {
                return Some(hit);
            }
        }
    }

    None
}

fn resolve_candidate_file(candidate: &Path) -> Option<PathBuf> {
    #[cfg(windows)]
    {
        // On Windows, PATHEXT executables (.exe/.cmd/.bat/.com) MUST take priority over
        // extensionless POSIX shell shims (e.g., npm's `grok` / `npx` alongside `grok.cmd` /
        // `npx.cmd`), which fail Win32 CreateProcess with os error 193.
        if candidate.extension().is_none() {
            let base = candidate.as_os_str().to_string_lossy();
            for ext in [".exe", ".cmd", ".bat", ".com"] {
                let with_ext = PathBuf::from(format!("{base}{ext}"));
                if with_ext.is_file() {
                    return Some(with_ext);
                }
            }
            return None;
        }
        if candidate.is_file() {
            return Some(candidate.to_path_buf());
        }
        None
    }
    #[cfg(not(windows))]
    {
        if candidate.is_file() {
            return Some(candidate.to_path_buf());
        }
        None
    }
}

/// Bounded wall-clock wait for Win32 Job Object descendant termination
/// (`JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` via IOCP).
/// Combined with [`CHILD_WAIT_TIMEOUT`] (`1s`), keeps total `kill_tree()` <= `4s`, strictly
/// below the client teardown RPC timeout (`5s`) and engine `shutdown_teardown_join` (`6s`).
#[cfg(windows)]
const WIN32_JOB_TERMINATE_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(3);

/// Bounded wall-clock wait for direct child exit after kill signal / job termination.
const CHILD_WAIT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// Deterministic outcome reported by [`JobObjectGuard::terminate_and_wait`].
#[cfg(windows)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JobDrainOutcome {
    /// Kernel posted `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` on the job's IOCP before the deadline.
    Drained,
    /// Deadline elapsed or `GetQueuedCompletionStatus` failed before observing
    /// `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO`.
    TimedOutOrIocpError,
    /// No IOCP was associated with the Job Object; `TerminateJobObject` was issued without waiting.
    NoIocp,
}

#[cfg(windows)]
struct JobObjectGuard {
    handle: windows_sys::Win32::Foundation::HANDLE,
    iocp: windows_sys::Win32::Foundation::HANDLE,
}

#[cfg(windows)]
unsafe impl Send for JobObjectGuard {}

#[cfg(windows)]
unsafe impl Sync for JobObjectGuard {}

#[cfg(windows)]
impl JobObjectGuard {
    fn create_and_assign(child: &Child) -> Option<Self> {
        use std::mem::{size_of, zeroed};
        use windows_sys::Win32::Foundation::{CloseHandle, INVALID_HANDLE_VALUE};
        use windows_sys::Win32::System::JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW,
            JobObjectAssociateCompletionPortInformation, JobObjectExtendedLimitInformation,
            SetInformationJobObject, JOBOBJECT_ASSOCIATE_COMPLETION_PORT,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        };
        use windows_sys::Win32::System::IO::CreateIoCompletionPort;

        let raw_proc = child.raw_handle()?;
        // SAFETY: Win32 CreateJobObjectW with null security attributes & name creates a valid anonymous job handle.
        let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if job.is_null() {
            return None;
        }
        // SAFETY: Zero-initializing POD Win32 struct.
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: Valid job handle and struct pointer with matching byte size.
        let set_ok = unsafe {
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if set_ok == 0 {
            unsafe { CloseHandle(job) };
            return None;
        }

        // Create and associate an anonymous IOCP BEFORE assigning the process so no
        // `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` notification can be missed.
        // SAFETY: Creating a standalone anonymous I/O completion port with INVALID_HANDLE_VALUE.
        let mut iocp =
            unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 1) };
        if !iocp.is_null() {
            let assoc = JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
                CompletionKey: job,
                CompletionPort: iocp,
            };
            // SAFETY: Valid job handle and matching POD struct pointer/size.
            let assoc_ok = unsafe {
                SetInformationJobObject(
                    job,
                    JobObjectAssociateCompletionPortInformation,
                    (&assoc as *const JOBOBJECT_ASSOCIATE_COMPLETION_PORT).cast(),
                    size_of::<JOBOBJECT_ASSOCIATE_COMPLETION_PORT>() as u32,
                )
            };
            if assoc_ok == 0 {
                unsafe { CloseHandle(iocp) };
                iocp = std::ptr::null_mut();
            }
        }

        // SAFETY: Valid job handle and live child process handle.
        let assign_ok = unsafe { AssignProcessToJobObject(job, raw_proc) };
        if assign_ok == 0 {
            // May fail if process already exited or is inside a nested non-breakaway job; drop handles cleanly.
            unsafe {
                CloseHandle(job);
                if !iocp.is_null() {
                    CloseHandle(iocp);
                }
            }
            return None;
        }
        Some(Self { handle: job, iocp })
    }

    /// Explicitly terminates all processes in the Job Object and waits (bounded by `timeout`)
    /// strictly for `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` on the associated IOCP.
    ///
    /// Note: `TerminateJobObject` synchronously zeroes `ActiveProcesses` in job accounting
    /// *before* member processes finish kernel handle-table teardown (including CWD directory
    /// handles). Only `JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO` on the IOCP guarantees that every
    /// member process has completed exit rundown.
    fn terminate_and_wait(self, timeout: std::time::Duration) -> JobDrainOutcome {
        use std::time::Instant;
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;
        use windows_sys::Win32::System::SystemServices::JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO;
        use windows_sys::Win32::System::IO::GetQueuedCompletionStatus;

        if self.handle.is_null() {
            return JobDrainOutcome::Drained;
        }
        // SAFETY: Valid job handle; terminates every direct and descendant process in the job.
        let _ = unsafe { TerminateJobObject(self.handle, 1) };

        if self.iocp.is_null() {
            tracing::warn!(
                "Win32 Job Object has no associated IOCP; TerminateJobObject issued without waiting for JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO"
            );
            return JobDrainOutcome::NoIocp;
        }

        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return JobDrainOutcome::TimedOutOrIocpError;
            }
            let timeout_ms = remaining.as_millis().min(u32::MAX as u128).max(1) as u32;
            let mut msg_id: u32 = 0;
            let mut key: usize = 0;
            let mut overlapped: *mut windows_sys::Win32::System::IO::OVERLAPPED =
                std::ptr::null_mut();
            // SAFETY: Valid IOCP handle and stack-allocated output pointers.
            let ok = unsafe {
                GetQueuedCompletionStatus(
                    self.iocp,
                    &mut msg_id,
                    &mut key,
                    &mut overlapped,
                    timeout_ms,
                )
            };
            if ok == 0 {
                return JobDrainOutcome::TimedOutOrIocpError;
            }
            if msg_id == JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO && key == self.handle as usize {
                return JobDrainOutcome::Drained;
            }
        }
        // `self` drops on every return path, closing both `handle` and `iocp`.
    }
}

#[cfg(windows)]
impl Drop for JobObjectGuard {
    fn drop(&mut self) {
        // SAFETY: Closing the job object handle triggers KILL_ON_JOB_CLOSE for the child tree;
        // closing the associated IOCP afterward releases the kernel completion port cleanly.
        unsafe {
            if !self.handle.is_null() {
                windows_sys::Win32::Foundation::CloseHandle(self.handle);
                self.handle = std::ptr::null_mut();
            }
            if !self.iocp.is_null() {
                windows_sys::Win32::Foundation::CloseHandle(self.iocp);
                self.iocp = std::ptr::null_mut();
            }
        }
    }
}

/// Supervised child subprocess with guaranteed process-tree cleanup.
pub struct ManagedChild {
    resolved_executable: PathBuf,
    child: Child,
    #[cfg(windows)]
    job: Option<JobObjectGuard>,
    #[cfg(unix)]
    pgid: Option<i32>,
}

impl ManagedChild {
    /// Spawns the configured subprocess with piped stdio and OS process-tree supervision.
    pub fn spawn(config: &SpawnConfig) -> Result<Self> {
        let resolved = resolve_executable(
            &config.command,
            &config.fallback_search_paths,
            Some(&config.env),
        )
        .ok_or_else(|| {
            AcpdError::NotFound(format!(
                "executable \"{}\" was not found on PATH or fallback paths",
                config.command
            ))
        })?;

        let mut cmd = build_command(&resolved, &config.args);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .kill_on_drop(true);

        if let Some(dir) = &config.working_dir {
            if dir.exists() {
                cmd.current_dir(dir);
            }
        }
        for (k, v) in &config.env {
            cmd.env(k, v);
        }

        #[cfg(windows)]
        {
            use windows_sys::Win32::System::Threading::CREATE_NO_WINDOW;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        #[cfg(unix)]
        {
            // SAFETY: setpgid(0, 0), close_range(..., CLOSE_RANGE_CLOEXEC),
            // getrlimit, and fcntl(F_SETFD) are all async-signal-safe with zero
            // heap allocation or locking. Marking inherited FDs >= 3 as
            // FD_CLOEXEC ensures Android/Flutter graphics handles (e.g.
            // /dev/kgsl-3d0, SurfaceView dmabufs, Skia cache dirs) are closed
            // atomically by the kernel on execve while keeping Rust stdlib's
            // internal exec error-reporting pipe intact if execve fails.
            unsafe {
                cmd.pre_exec(|| {
                    libc::setpgid(0, 0);
                    mark_inherited_fds_cloexec();
                    Ok(())
                });
            }
        }

        let child = cmd.spawn().map_err(|err| {
            AcpdError::Transport(format!("failed to spawn {}: {err}", resolved.display()))
        })?;

        #[cfg(windows)]
        let job = JobObjectGuard::create_and_assign(&child);

        #[cfg(unix)]
        let pgid = child.id().map(|pid| pid as i32);

        Ok(Self {
            resolved_executable: resolved,
            child,
            #[cfg(windows)]
            job,
            #[cfg(unix)]
            pgid,
        })
    }

    pub fn resolved_executable(&self) -> &Path {
        &self.resolved_executable
    }

    pub fn id(&self) -> Option<u32> {
        self.child.id()
    }

    pub fn take_stdin(&mut self) -> Option<ChildStdin> {
        self.child.stdin.take()
    }

    pub fn take_stdout(&mut self) -> Option<ChildStdout> {
        self.child.stdout.take()
    }

    pub fn take_stderr(&mut self) -> Option<ChildStderr> {
        self.child.stderr.take()
    }

    /// Waits for the child process to exit and returns its exit code (or `-1` if terminated by signal).
    pub async fn wait(&mut self) -> std::io::Result<i32> {
        let status = self.child.wait().await?;
        Ok(status.code().unwrap_or(-1))
    }

    /// Terminates the child process and its entire descendant tree, waiting (bounded)
    /// for OS process-tree teardown before returning.
    pub async fn kill_tree(&mut self) {
        #[cfg(windows)]
        {
            if let Some(job) = self.job.take() {
                let _ = tokio::task::spawn_blocking(move || {
                    let outcome = job.terminate_and_wait(WIN32_JOB_TERMINATE_WAIT_TIMEOUT);
                    if outcome == JobDrainOutcome::TimedOutOrIocpError {
                        tracing::warn!(
                            timeout_ms = WIN32_JOB_TERMINATE_WAIT_TIMEOUT.as_millis() as u64,
                            "timed out waiting for Win32 Job Object JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO"
                        );
                    }
                })
                .await;
            }
        }
        #[cfg(unix)]
        {
            if let Some(pgid) = self.pgid.take() {
                unsafe {
                    libc::killpg(pgid, libc::SIGTERM);
                }
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                unsafe {
                    libc::killpg(pgid, libc::SIGKILL);
                }
            }
        }
        let _ = self.child.start_kill();
        let _ = tokio::time::timeout(CHILD_WAIT_TIMEOUT, self.child.wait()).await;
    }
}

#[cfg(unix)]
impl Drop for ManagedChild {
    fn drop(&mut self) {
        if let Some(pgid) = self.pgid.take() {
            unsafe {
                libc::killpg(pgid, libc::SIGKILL);
            }
        }
    }
}

fn build_command(resolved: &Path, args: &[String]) -> Command {
    #[cfg(windows)]
    {
        let is_batch = matches!(
            resolved
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| e.to_ascii_lowercase())
                .as_deref(),
            Some("cmd" | "bat")
        );
        if is_batch {
            let mut cmd = Command::new("cmd.exe");
            cmd.arg("/d").arg("/c").arg(resolved).args(args);
            return cmd;
        }
    }
    let mut cmd = Command::new(resolved);
    cmd.args(args);
    cmd
}

/// Marks every inherited file descriptor `>= 3` as `FD_CLOEXEC` inside a
/// `pre_exec` hook.
///
/// Using `CLOSE_RANGE_CLOEXEC` / `F_SETFD` instead of `close()` keeps Rust
/// stdlib's internal `O_CLOEXEC` error-reporting pipe intact if `execve` fails,
/// while guaranteeing the kernel atomically closes all leaked host FDs (such as
/// Android `/dev/kgsl-3d0` or `SurfaceView` `dmabuf` handles in embedded FFI
/// hosts) as soon as `execve` succeeds.
#[cfg(unix)]
unsafe fn mark_inherited_fds_cloexec() {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        // Linux UAPI <linux/close_range.h>: CLOSE_RANGE_CLOEXEC = (1U << 2)
        const CLOSE_RANGE_CLOEXEC: libc::c_uint = 1 << 2;
        // Fast path on Linux/Android kernels >= 5.11: O(open_fds) in kernel.
        // SAFETY: async-signal-safe raw syscall with no heap allocation.
        let rc = unsafe {
            libc::syscall(
                libc::SYS_close_range,
                3 as libc::c_uint,
                libc::c_uint::MAX,
                CLOSE_RANGE_CLOEXEC,
            )
        };
        if rc == 0 {
            return;
        }
    }

    // Fallback for older Linux/Android kernels (< 5.11), restricted seccomp
    // profiles, and macOS/BSD.
    const DEFAULT_MAX_FD: libc::c_int = 4096;
    const CAP_MAX_FD: libc::rlim_t = 32768;
    let mut rl = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let max_fd = if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } == 0 && rl.rlim_cur > 3
    {
        rl.rlim_cur.min(CAP_MAX_FD) as libc::c_int
    } else {
        DEFAULT_MAX_FD
    };

    for fd in 3..max_fd {
        // FD_CLOEXEC is the sole POSIX descriptor flag; ignoring EBADF avoids
        // an extra F_GETFD syscall per slot.
        unsafe {
            libc::fcntl(fd, libc::F_SETFD, libc::FD_CLOEXEC);
        }
    }
}

/// Spawns a cross-platform wrapper -> grandchild process tree holding `dir` as its CWD
/// and waits deterministically for the grandchild itself to emit stdout readiness.
#[cfg(test)]
pub(crate) async fn spawn_test_grandchild(dir: &Path) -> Result<ManagedChild> {
    use tokio::io::{AsyncBufReadExt, BufReader};

    #[cfg(windows)]
    let config = {
        // Simulate a `.cmd` wrapper (`dart.bat` / `npx.cmd`) -> `cmd.exe` -> grandchild
        // executable (`ping.exe`) holding `dir` as its CWD.
        let wrapper = dir.join("launch_grandchild.cmd");
        std::fs::write(&wrapper, "@echo off\r\nping -n 60 127.0.0.1\r\n")
            .map_err(|err| AcpdError::Transport(format!("write cmd failed: {err}")))?;
        SpawnConfig {
            command: wrapper.to_string_lossy().into_owned(),
            args: vec![],
            working_dir: Some(dir.to_path_buf()),
            env: BTreeMap::new(),
            fallback_search_paths: vec![],
        }
    };

    #[cfg(not(windows))]
    let config = SpawnConfig {
        command: "sh".to_string(),
        args: vec![
            "-c".to_string(),
            "sh -c 'echo GRANDCHILD_READY; exec sleep 60'".to_string(),
        ],
        working_dir: Some(dir.to_path_buf()),
        env: BTreeMap::new(),
        fallback_search_paths: vec![],
    };

    let mut child = ManagedChild::spawn(&config)?;
    let stdout = child.take_stdout().expect("grandchild stdout");
    let mut reader = BufReader::new(stdout);
    let mut buf = Vec::new();
    // Use raw byte reads + lossy UTF-8 conversion because localized Windows `ping.exe`
    // writes using the active OEM codepage (e.g. GBK/CP936).
    tokio::time::timeout(std::time::Duration::from_secs(10), async {
        loop {
            buf.clear();
            let n = reader
                .read_until(b'\n', &mut buf)
                .await
                .expect("read stdout");
            assert!(n > 0, "grandchild exited before signaling ready");
            let text = String::from_utf8_lossy(&buf);
            #[cfg(windows)]
            let ready = text.contains("127.0.0.1");
            #[cfg(not(windows))]
            let ready = text.contains("GRANDCHILD_READY");
            if ready {
                break;
            }
        }
    })
    .await
    .expect("timed out waiting for grandchild ready");
    drop(reader);
    Ok(child)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expands_env_templates() {
        let mut env = BTreeMap::new();
        env.insert("HOME".to_string(), "/home/alice".to_string());
        env.insert(
            "LOCALAPPDATA".to_string(),
            "C:\\Users\\alice\\AppData\\Local".to_string(),
        );
        assert_eq!(
            expand_template("${HOME}/.local/bin/agy", Some(&env)),
            "/home/alice/.local/bin/agy"
        );
        assert_eq!(
            expand_template("${LOCALAPPDATA}/agy/bin/agy.exe", Some(&env)),
            "C:\\Users\\alice\\AppData\\Local/agy/bin/agy.exe"
        );
    }

    #[tokio::test]
    async fn spawns_and_cleans_up_child_process() {
        #[cfg(windows)]
        let config = SpawnConfig {
            command: "cmd.exe".to_string(),
            args: vec!["/c".to_string(), "echo hello-acpd".to_string()],
            working_dir: None,
            env: BTreeMap::new(),
            fallback_search_paths: vec![],
        };
        #[cfg(not(windows))]
        let config = SpawnConfig {
            command: "sh".to_string(),
            args: vec!["-c".to_string(), "echo hello-acpd".to_string()],
            working_dir: None,
            env: BTreeMap::new(),
            fallback_search_paths: vec![],
        };

        let mut child = ManagedChild::spawn(&config).expect("spawn child");
        let mut stdout = child.take_stdout().expect("stdout");
        let mut output = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut stdout, &mut output)
            .await
            .expect("read stdout");
        let code = child.wait().await.expect("wait");
        assert_eq!(code, 0);
        assert!(output.contains("hello-acpd"));
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_prefers_cmd_over_extensionless_posix_npm_shim() {
        let tmp = std::env::temp_dir().join(format!(
            "acpd_win_shim_test_{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&tmp).expect("create temp dir");
        // Write an extensionless POSIX shim (like npm's `grok` / `npx`) alongside `grok.cmd`.
        std::fs::write(tmp.join("grok"), "#!/bin/sh\necho posix\n").expect("write posix shim");
        std::fs::write(
            tmp.join("grok.cmd"),
            "@echo off\r\necho grok-win-cmd-ok\r\n",
        )
        .expect("write cmd shim");

        let mut env = BTreeMap::new();
        env.insert("PATH".to_string(), tmp.to_string_lossy().into_owned());

        let resolved = resolve_executable("grok", &[], Some(&env)).expect("resolve grok.cmd");
        assert_eq!(
            resolved.extension().and_then(|e| e.to_str()),
            Some("cmd"),
            "must resolve grok.cmd rather than extensionless POSIX shim"
        );

        let mut child = ManagedChild::spawn(&SpawnConfig {
            command: "grok".to_string(),
            args: vec![],
            working_dir: None,
            env,
            fallback_search_paths: vec![],
        })
        .expect("spawn grok.cmd");
        let mut stdout = child.take_stdout().expect("stdout");
        let mut output = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut stdout, &mut output)
            .await
            .expect("read stdout");
        let code = child.wait().await.expect("wait");
        let _ = std::fs::remove_dir_all(&tmp);

        assert_eq!(code, 0);
        assert!(output.contains("grok-win-cmd-ok"));
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn unix_child_does_not_inherit_non_cloexec_fds() {
        use std::os::fd::RawFd;

        let mut fds: [RawFd; 2] = [-1, -1];
        // SAFETY: valid 2-element fd array.
        assert_eq!(unsafe { libc::pipe(fds.as_mut_ptr()) }, 0);
        let read_fd = fds[0];
        let write_fd = fds[1];
        // Explicitly clear FD_CLOEXEC to simulate an inherited host GPU/dmabuf FD.
        unsafe {
            libc::fcntl(read_fd, libc::F_SETFD, 0);
            libc::fcntl(write_fd, libc::F_SETFD, 0);
        }

        let config = SpawnConfig {
            command: "sh".to_string(),
            args: vec![
                "-c".to_string(),
                format!("if (: <&{read_fd}) 2>/dev/null; then echo LEAKED; else echo CLOSED; fi"),
            ],
            working_dir: None,
            env: BTreeMap::new(),
            fallback_search_paths: vec![],
        };

        let mut child = ManagedChild::spawn(&config).expect("spawn child");
        let mut stdout = child.take_stdout().expect("stdout");
        let mut output = String::new();
        tokio::io::AsyncReadExt::read_to_string(&mut stdout, &mut output)
            .await
            .expect("read stdout");
        let code = child.wait().await.expect("wait");

        unsafe {
            libc::close(read_fd);
            libc::close(write_fd);
        }

        assert_eq!(code, 0);
        assert_eq!(output.trim(), "CLOSED");
    }

    #[tokio::test]
    async fn kill_tree_releases_grandchild_cwd_30_of_30_without_retry() {
        for round in 0..30 {
            let tmp = std::env::temp_dir().join(format!(
                "acpd_kill_tree_cwd_round_{round}_{}",
                uuid::Uuid::new_v4().simple()
            ));
            std::fs::create_dir_all(&tmp).expect("create temp dir");

            let mut child = spawn_test_grandchild(&tmp)
                .await
                .expect("spawn grandchild tree");
            child.kill_tree().await;

            // Immediate deletion with zero retries and zero sleeps: fails with errno 32 on
            // Windows if any grandchild process still holds `tmp` as its CWD.
            std::fs::remove_dir_all(&tmp).unwrap_or_else(|err| {
                panic!(
                    "round {round}: immediate remove_dir_all failed after kill_tree: {err} (raw_os_error={:?})",
                    err.raw_os_error()
                )
            });
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn win32_terminate_and_wait_signals_all_member_process_handles() {
        use std::mem::{size_of, zeroed};
        use windows_sys::Win32::Foundation::{CloseHandle, HANDLE, WAIT_OBJECT_0};
        use windows_sys::Win32::System::JobObjects::{
            JobObjectBasicProcessIdList, QueryInformationJobObject, JOBOBJECT_BASIC_PROCESS_ID_LIST,
        };
        use windows_sys::Win32::System::Threading::{
            OpenProcess, WaitForSingleObject, PROCESS_SYNCHRONIZE,
        };

        #[repr(C)]
        struct JobProcessIdListBuf {
            header: JOBOBJECT_BASIC_PROCESS_ID_LIST,
            extra_pids: [usize; 63],
        }

        struct OwnedHandles(Vec<(u32, HANDLE)>);
        impl Drop for OwnedHandles {
            fn drop(&mut self) {
                for (_, handle) in self.0.drain(..) {
                    unsafe {
                        CloseHandle(handle);
                    }
                }
            }
        }

        assert_eq!(
            std::mem::offset_of!(JobProcessIdListBuf, extra_pids),
            size_of::<JOBOBJECT_BASIC_PROCESS_ID_LIST>(),
            "JobProcessIdListBuf must have contiguous ProcessIdList storage"
        );

        let tmp = std::env::temp_dir().join(format!(
            "acpd_win32_job_member_handles_{}",
            uuid::Uuid::new_v4().simple()
        ));
        std::fs::create_dir_all(&tmp).expect("create temp dir");

        let mut child = spawn_test_grandchild(&tmp)
            .await
            .expect("spawn grandchild tree");
        let job = child
            .job
            .take()
            .expect("Windows child must be assigned to a Job Object");

        // Snapshot live member PIDs and open SYNCHRONIZE handles in test code ONLY before
        // TerminateJobObject clears JobObjectBasicProcessIdList.
        let mut buf: JobProcessIdListBuf = unsafe { zeroed() };
        let ok = unsafe {
            QueryInformationJobObject(
                job.handle,
                JobObjectBasicProcessIdList,
                (&mut buf as *mut JobProcessIdListBuf).cast(),
                size_of::<JobProcessIdListBuf>() as u32,
                std::ptr::null_mut(),
            )
        };
        assert_ne!(
            ok, 0,
            "QueryInformationJobObject(JobObjectBasicProcessIdList) failed"
        );

        let count = buf.header.NumberOfProcessIdsInList as usize;
        assert!(
            count >= 2,
            "expected direct child plus at least one descendant in Job Object, got {count}"
        );
        let mut pids = Vec::with_capacity(count);
        pids.push(buf.header.ProcessIdList[0] as u32);
        for pid in &buf.extra_pids[..count - 1] {
            pids.push(*pid as u32);
        }

        let mut member_handles = OwnedHandles(Vec::with_capacity(pids.len()));
        for pid in pids {
            let handle = unsafe { OpenProcess(PROCESS_SYNCHRONIZE, 0, pid) };
            assert!(
                !handle.is_null(),
                "OpenProcess(PROCESS_SYNCHRONIZE) failed for live job member pid {pid}"
            );
            member_handles.0.push((pid, handle));
        }

        let outcome = tokio::task::spawn_blocking(move || {
            job.terminate_and_wait(WIN32_JOB_TERMINATE_WAIT_TIMEOUT)
        })
        .await
        .expect("terminate_and_wait task panicked");
        assert_eq!(
            outcome,
            JobDrainOutcome::Drained,
            "terminate_and_wait must observe JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO"
        );

        for &(pid, handle) in &member_handles.0 {
            let wait_rc = unsafe { WaitForSingleObject(handle, 0) };
            assert_eq!(
                wait_rc, WAIT_OBJECT_0,
                "job member pid {pid} was not signaled immediately upon terminate_and_wait return (wait_rc={wait_rc})"
            );
        }
        drop(member_handles);

        let _ = child.wait().await;
        std::fs::remove_dir_all(&tmp).expect("immediate remove_dir_all after terminate_and_wait");
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn win32_terminate_and_wait_drains_already_exited_child_deterministically() {
        // Block the child on stdin EOF so AssignProcessToJobObject is guaranteed to succeed
        // before the child exits naturally (no timing races or sleeps).
        let mut child = ManagedChild::spawn(&SpawnConfig {
            command: "cmd.exe".to_string(),
            args: vec!["/d".to_string(), "/c".to_string(), "set /p _=".to_string()],
            working_dir: None,
            env: BTreeMap::new(),
            fallback_search_paths: vec![],
        })
        .expect("spawn cmd.exe waiting on stdin EOF");

        let job = child
            .job
            .take()
            .expect("Windows child must be assigned to a Job Object while stdin is open");

        // Close stdin so the child exits naturally BEFORE terminate_and_wait is called.
        drop(child.take_stdin());
        let _ = child.wait().await;

        let outcome = tokio::task::spawn_blocking(move || {
            job.terminate_and_wait(WIN32_JOB_TERMINATE_WAIT_TIMEOUT)
        })
        .await
        .expect("terminate_and_wait task panicked");
        assert_eq!(
            outcome,
            JobDrainOutcome::Drained,
            "already-exited job must deterministically drain queued JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO"
        );
    }
}
