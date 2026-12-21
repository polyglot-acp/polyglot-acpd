//! Cross-platform OS subprocess management with deterministic process-tree cleanup.
//!
//! - **Windows:** Assigns each child process to an anonymous Win32 Job Object configured with
//!   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and spawns with `CREATE_NO_WINDOW`, guaranteeing zero
//!   orphan grandchildren (`npx` -> `node` -> agent CLI) on disconnect or host crash.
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

#[cfg(windows)]
struct JobObjectGuard {
    handle: windows_sys::Win32::Foundation::HANDLE,
}

#[cfg(windows)]
unsafe impl Send for JobObjectGuard {}

#[cfg(windows)]
unsafe impl Sync for JobObjectGuard {}

#[cfg(windows)]
impl JobObjectGuard {
    fn create_and_assign(child: &Child) -> Option<Self> {
        use std::mem::{size_of, zeroed};
        use windows_sys::Win32::Foundation::CloseHandle;
        use windows_sys::Win32::System::JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, JobObjectExtendedLimitInformation,
            SetInformationJobObject, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
        };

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
        // SAFETY: Valid job handle and live child process handle.
        let assign_ok = unsafe { AssignProcessToJobObject(job, raw_proc) };
        if assign_ok == 0 {
            // May fail if process already exited or is inside a nested non-breakaway job; drop handle cleanly.
            unsafe { CloseHandle(job) };
            return None;
        }
        Some(Self { handle: job })
    }
}

#[cfg(windows)]
impl Drop for JobObjectGuard {
    fn drop(&mut self) {
        if !self.handle.is_null() {
            // SAFETY: Closing the job object handle triggers KILL_ON_JOB_CLOSE for the child tree.
            unsafe {
                windows_sys::Win32::Foundation::CloseHandle(self.handle);
            }
            self.handle = std::ptr::null_mut();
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

    /// Terminates the child process and its entire descendant tree.
    pub async fn kill_tree(&mut self) {
        #[cfg(windows)]
        {
            // Dropping the JobObject guard invokes KILL_ON_JOB_CLOSE across the whole process tree.
            self.job.take();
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
        let _ = tokio::time::timeout(std::time::Duration::from_secs(2), self.child.wait()).await;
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
    let max_fd = if unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rl) } == 0
        && rl.rlim_cur > 3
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
