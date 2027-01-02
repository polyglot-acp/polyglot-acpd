//! Cross-platform OS subprocess supervision.
//!
//! - **Windows**: Uses `CreateProcessW` with `CREATE_SUSPENDED | CREATE_NO_WINDOW`,
//!   assigns the suspended process to a Win32 Job Object configured with
//!   `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE` and an IOCP before calling
//!   `ResumeThread`. Refuses to launch if Job Object supervision fails, closing
//!   the pre-assignment grandchild escape window completely.
//! - **Linux**: Checks `setpgid(0, 0)` and sets `PR_SET_PDEATHSIG(SIGKILL)`.
//! - **Other Unix**: Checks `setpgid(0, 0)` and terminates the process group on
//!   graceful shutdown / stdin EOF (hard-kill parent-death watchdog is not yet
//!   implemented on macOS).

use std::fs::File;
use std::path::Path;
use std::time::Duration;

/// Bounded wait for Win32 Job Object descendant rundown after `TerminateJobObject`.
#[cfg(windows)]
const JOB_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

#[cfg(windows)]
mod platform {
    use super::*;
    use std::ffi::OsStr;
    use std::mem::{size_of, zeroed};
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::io::FromRawHandle;
    use std::ptr;

    use windows_sys::Win32::Foundation::{
        CloseHandle, SetHandleInformation, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE,
    };
    use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
    use windows_sys::Win32::System::Console::{GetStdHandle, STD_ERROR_HANDLE};
    use windows_sys::Win32::System::JobObjects::{
        AssignProcessToJobObject, CreateJobObjectW, JobObjectAssociateCompletionPortInformation,
        JobObjectExtendedLimitInformation, SetInformationJobObject, TerminateJobObject,
        JOBOBJECT_ASSOCIATE_COMPLETION_PORT, JOBOBJECT_EXTENDED_LIMIT_INFORMATION,
        JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    };
    use windows_sys::Win32::System::Pipes::CreatePipe;
    use windows_sys::Win32::System::SystemServices::JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO;
    use windows_sys::Win32::System::Threading::{
        CreateProcessW, ResumeThread, TerminateProcess, WaitForSingleObject, CREATE_NO_WINDOW,
        CREATE_SUSPENDED, PROCESS_INFORMATION, STARTF_USESTDHANDLES, STARTUPINFOW,
    };
    use windows_sys::Win32::System::IO::{CreateIoCompletionPort, GetQueuedCompletionStatus};

    pub struct JobGuard {
        job: HANDLE,
        iocp: HANDLE,
        process: HANDLE,
        pid: u32,
    }

    unsafe impl Send for JobGuard {}
    unsafe impl Sync for JobGuard {}

    impl JobGuard {
        pub fn pid(&self) -> u32 {
            self.pid
        }

        pub fn terminate_and_wait(&mut self, timeout: Duration) {
            if !self.job.is_null() {
                unsafe {
                    TerminateJobObject(self.job, 1);
                }
                if !self.iocp.is_null() {
                    let deadline = std::time::Instant::now() + timeout;
                    loop {
                        let remaining =
                            deadline.saturating_duration_since(std::time::Instant::now());
                        if remaining.is_zero() {
                            break;
                        }
                        let ms = remaining.as_millis().min(u32::MAX as u128).max(1) as u32;
                        let mut msg_id: u32 = 0;
                        let mut key: usize = 0;
                        let mut overlapped = ptr::null_mut();
                        let ok = unsafe {
                            GetQueuedCompletionStatus(
                                self.iocp,
                                &mut msg_id,
                                &mut key,
                                &mut overlapped,
                                ms,
                            )
                        };
                        if ok == 0 {
                            break;
                        }
                        if msg_id == JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO && key == self.job as usize
                        {
                            break;
                        }
                    }
                }
            }
            if !self.process.is_null() {
                unsafe {
                    WaitForSingleObject(self.process, 1000);
                }
            }
            self.close_handles();
        }

        fn close_handles(&mut self) {
            unsafe {
                if !self.job.is_null() {
                    CloseHandle(self.job);
                    self.job = ptr::null_mut();
                }
                if !self.iocp.is_null() {
                    CloseHandle(self.iocp);
                    self.iocp = ptr::null_mut();
                }
                if !self.process.is_null() {
                    CloseHandle(self.process);
                    self.process = ptr::null_mut();
                }
            }
        }
    }

    impl Drop for JobGuard {
        fn drop(&mut self) {
            self.close_handles();
        }
    }

    pub fn spawn(
        command: &str,
        args: &[String],
        cwd: Option<&Path>,
    ) -> Result<(JobGuard, File, File), String> {
        let resolved = resolve_windows_program(command)?;
        let cmdline_str = build_windows_cmdline(&resolved, args)?;
        let mut cmdline_w = to_wide_null(&cmdline_str);
        let cwd_w = cwd.map(|p| to_wide_null(p.as_os_str()));

        // Create anonymous stdin & stdout pipes; inherit child ends only.
        let mut sa: SECURITY_ATTRIBUTES = unsafe { zeroed() };
        sa.nLength = size_of::<SECURITY_ATTRIBUTES>() as u32;
        sa.bInheritHandle = 1;

        let mut child_stdin_r: HANDLE = ptr::null_mut();
        let mut parent_stdin_w: HANDLE = ptr::null_mut();
        let mut parent_stdout_r: HANDLE = ptr::null_mut();
        let mut child_stdout_w: HANDLE = ptr::null_mut();

        unsafe {
            if CreatePipe(&mut child_stdin_r, &mut parent_stdin_w, &sa, 0) == 0 {
                return Err(format!(
                    "CreatePipe(stdin) failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
            if CreatePipe(&mut parent_stdout_r, &mut child_stdout_w, &sa, 0) == 0 {
                CloseHandle(child_stdin_r);
                CloseHandle(parent_stdin_w);
                return Err(format!(
                    "CreatePipe(stdout) failed: {}",
                    std::io::Error::last_os_error()
                ));
            }
            SetHandleInformation(parent_stdin_w, HANDLE_FLAG_INHERIT, 0);
            SetHandleInformation(parent_stdout_r, HANDLE_FLAG_INHERIT, 0);
        }

        // Create Job Object + IOCP BEFORE spawning so failure aborts early.
        let (job, iocp) = match create_job_with_iocp() {
            Ok(v) => v,
            Err(e) => {
                unsafe {
                    CloseHandle(child_stdin_r);
                    CloseHandle(parent_stdin_w);
                    CloseHandle(parent_stdout_r);
                    CloseHandle(child_stdout_w);
                }
                return Err(e);
            }
        };

        let mut si: STARTUPINFOW = unsafe { zeroed() };
        si.cb = size_of::<STARTUPINFOW>() as u32;
        si.dwFlags = STARTF_USESTDHANDLES;
        si.hStdInput = child_stdin_r;
        si.hStdOutput = child_stdout_w;
        si.hStdError = unsafe { GetStdHandle(STD_ERROR_HANDLE) };

        let mut pi: PROCESS_INFORMATION = unsafe { zeroed() };
        let cwd_ptr = cwd_w.as_ref().map_or(ptr::null(), |v| v.as_ptr());

        let created = unsafe {
            CreateProcessW(
                ptr::null(),
                cmdline_w.as_mut_ptr(),
                ptr::null(),
                ptr::null(),
                1, // bInheritHandles = TRUE (only child pipe ends + stderr are inheritable)
                CREATE_SUSPENDED | CREATE_NO_WINDOW,
                ptr::null(),
                cwd_ptr,
                &si,
                &mut pi,
            )
        };

        // Parent closes child ends immediately regardless of CreateProcessW outcome.
        unsafe {
            CloseHandle(child_stdin_r);
            CloseHandle(child_stdout_w);
        }

        if created == 0 {
            let err = std::io::Error::last_os_error();
            unsafe {
                CloseHandle(parent_stdin_w);
                CloseHandle(parent_stdout_r);
                CloseHandle(job);
                CloseHandle(iocp);
            }
            return Err(format!("CreateProcessW(\"{command}\") failed: {err}"));
        }

        // Assign SUSPENDED child to Job Object BEFORE a single instruction executes.
        let assigned = unsafe { AssignProcessToJobObject(job, pi.hProcess) };
        if assigned == 0 {
            let err = std::io::Error::last_os_error();
            unsafe {
                TerminateProcess(pi.hProcess, 1);
                CloseHandle(pi.hThread);
                CloseHandle(pi.hProcess);
                CloseHandle(parent_stdin_w);
                CloseHandle(parent_stdout_r);
                CloseHandle(job);
                CloseHandle(iocp);
            }
            return Err(format!(
                "AssignProcessToJobObject failed (refusing unsupervised child): {err}"
            ));
        }

        // Resume child only AFTER Job Object supervision is guaranteed.
        let resume_res = unsafe { ResumeThread(pi.hThread) };
        unsafe {
            CloseHandle(pi.hThread);
        }
        if resume_res == u32::MAX {
            let err = std::io::Error::last_os_error();
            unsafe {
                TerminateJobObject(job, 1);
                CloseHandle(pi.hProcess);
                CloseHandle(parent_stdin_w);
                CloseHandle(parent_stdout_r);
                CloseHandle(job);
                CloseHandle(iocp);
            }
            return Err(format!("ResumeThread failed: {err}"));
        }

        let stdin_file = unsafe { File::from_raw_handle(parent_stdin_w) };
        let stdout_file = unsafe { File::from_raw_handle(parent_stdout_r) };

        Ok((
            JobGuard {
                job,
                iocp,
                process: pi.hProcess,
                pid: pi.dwProcessId,
            },
            stdin_file,
            stdout_file,
        ))
    }

    fn create_job_with_iocp() -> Result<(HANDLE, HANDLE), String> {
        let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
        if job.is_null() {
            return Err(format!(
                "CreateJobObjectW failed: {}",
                std::io::Error::last_os_error()
            ));
        }
        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        let ok = unsafe {
            SetInformationJobObject(
                job,
                JobObjectExtendedLimitInformation,
                (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
                size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
            )
        };
        if ok == 0 {
            let err = std::io::Error::last_os_error();
            unsafe { CloseHandle(job) };
            return Err(format!("SetInformationJobObject(limits) failed: {err}"));
        }

        let iocp = unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, ptr::null_mut(), 0, 1) };
        if iocp.is_null() {
            let err = std::io::Error::last_os_error();
            unsafe { CloseHandle(job) };
            return Err(format!("CreateIoCompletionPort failed: {err}"));
        }

        let assoc = JOBOBJECT_ASSOCIATE_COMPLETION_PORT {
            CompletionKey: job,
            CompletionPort: iocp,
        };
        let assoc_ok = unsafe {
            SetInformationJobObject(
                job,
                JobObjectAssociateCompletionPortInformation,
                (&assoc as *const JOBOBJECT_ASSOCIATE_COMPLETION_PORT).cast(),
                size_of::<JOBOBJECT_ASSOCIATE_COMPLETION_PORT>() as u32,
            )
        };
        if assoc_ok == 0 {
            let err = std::io::Error::last_os_error();
            unsafe {
                CloseHandle(iocp);
                CloseHandle(job);
            }
            return Err(format!("SetInformationJobObject(iocp) failed: {err}"));
        }

        Ok((job, iocp))
    }

    fn resolve_windows_program(command: &str) -> Result<String, String> {
        let trimmed = command.trim();
        if trimmed.is_empty() {
            return Err("empty command".to_string());
        }
        let path = Path::new(trimmed);
        if let Some(hit) = check_win_candidate(path) {
            return Ok(hit);
        }
        if !trimmed.contains('\\') && !trimmed.contains('/') {
            if let Ok(path_var) = std::env::var("PATH").or_else(|_| std::env::var("Path")) {
                for dir in std::env::split_paths(&path_var) {
                    if let Some(hit) = check_win_candidate(&dir.join(trimmed)) {
                        return Ok(hit);
                    }
                }
            }
        }
        Err(format!("executable \"{command}\" not found on PATH"))
    }

    fn check_win_candidate(candidate: &Path) -> Option<String> {
        if candidate.extension().is_none() {
            let base = candidate.as_os_str().to_string_lossy();
            for ext in [".exe", ".cmd", ".bat", ".com"] {
                let p = std::path::PathBuf::from(format!("{base}{ext}"));
                if p.is_file() {
                    return Some(p.to_string_lossy().into_owned());
                }
            }
            return None;
        }
        if candidate.is_file() {
            return Some(candidate.to_string_lossy().into_owned());
        }
        None
    }

    fn build_windows_cmdline(program: &str, args: &[String]) -> Result<String, String> {
        let lower = program.to_ascii_lowercase();
        if lower.ends_with(".cmd") || lower.ends_with(".bat") {
            let mut inner = Vec::with_capacity(args.len() + 1);
            inner.push(quote_cmd_arg(program)?);
            for a in args {
                inner.push(quote_cmd_arg(a)?);
            }
            // `/d` disables AutoRun scripts that could pollute ACP stdout;
            // `/s` strips ONLY the single pair of outer quotes around the inner
            // command line so multiple quoted paths (e.g. `npx.cmd` + `--prefix`)
            // are never truncated by cmd.exe's legacy quote-stripping rules.
            return Ok(format!("cmd.exe /d /s /c \"{}\"", inner.join(" ")));
        }
        let mut parts = Vec::with_capacity(args.len() + 1);
        parts.push(quote_win_arg(program));
        for a in args {
            parts.push(quote_win_arg(a));
        }
        Ok(parts.join(" "))
    }

    fn quote_cmd_arg(arg: &str) -> Result<String, String> {
        // `cmd.exe /c` expands `%VAR%` even inside double quotes, breaks quote
        // state on embedded `"`, and splits commands on `\r`/`\n`/`\0`. Reject
        // these explicitly for `.cmd`/`.bat` launches instead of silently
        // misinterpreting them.
        if arg
            .chars()
            .any(|c| matches!(c, '\r' | '\n' | '\0' | '"' | '%'))
        {
            return Err(
                "unsupported cmd.exe shell character (`\"`, `%`, or control) in batch argument"
                    .to_string(),
            );
        }
        if !arg.is_empty()
            && !arg.chars().any(|c| {
                matches!(
                    c,
                    ' ' | '\t' | '&' | '|' | '<' | '>' | '^' | '(' | ')' | '!' | ';' | ',' | '='
                )
            })
        {
            return Ok(arg.to_string());
        }
        Ok(quote_win_arg_forced(arg))
    }

    fn quote_win_arg(arg: &str) -> String {
        if !arg.is_empty() && !arg.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
            return arg.to_string();
        }
        quote_win_arg_forced(arg)
    }

    fn quote_win_arg_forced(arg: &str) -> String {
        let mut out = String::from("\"");
        let mut backslashes = 0usize;
        for ch in arg.chars() {
            match ch {
                '\\' => backslashes += 1,
                '"' => {
                    for _ in 0..(backslashes * 2 + 1) {
                        out.push('\\');
                    }
                    out.push('"');
                    backslashes = 0;
                }
                _ => {
                    for _ in 0..backslashes {
                        out.push('\\');
                    }
                    backslashes = 0;
                    out.push(ch);
                }
            }
        }
        for _ in 0..(backslashes * 2) {
            out.push('\\');
        }
        out.push('"');
        out
    }

    fn to_wide_null<S: AsRef<OsStr>>(s: S) -> Vec<u16> {
        s.as_ref().encode_wide().chain(std::iter::once(0)).collect()
    }
}

#[cfg(unix)]
mod platform {
    use super::*;
    use std::os::unix::io::{FromRawFd, IntoRawFd};
    use std::os::unix::process::CommandExt;
    use std::process::{Child, Command, Stdio};

    pub struct UnixGuard {
        child: Child,
        pgid: i32,
    }

    impl UnixGuard {
        pub fn pid(&self) -> u32 {
            self.child.id()
        }

        pub fn terminate_and_wait(&mut self, _timeout: Duration) {
            unsafe {
                libc::killpg(self.pgid, libc::SIGKILL);
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    impl Drop for UnixGuard {
        fn drop(&mut self) {
            unsafe {
                libc::killpg(self.pgid, libc::SIGKILL);
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }

    pub fn spawn(
        command: &str,
        args: &[String],
        cwd: Option<&Path>,
    ) -> Result<(UnixGuard, File, File), String> {
        let mut cmd = Command::new(command);
        cmd.args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }
        unsafe {
            cmd.pre_exec(|| {
                if libc::setpgid(0, 0) != 0 {
                    return Err(std::io::Error::last_os_error());
                }
                #[cfg(target_os = "linux")]
                {
                    if libc::prctl(libc::PR_SET_PDEATHSIG, libc::SIGKILL) != 0 {
                        return Err(std::io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn \"{command}\": {e}"))?;
        let pgid = child.id() as i32;
        let stdin_raw = child
            .stdin
            .take()
            .ok_or_else(|| "child stdin unavailable".to_string())?
            .into_raw_fd();
        let stdout_raw = child
            .stdout
            .take()
            .ok_or_else(|| "child stdout unavailable".to_string())?
            .into_raw_fd();
        let stdin_file = unsafe { File::from_raw_fd(stdin_raw) };
        let stdout_file = unsafe { File::from_raw_fd(stdout_raw) };
        Ok((UnixGuard { child, pgid }, stdin_file, stdout_file))
    }
}

pub struct SupervisedChild {
    #[cfg(windows)]
    guard: Option<platform::JobGuard>,
    #[cfg(unix)]
    guard: Option<platform::UnixGuard>,
}

impl SupervisedChild {
    pub fn spawn(
        command: &str,
        args: &[String],
        cwd: Option<&Path>,
    ) -> Result<(Self, File, File), String> {
        let (guard, stdin_file, stdout_file) = platform::spawn(command, args, cwd)?;
        Ok((Self { guard: Some(guard) }, stdin_file, stdout_file))
    }

    pub fn pid(&self) -> Option<u32> {
        self.guard.as_ref().map(|g| g.pid())
    }

    pub async fn kill_tree(&mut self) {
        if let Some(mut guard) = self.guard.take() {
            #[cfg(windows)]
            let timeout = JOB_DRAIN_TIMEOUT;
            #[cfg(unix)]
            let timeout = Duration::from_secs(1);
            let _ = tokio::task::spawn_blocking(move || {
                guard.terminate_and_wait(timeout);
            })
            .await;
        }
    }
}
