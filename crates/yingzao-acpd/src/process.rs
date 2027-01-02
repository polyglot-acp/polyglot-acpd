//! Cross-platform OS subprocess supervision guaranteeing zero orphan CLI
//! processes on normal teardown, stdin EOF, or hard kill (`TerminateProcess` /
//! `SIGKILL`).

use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use tokio::process::{Child, ChildStdin, ChildStdout, Command};

/// Bounded wait for Win32 Job Object descendant rundown after `TerminateJobObject`.
#[cfg(windows)]
const JOB_DRAIN_TIMEOUT: Duration = Duration::from_secs(3);

/// Bounded wait for direct child exit after termination signal.
const CHILD_EXIT_TIMEOUT: Duration = Duration::from_secs(1);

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
        let job = unsafe { CreateJobObjectW(std::ptr::null(), std::ptr::null()) };
        if job.is_null() {
            return None;
        }

        let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { zeroed() };
        info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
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

        let mut iocp =
            unsafe { CreateIoCompletionPort(INVALID_HANDLE_VALUE, std::ptr::null_mut(), 0, 1) };
        if !iocp.is_null() {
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
                unsafe { CloseHandle(iocp) };
                iocp = std::ptr::null_mut();
            }
        }

        let assign_ok = unsafe { AssignProcessToJobObject(job, raw_proc) };
        if assign_ok == 0 {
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

    fn terminate_and_wait(self, timeout: Duration) {
        use std::time::Instant;
        use windows_sys::Win32::System::JobObjects::TerminateJobObject;
        use windows_sys::Win32::System::SystemServices::JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO;
        use windows_sys::Win32::System::IO::GetQueuedCompletionStatus;

        if self.handle.is_null() {
            return;
        }
        let _ = unsafe { TerminateJobObject(self.handle, 1) };
        if self.iocp.is_null() {
            return;
        }

        let deadline = Instant::now() + timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            let timeout_ms = remaining.as_millis().min(u32::MAX as u128).max(1) as u32;
            let mut msg_id: u32 = 0;
            let mut key: usize = 0;
            let mut overlapped: *mut windows_sys::Win32::System::IO::OVERLAPPED =
                std::ptr::null_mut();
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
                break;
            }
            if msg_id == JOB_OBJECT_MSG_ACTIVE_PROCESS_ZERO && key == self.handle as usize {
                break;
            }
        }
    }
}

#[cfg(windows)]
impl Drop for JobObjectGuard {
    fn drop(&mut self) {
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

pub struct SupervisedChild {
    child: Child,
    #[cfg(windows)]
    job: Option<JobObjectGuard>,
    #[cfg(unix)]
    pgid: Option<i32>,
}

impl SupervisedChild {
    pub fn spawn(
        command: &str,
        args: &[String],
        cwd: Option<&Path>,
    ) -> Result<(Self, ChildStdin, ChildStdout), String> {
        let mut cmd = build_command(command, args);
        cmd.stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true);

        if let Some(dir) = cwd {
            cmd.current_dir(dir);
        }

        #[cfg(windows)]
        {
            const CREATE_NO_WINDOW: u32 = 0x0800_0000;
            cmd.creation_flags(CREATE_NO_WINDOW);
        }

        #[cfg(unix)]
        {
            unsafe {
                cmd.pre_exec(|| {
                    libc::setpgid(0, 0);
                    Ok(())
                });
            }
        }

        let mut child = cmd
            .spawn()
            .map_err(|e| format!("failed to spawn \"{command}\": {e}"))?;

        #[cfg(windows)]
        let job = JobObjectGuard::create_and_assign(&child);

        #[cfg(unix)]
        let pgid = child.id().map(|pid| pid as i32);

        let stdin = child
            .stdin
            .take()
            .ok_or_else(|| "child stdin unavailable".to_string())?;
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| "child stdout unavailable".to_string())?;

        Ok((
            Self {
                child,
                #[cfg(windows)]
                job,
                #[cfg(unix)]
                pgid,
            },
            stdin,
            stdout,
        ))
    }

    pub fn pid(&self) -> Option<u32> {
        self.child.id()
    }

    pub async fn kill_tree(&mut self) {
        #[cfg(windows)]
        {
            if let Some(job) = self.job.take() {
                let _ = tokio::task::spawn_blocking(move || {
                    job.terminate_and_wait(JOB_DRAIN_TIMEOUT);
                })
                .await;
            }
        }
        #[cfg(unix)]
        {
            if let Some(pgid) = self.pgid.take() {
                unsafe {
                    libc::killpg(pgid, libc::SIGKILL);
                }
            }
        }
        let _ = self.child.start_kill();
        let _ = tokio::time::timeout(CHILD_EXIT_TIMEOUT, self.child.wait()).await;
    }
}

#[cfg(unix)]
impl Drop for SupervisedChild {
    fn drop(&mut self) {
        if let Some(pgid) = self.pgid.take() {
            unsafe {
                libc::killpg(pgid, libc::SIGKILL);
            }
        }
    }
}

fn build_command(program: &str, args: &[String]) -> Command {
    #[cfg(windows)]
    {
        let lower = program.to_ascii_lowercase();
        if lower.ends_with(".cmd") || lower.ends_with(".bat") {
            let mut cmd = Command::new("cmd.exe");
            cmd.arg("/C").arg(program).args(args);
            return cmd;
        }
    }
    let mut cmd = Command::new(program);
    cmd.args(args);
    cmd
}
