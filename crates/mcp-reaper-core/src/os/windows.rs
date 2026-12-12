//! Windows process containment backend:
//! - Creates a Win32 Job Object configured with `JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`.
//! - Spawns the child with `CREATE_SUSPENDED | CREATE_NO_WINDOW` to eliminate the
//!   pre-assignment grandchild spawn race.
//! - Assigns the suspended process to the Job Object, then calls `ResumeThread`.
//! - When the host process crashes (`TerminateProcess`) or the Job handle closes,
//!   the Windows kernel atomically terminates the entire process tree.

use std::ffi::OsStr;
use std::future::Future;
use std::io;
use std::os::windows::ffi::OsStrExt;
use std::os::windows::io::{FromRawHandle, OwnedHandle};
use std::pin::Pin;
use std::ptr;
use std::sync::Mutex;

use windows_sys::Win32::Foundation::{
    CloseHandle, HANDLE, HANDLE_FLAG_INHERIT, INVALID_HANDLE_VALUE, STILL_ACTIVE,
    SetHandleInformation, WAIT_OBJECT_0,
};
use windows_sys::Win32::Security::SECURITY_ATTRIBUTES;
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectExtendedLimitInformation,
    SetInformationJobObject, TerminateJobObject,
};
use windows_sys::Win32::System::Pipes::CreatePipe;
use windows_sys::Win32::System::Threading::{
    CREATE_NO_WINDOW, CREATE_SUSPENDED, CREATE_UNICODE_ENVIRONMENT, CreateProcessW,
    DeleteProcThreadAttributeList, EXTENDED_STARTUPINFO_PRESENT, GetExitCodeProcess, INFINITE,
    InitializeProcThreadAttributeList, LPPROC_THREAD_ATTRIBUTE_LIST, PROCESS_INFORMATION,
    PROC_THREAD_ATTRIBUTE_HANDLE_LIST, ResumeThread, STARTF_USESTDHANDLES, STARTUPINFOEXW,
    TerminateProcess, UpdateProcThreadAttribute, WaitForSingleObject,
};

use crate::config::{ServerSpec, ShutdownPolicy};
use crate::error::{ReaperError, Result};
use crate::os::{ChildStdio, ExitStatusInfo, OsProcessBackend, OsProcessHandle, SpawnedProcess};

/// Windows implementation of `OsProcessBackend`.
#[derive(Debug, Default)]
pub struct WindowsBackend;

impl WindowsBackend {
    /// Creates a new `WindowsBackend`.
    #[must_use]
    pub const fn new() -> Self {
        Self
    }
}

impl OsProcessBackend for WindowsBackend {
    fn spawn_contained(
        &self,
        spec: &ServerSpec,
        _policy: ShutdownPolicy,
    ) -> Pin<Box<dyn Future<Output = Result<SpawnedProcess>> + Send + '_>> {
        let spec = spec.clone();
        Box::pin(async move {
            tokio::task::spawn_blocking(move || spawn_windows_contained(&spec))
                .await
                .map_err(|_| ReaperError::InternalChannelClosed("windows spawn_blocking"))?
        })
    }
}

struct WindowsHandles {
    process: Option<HANDLE>,
    job: Option<HANDLE>,
    reaped: Option<ExitStatusInfo>,
}

// SAFETY: Win32 `HANDLE` values for process and job objects are kernel handles valid across
// threads within the owning process, and all mutations are serialized by `Mutex`.
unsafe impl Send for WindowsHandles {}

/// Active Windows process handle backed by a Win32 Job Object.
pub struct WindowsProcessHandle {
    pid: u32,
    handles: Mutex<WindowsHandles>,
}

// SAFETY: `WindowsProcessHandle` serializes all access to its Win32 `HANDLE`s via `Mutex`.
unsafe impl Sync for WindowsProcessHandle {}

impl OsProcessHandle for WindowsProcessHandle {
    fn pid(&self) -> u32 {
        self.pid
    }

    fn try_wait(&self) -> Result<Option<ExitStatusInfo>> {
        let mut guard = self
            .handles
            .lock()
            .map_err(|_| ReaperError::InternalChannelClosed("windows handle mutex"))?;
        if let Some(status) = guard.reaped {
            return Ok(Some(status));
        }
        let Some(h_proc) = guard.process else {
            return Ok(Some(ExitStatusInfo {
                code: None,
                signal: None,
            }));
        };
        // SAFETY: `h_proc` is a valid owned process handle; timeout 0 performs a non-blocking poll.
        let wait_rc = unsafe { WaitForSingleObject(h_proc, 0) };
        if wait_rc == WAIT_OBJECT_0 {
            let mut exit_code: u32 = 0;
            // SAFETY: `h_proc` is valid and `exit_code` points to a stack `u32`.
            let ok = unsafe { GetExitCodeProcess(h_proc, &mut exit_code) };
            let info = ExitStatusInfo {
                code: if ok != 0 && exit_code != STILL_ACTIVE as u32 {
                    Some(exit_code as i32)
                } else {
                    None
                },
                signal: None,
            };
            guard.reaped = Some(info);
            return Ok(Some(info));
        }
        Ok(None)
    }

    fn signal_term_tree(&self) -> Result<()> {
        // Windows GUI/console-less processes escalate directly to Job Object termination.
        Ok(())
    }

    fn force_kill_and_reap(&self) -> ExitStatusInfo {
        let Ok(mut guard) = self.handles.lock() else {
            return ExitStatusInfo {
                code: Some(1),
                signal: None,
            };
        };

        if let Some(h_job) = guard.job.take() {
            // SAFETY: `h_job` is an owned Job Object handle; terminating it kills all processes in the tree.
            unsafe {
                TerminateJobObject(h_job, 1);
                CloseHandle(h_job);
            }
        }

        if let Some(existing) = guard.reaped {
            if let Some(h_proc) = guard.process.take() {
                // SAFETY: `h_proc` is owned and closed once.
                unsafe { CloseHandle(h_proc) };
            }
            existing
        } else if let Some(h_proc) = guard.process.take() {
            // SAFETY: `h_proc` is valid; wait for the terminated process to exit, then close handle.
            let mut exit_code: u32 = 1;
            unsafe {
                WaitForSingleObject(h_proc, INFINITE);
                let _ = GetExitCodeProcess(h_proc, &mut exit_code);
                CloseHandle(h_proc);
            }
            let info = ExitStatusInfo {
                code: Some(exit_code as i32),
                signal: None,
            };
            guard.reaped = Some(info);
            info
        } else {
            ExitStatusInfo {
                code: Some(1),
                signal: None,
            }
        }
    }
}

impl Drop for WindowsProcessHandle {
    fn drop(&mut self) {
        let _ = self.force_kill_and_reap();
    }
}

fn spawn_windows_contained(spec: &ServerSpec) -> Result<SpawnedProcess> {
    // 1. Create Job Object with KILL_ON_JOB_CLOSE.
    // SAFETY: Creating an unnamed Job Object with default security attributes is safe.
    let job = unsafe { CreateJobObjectW(ptr::null(), ptr::null()) };
    if job.is_null() {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }

    let mut info: JOBOBJECT_EXTENDED_LIMIT_INFORMATION = unsafe { std::mem::zeroed() };
    info.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;

    // SAFETY: `job` is a valid Job Object handle and `info` is a properly sized struct.
    let set_ok = unsafe {
        SetInformationJobObject(
            job,
            JobObjectExtendedLimitInformation,
            (&info as *const JOBOBJECT_EXTENDED_LIMIT_INFORMATION).cast(),
            std::mem::size_of::<JOBOBJECT_EXTENDED_LIMIT_INFORMATION>() as u32,
        )
    };
    if set_ok == 0 {
        let err = io::Error::last_os_error();
        // SAFETY: `job` was created above and is closed on error.
        unsafe { CloseHandle(job) };
        return Err(ReaperError::Io(err));
    }

    // 2. Create inheritable stdio pipes, then strip inherit flag on parent ends.
    let (stdin_r, stdin_w) = create_pipe_pair(true)?;
    let (stdout_r, stdout_w) = create_pipe_pair(false)?;
    let (stderr_r, stderr_w) = create_pipe_pair(false)?;

    let mut inherit_handles = [stdin_r, stdout_w, stderr_w];
    let attr_list = match ProcThreadAttributeList::with_handle_list(&mut inherit_handles) {
        Ok(list) => list,
        Err(err) => {
            // SAFETY: Close all pipe handles and the Job Object on attribute list failure.
            unsafe {
                CloseHandle(stdin_r);
                CloseHandle(stdin_w);
                CloseHandle(stdout_r);
                CloseHandle(stdout_w);
                CloseHandle(stderr_r);
                CloseHandle(stderr_w);
                CloseHandle(job);
            }
            return Err(err);
        }
    };

    let mut startup_ex: STARTUPINFOEXW = unsafe { std::mem::zeroed() };
    startup_ex.StartupInfo.cb = std::mem::size_of::<STARTUPINFOEXW>() as u32;
    startup_ex.StartupInfo.dwFlags = STARTF_USESTDHANDLES;
    startup_ex.StartupInfo.hStdInput = stdin_r;
    startup_ex.StartupInfo.hStdOutput = stdout_w;
    startup_ex.StartupInfo.hStdError = stderr_w;
    startup_ex.lpAttributeList = attr_list.as_ptr();

    let mut proc_info: PROCESS_INFORMATION = unsafe { std::mem::zeroed() };
    let mut cmdline = build_command_line(&spec.command, &spec.args);
    let env_block = build_environment_block(spec);
    let cwd_wide = spec.cwd.as_ref().map(|p| to_wide_null(p.as_os_str()));

    let creation_flags = CREATE_SUSPENDED
        | CREATE_NO_WINDOW
        | CREATE_UNICODE_ENVIRONMENT
        | EXTENDED_STARTUPINFO_PRESENT;

    // SAFETY: All pointers (`cmdline`, `env_block`, `cwd_wide`, `startup_ex`, `proc_info`)
    // remain valid and properly NUL-terminated for the duration of `CreateProcessW`.
    let created = unsafe {
        CreateProcessW(
            ptr::null(),
            cmdline.as_mut_ptr(),
            ptr::null(),
            ptr::null(),
            1, // bInheritHandles = TRUE (restricted to `PROC_THREAD_ATTRIBUTE_HANDLE_LIST`)
            creation_flags,
            env_block
                .as_ref()
                .map_or(ptr::null(), |b| b.as_ptr().cast()),
            cwd_wide.as_ref().map_or(ptr::null(), |c| c.as_ptr()),
            &startup_ex.StartupInfo,
            &mut proc_info,
        )
    };
    drop(attr_list);

    // Always close child ends of pipes in parent immediately after CreateProcessW.
    // SAFETY: `stdin_r`, `stdout_w`, `stderr_w` were created by `create_pipe_pair` and are closed once.
    unsafe {
        CloseHandle(stdin_r);
        CloseHandle(stdout_w);
        CloseHandle(stderr_w);
    }

    if created == 0 {
        let err = io::Error::last_os_error();
        // SAFETY: Clean up all remaining parent pipe handles and the Job Object on spawn failure.
        unsafe {
            CloseHandle(stdin_w);
            CloseHandle(stdout_r);
            CloseHandle(stderr_r);
            CloseHandle(job);
        }
        return Err(ReaperError::SpawnFailed {
            command: spec.command.clone(),
            source: err,
        });
    }

    // 3. Assign suspended process to Job Object BEFORE resuming thread.
    // SAFETY: Both `job` and `proc_info.hProcess` are valid handles.
    let assigned = unsafe { AssignProcessToJobObject(job, proc_info.hProcess) };
    if assigned == 0 {
        let err = io::Error::last_os_error();
        // SAFETY: Kill and close the suspended child, close job and parent pipe ends.
        unsafe {
            TerminateProcess(proc_info.hProcess, 1);
            CloseHandle(proc_info.hThread);
            CloseHandle(proc_info.hProcess);
            CloseHandle(job);
            CloseHandle(stdin_w);
            CloseHandle(stdout_r);
            CloseHandle(stderr_r);
        }
        return Err(ReaperError::ContainmentFailed {
            pid: proc_info.dwProcessId,
            reason: err.to_string(),
        });
    }

    // 4. Resume the child's primary thread now that it is inside the Job Object.
    // SAFETY: `proc_info.hThread` is a valid suspended thread handle.
    let resume_rc = unsafe { ResumeThread(proc_info.hThread) };
    if resume_rc == u32::MAX {
        let err = io::Error::last_os_error();
        // SAFETY: Terminate the suspended process and close all owned handles on resume failure.
        unsafe {
            TerminateProcess(proc_info.hProcess, 1);
            CloseHandle(proc_info.hThread);
            CloseHandle(proc_info.hProcess);
            CloseHandle(job);
            CloseHandle(stdin_w);
            CloseHandle(stdout_r);
            CloseHandle(stderr_r);
        }
        return Err(ReaperError::ContainmentFailed {
            pid: proc_info.dwProcessId,
            reason: format!("ResumeThread failed: {err}"),
        });
    }
    // SAFETY: `proc_info.hThread` is closed once after successful resume.
    unsafe {
        CloseHandle(proc_info.hThread);
    }

    // SAFETY: Parent pipe handles are uniquely owned and transferred into `OwnedHandle` -> `tokio::fs::File`.
    let stdin_file = tokio::fs::File::from_std(std::fs::File::from(unsafe {
        OwnedHandle::from_raw_handle(stdin_w as _)
    }));
    // SAFETY: Parent pipe handle uniquely owned.
    let stdout_file = tokio::fs::File::from_std(std::fs::File::from(unsafe {
        OwnedHandle::from_raw_handle(stdout_r as _)
    }));
    // SAFETY: Parent pipe handle uniquely owned.
    let stderr_file = tokio::fs::File::from_std(std::fs::File::from(unsafe {
        OwnedHandle::from_raw_handle(stderr_r as _)
    }));

    let handle = WindowsProcessHandle {
        pid: proc_info.dwProcessId,
        handles: Mutex::new(WindowsHandles {
            process: Some(proc_info.hProcess),
            job: Some(job),
            reaped: None,
        }),
    };

    Ok(SpawnedProcess {
        handle: Box::new(handle),
        stdio: ChildStdio {
            stdin: Box::new(stdin_file),
            stdout: Box::new(stdout_file),
            stderr: Box::new(stderr_file),
        },
    })
}

struct ProcThreadAttributeList {
    buffer: Vec<u8>,
}

impl ProcThreadAttributeList {
    fn with_handle_list(handles: &mut [HANDLE]) -> Result<Self> {
        let mut size: usize = 0;
        // SAFETY: First call with null attribute list queries the required byte size.
        unsafe {
            InitializeProcThreadAttributeList(ptr::null_mut(), 1, 0, &mut size);
        }
        if size == 0 {
            return Err(ReaperError::Io(io::Error::last_os_error()));
        }

        let mut buffer = vec![0u8; size];
        let attr_list = buffer.as_mut_ptr().cast::<std::ffi::c_void>() as LPPROC_THREAD_ATTRIBUTE_LIST;
        // SAFETY: `buffer` is `size` bytes long as returned by `InitializeProcThreadAttributeList`.
        let init_ok = unsafe { InitializeProcThreadAttributeList(attr_list, 1, 0, &mut size) };
        if init_ok == 0 {
            return Err(ReaperError::Io(io::Error::last_os_error()));
        }

        let list = Self { buffer };
        // SAFETY: `list.as_ptr()` is an initialized attribute list and `handles` outlives `CreateProcessW`
        // (stored in `STARTUPINFOEXW` while `handles` slice is alive).
        let update_ok = unsafe {
            UpdateProcThreadAttribute(
                list.as_ptr(),
                0,
                PROC_THREAD_ATTRIBUTE_HANDLE_LIST as usize,
                handles.as_mut_ptr().cast(),
                std::mem::size_of_val(handles),
                ptr::null_mut(),
                ptr::null_mut(),
            )
        };
        if update_ok == 0 {
            return Err(ReaperError::Io(io::Error::last_os_error()));
        }

        Ok(list)
    }

    fn as_ptr(&self) -> LPPROC_THREAD_ATTRIBUTE_LIST {
        self.buffer.as_ptr() as LPPROC_THREAD_ATTRIBUTE_LIST
    }
}

impl Drop for ProcThreadAttributeList {
    fn drop(&mut self) {
        // SAFETY: `self.buffer` holds an initialized `PROC_THREAD_ATTRIBUTE_LIST`.
        unsafe {
            DeleteProcThreadAttributeList(self.as_ptr());
        }
    }
}

fn create_pipe_pair(parent_is_write: bool) -> Result<(HANDLE, HANDLE)> {
    let sa = SECURITY_ATTRIBUTES {
        nLength: std::mem::size_of::<SECURITY_ATTRIBUTES>() as u32,
        lpSecurityDescriptor: ptr::null_mut(),
        bInheritHandle: 1,
    };
    let mut read_h: HANDLE = INVALID_HANDLE_VALUE;
    let mut write_h: HANDLE = INVALID_HANDLE_VALUE;

    // SAFETY: `read_h`, `write_h`, and `sa` are valid stack pointers for `CreatePipe`.
    let ok = unsafe { CreatePipe(&mut read_h, &mut write_h, &sa, 0) };
    if ok == 0 {
        return Err(ReaperError::Io(io::Error::last_os_error()));
    }

    let parent_end = if parent_is_write { write_h } else { read_h };
    // SAFETY: Clearing `HANDLE_FLAG_INHERIT` prevents child processes from inheriting parent pipe ends.
    let flag_ok = unsafe { SetHandleInformation(parent_end, HANDLE_FLAG_INHERIT, 0) };
    if flag_ok == 0 {
        let err = io::Error::last_os_error();
        // SAFETY: Close both ends on error.
        unsafe {
            CloseHandle(read_h);
            CloseHandle(write_h);
        }
        return Err(ReaperError::Io(err));
    }

    Ok((read_h, write_h))
}

fn to_wide_null(s: &OsStr) -> Vec<u16> {
    s.encode_wide().chain(std::iter::once(0)).collect()
}

fn quote_windows_arg(arg: &str) -> String {
    if !arg.is_empty() && !arg.chars().any(|c| c == ' ' || c == '\t' || c == '"') {
        return arg.to_string();
    }
    let mut out = String::from("\"");
    let mut backslashes = 0usize;
    for ch in arg.chars() {
        match ch {
            '\\' => backslashes += 1,
            '"' => {
                out.push_str(&"\\".repeat(backslashes * 2 + 1));
                out.push('"');
                backslashes = 0;
            }
            _ => {
                if backslashes > 0 {
                    out.push_str(&"\\".repeat(backslashes));
                    backslashes = 0;
                }
                out.push(ch);
            }
        }
    }
    if backslashes > 0 {
        out.push_str(&"\\".repeat(backslashes * 2));
    }
    out.push('"');
    out
}

fn build_command_line(command: &str, args: &[String]) -> Vec<u16> {
    let mut parts = Vec::with_capacity(args.len() + 1);
    parts.push(quote_windows_arg(command));
    for arg in args {
        parts.push(quote_windows_arg(arg));
    }
    let joined = parts.join(" ");
    to_wide_null(OsStr::new(&joined))
}

fn build_environment_block(spec: &ServerSpec) -> Option<Vec<u16>> {
    if spec.inherit_env && spec.env.is_empty() {
        return None;
    }
    let mut merged = std::collections::BTreeMap::<String, String>::new();
    if spec.inherit_env {
        for (k, v) in std::env::vars() {
            merged.insert(k, v);
        }
    }
    for (k, v) in &spec.env {
        merged.insert(k.clone(), v.clone());
    }
    let mut block = Vec::new();
    for (k, v) in merged {
        let entry = format!("{k}={v}");
        block.extend(OsStr::new(&entry).encode_wide());
        block.push(0);
    }
    block.push(0);
    Some(block)
}
