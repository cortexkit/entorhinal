use std::{
    io,
    mem::size_of_val,
    os::windows::io::{AsRawHandle, BorrowedHandle, FromRawHandle, OwnedHandle},
    ptr::null,
    time::Duration,
};

use subc_os::windows_spawn::{self, Environment};
use tokio::{fs::File, process::Command};
use windows_sys::Win32::System::JobObjects::{
    AssignProcessToJobObject, CreateJobObjectW, JobObjectBasicAccountingInformation,
    JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
    TerminateJobObject, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
    JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE,
};

struct Job(OwnedHandle);

#[allow(unsafe_code)]
impl Job {
    fn new() -> io::Result<Self> {
        // SAFETY: Null attributes make this unnamed job handle non-inheritable.
        let handle = unsafe { CreateJobObjectW(null(), null()) };
        if handle.is_null() {
            return Err(io::Error::last_os_error());
        }
        // SAFETY: CreateJobObjectW returned a new, owned handle.
        let job = Self(unsafe { OwnedHandle::from_raw_handle(handle) });
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: The handle is live and limits matches the information class and size.
        os_result(unsafe {
            SetInformationJobObject(
                job.0.as_raw_handle(),
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            )
        })?;
        Ok(job)
    }

    fn assign(&self, process: BorrowedHandle<'_>) -> io::Result<()> {
        // SAFETY: Both handles are live; process is the suspended child's creation handle.
        os_result(unsafe {
            AssignProcessToJobObject(self.0.as_raw_handle(), process.as_raw_handle())
        })
    }

    fn active(&self) -> io::Result<bool> {
        let mut accounting = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: The handle is live and accounting is writable with the requested layout.
        os_result(unsafe {
            QueryInformationJobObject(
                self.0.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&raw mut accounting).cast(),
                size_of_val(&accounting) as u32,
                std::ptr::null_mut(),
            )
        })?;
        Ok(accounting.ActiveProcesses != 0)
    }

    fn terminate(&self) -> io::Result<()> {
        // SAFETY: The job is live and contains only Git and its descendants.
        os_result(unsafe { TerminateJobObject(self.0.as_raw_handle(), 1) })
    }
}

fn os_result(result: i32) -> io::Result<()> {
    if result == 0 {
        Err(io::Error::last_os_error())
    } else {
        Ok(())
    }
}

pub(super) struct Child {
    job: Job,
    process: windows_spawn::Child,
}

pub(super) async fn spawn(command: Command) -> io::Result<Child> {
    let job = Job::new()?;
    let mut process = {
        // Git commands clear the inherited environment before adding their allowlist.
        let command = command.as_std();
        let env = Environment::from_entries(std::iter::empty(), command.get_envs())?;
        windows_spawn::spawn(
            command.get_program().as_ref(),
            command.get_args(),
            &env,
            command.get_current_dir().expect("Git checkout directory"),
        )?
    };
    drop(command);

    // Attach before execution so even the first helper inherits the private job.
    if let Err(error) = job
        .assign(process.process_handle().expect("Git is suspended"))
        .and_then(|()| process.resume())
    {
        // Even a suspended process may hold its working directory open.
        process.start_kill()?;
        process.wait().await?;
        return Err(error);
    }
    Ok(Child { job, process })
}

impl Child {
    pub(super) fn take_output(&mut self) -> (File, File) {
        // The launcher supplies synchronous pipe handles. Tokio File reads them
        // on its blocking pool, so a quiet Git cannot block a runtime worker.
        let pipe = |handle: OwnedHandle| File::from_std(handle.into());
        (
            pipe(self.process.take_stdout().expect("Git stdout is piped")),
            pipe(self.process.take_stderr().expect("Git stderr is piped")),
        )
    }

    pub(super) async fn wait(&mut self) -> io::Result<std::process::ExitStatus> {
        self.process.wait().await
    }

    pub(super) async fn stop(self) -> io::Result<()> {
        let Self { job, mut process } = self;
        // Even if Git has exited, helpers can still have staging files open.
        if job.active()? {
            job.terminate()?;
        }
        process.wait().await?;
        drop(process);
        while job.active()? {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        Ok(())
    }
}
