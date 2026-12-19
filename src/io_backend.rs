use anyhow::{Result, bail};

/// Read backend for compressed groups on shard threads. WALs, table builds
/// and metadata operations use the portable Tokio file API in every mode.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum IoBackend {
    /// Use io_uring if compiled and permitted by this host.
    Auto,
    /// Dispatch positional reads to the worker's blocking pool.
    Positional,
    /// Run positional reads and decompression on the owning worker.
    /// Only for known resident workloads. A cold page stalls this worker.
    /// Auto never selects this mode.
    Inline,
    /// Fail startup if a worker cannot create its ring.
    IoUring,
}

thread_local! {
    // Each worker runs on a dedicated thread. Standalone DBs and the
    // blocking pool always use positional reads.
    static BACKEND: std::cell::Cell<IoBackend> = const {std::cell::Cell::new(IoBackend::Positional)};
}

impl IoBackend {
    pub(crate) fn run(self, work: impl Future<Output = Result<()>>) -> Result<()> {
        #[cfg(all(target_os = "linux", feature = "io-uring"))]
        if matches!(self, Self::Auto | Self::IoUring) {
            // Probe first. On restricted hosts avoid constructing Tokio
            // resources before learning that the kernel refuses ring setup.
            let ring = tokio_uring::uring_builder().build(8).and_then(|probe| {
                drop(probe);
                tokio_uring::Runtime::new(&tokio_uring::builder())
            });
            match ring {
                Ok(rt) => {
                    BACKEND.set(Self::IoUring);
                    return rt.block_on(work);
                }
                Err(err) if self == Self::IoUring => bail!("cannot initialize io_uring: {err}"),
                Err(_) => {}
            }
        }
        if self == Self::IoUring {
            bail!("io_uring requires Linux and the io-uring feature");
        }
        if self == Self::Inline {
            BACKEND.set(Self::Inline);
        }
        tokio::runtime::Builder::new_current_thread()
            // Bound helper threads independently of the number of clients.
            // A full queue must never create one OS thread per point read.
            .max_blocking_threads(4)
            .enable_all()
            .build()?
            .block_on(work)
    }

    pub(crate) fn current() -> Self {
        BACKEND.get()
    }
}

#[cfg(all(target_os = "linux", feature = "io-uring"))]
pub(crate) async fn ring_read(file: &std::fs::File, offset: u64, size: usize) -> Result<Vec<u8>> {
    // The ring owns the buffer and descriptor through completion, including
    // when a caller cancels its read. Keep the !Send file local to this worker.
    let fd = file.try_clone()?;
    tokio_uring::spawn(async move {
        let local = tokio_uring::fs::File::from_std(fd);
        let (result, bytes) = local.read_exact_at(vec![0; size], offset).await;
        result?;
        Ok(bytes)
    })
    .await?
}
