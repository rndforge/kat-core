//! IQ file input (`:iq`, `kat --iq`, `:load` on a `.cs8`/`.cu8`): run a recording through the same
//! [`RxPipeline`] as live RX on a background thread and emit its captures through the radio event
//! channel, so decoding, de-duplication and research mode behave exactly as for live signals. Works
//! without any radio attached. What such a file is (format, frequency, sample rate) is read by the core
//! (`kat_core::radio::iq_file`).

use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::mpsc::Sender;
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::RadioEvent;

pub use kat_core::radio::iq_file::*;

use super::pipeline::RxPipeline;
use super::rx::burst_captures;

/// Result of a finished file.
#[derive(Debug, Clone)]
pub struct IqFileSummary {
    pub bursts: u32,
    pub captures: u32,
    pub seconds: f64,
    pub elapsed: Duration,
    pub cancelled: bool,
}

/// A recording file or a live command stream being processed in the background.
pub struct IqFileJob {
    /// What is being decoded (format, frequency, rate); the path of an `--iq-cmd` stream is `-`.
    pub spec: IqFileSpec,
    /// What is being read, for the status line: a file name, or the `--iq-cmd` command string.
    pub label: String,
    progress: Arc<AtomicU32>,
    bursts: Arc<AtomicU32>,
    cancel: Arc<AtomicBool>,
    /// The child of an `--iq-cmd` job (`None` for a file); killed on cancel/drop so a piped source
    /// such as `ssh` does not outlive KAT.
    child: Mutex<Option<Child>>,
    handle: Option<JoinHandle<Result<IqFileSummary, String>>>,
}

impl IqFileJob {
    /// Start processing a recording from its file; captures go to `events` as
    /// `RadioEvent::SignalCaptured`.
    pub fn spawn(spec: IqFileSpec, events: Sender<RadioEvent>) -> Result<Self, String> {
        let file = std::fs::File::open(&spec.path).map_err(|e| format!("{}: {e}", spec.path.display()))?;
        let total = file.metadata().map(|m| m.len()).unwrap_or(0);
        let label = spec.path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        Self::spawn_reader(spec, label, total, file, None, events)
    }

    /// Start processing the stdout of `command` (run through `sh -c`) as a raw IQ stream of
    /// `spec.format`. No file is opened; `spec` carries format, frequency and rate (build it with
    /// [`IqFileSpec::for_stream`]). The child is killed when the job is cancelled or dropped.
    pub fn spawn_command(spec: IqFileSpec, command: &str, events: Sender<RadioEvent>) -> Result<Self, String> {
        let mut child = Command::new("sh")
            .arg("-c")
            .arg(command)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            .spawn()
            .map_err(|e| format!("could not start `{command}`: {e}"))?;
        let stdout = child.stdout.take().ok_or_else(|| "the command produced no stdout".to_string())?;
        Self::spawn_reader(spec, command.to_string(), 0, stdout, Some(child), events)
    }

    /// Shared launcher: start the reader thread over `reader` and build the job. `total` is the
    /// byte length for the progress bar, or 0 for a stream of unknown length (a FIFO or command).
    fn spawn_reader<R: Read + Send + 'static>(
        spec: IqFileSpec,
        label: String,
        total: u64,
        reader: R,
        child: Option<Child>,
        events: Sender<RadioEvent>,
    ) -> Result<Self, String> {
        let progress = Arc::new(AtomicU32::new(0));
        let bursts = Arc::new(AtomicU32::new(0));
        let cancel = Arc::new(AtomicBool::new(false));
        let (p, b, c, s) = (progress.clone(), bursts.clone(), cancel.clone(), spec.clone());
        let handle = std::thread::Builder::new()
            .name("kat-iq-file".to_string())
            .spawn(move || run(reader, total, &s, &p, &b, &c, &events))
            .map_err(|e| e.to_string())?;
        Ok(Self { spec, label, progress, bursts, cancel, child: Mutex::new(child), handle: Some(handle) })
    }

    /// Stop the child of an `--iq-cmd` job and reap it (no-op for a file or an already-exited
    /// child). Called from both `cancel` and `Drop`; taking the child makes it idempotent.
    fn kill_child(&self) {
        if let Ok(mut guard) = self.child.lock() {
            if let Some(mut c) = guard.take() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }

    /// Fraction done (0..=1).
    pub fn progress(&self) -> f32 {
        self.progress.load(Ordering::Relaxed) as f32 / 1000.0
    }

    /// Bursts found so far.
    pub fn bursts(&self) -> u32 {
        self.bursts.load(Ordering::Relaxed)
    }

    pub fn is_finished(&self) -> bool {
        match &self.handle {
            Some(h) => h.is_finished(),
            None => true,
        }
    }

    pub fn cancel(&self) {
        self.cancel.store(true, Ordering::Relaxed);
        self.kill_child();
    }

    /// Wait for the thread and return its result.
    pub fn join(mut self) -> Result<IqFileSummary, String> {
        match self.handle.take().map(|h| h.join()) {
            Some(Ok(r)) => r,
            Some(Err(_)) => Err("IQ file thread panicked".to_string()),
            None => Err("IQ file job already joined".to_string()),
        }
    }
}

impl Drop for IqFileJob {
    fn drop(&mut self) {
        self.cancel.store(true, Ordering::Relaxed);
        self.kill_child();
    }
}

fn run<R: Read>(
    mut reader: R,
    total: u64,
    spec: &IqFileSpec,
    progress: &AtomicU32,
    bursts_found: &AtomicU32,
    cancel: &AtomicBool,
    events: &Sender<RadioEvent>,
) -> Result<IqFileSummary, String> {
    let t0 = Instant::now();
    let offset = spec.target_hz as f64 - spec.centre_hz as f64;
    if offset.abs() > 0.45 * spec.sample_rate as f64 {
        return Err(format!(
            "target {} Hz is outside the recording ({} Hz ± {} S/s / 2)",
            spec.target_hz, spec.centre_hz, spec.sample_rate
        ));
    }
    let mut pipeline = RxPipeline::new(spec.sample_rate, offset, spec.target_hz);
    let mut buf = vec![0u8; 1 << 20];
    let mut done = 0u64;
    let (mut n_bursts, mut n_caps) = (0u32, 0u32);
    let fs = spec.sample_rate as f64;
    let session = super::rx::new_session();
    let mut emit = |bs: Vec<super::pipeline::Burst>| -> bool {
        for b in bs {
            n_bursts += 1;
            tracing::debug!(
                "IQ file burst at {:.3} s: {:.1} ms, SNR {:.1} dB, offset {:.1} kHz, dev {:?}",
                b.start_sample as f64 / fs,
                b.duration_us as f64 / 1e3,
                b.snr_db,
                b.offset_hz / 1e3,
                b.deviation_hz
            );
            for mut cap in burst_captures(&b, session, fs) {
                n_caps += 1;
                cap.location = spec.location.clone();
                if events.send(RadioEvent::SignalCaptured(cap)).is_err() {
                    return false;
                }
            }
        }
        bursts_found.store(n_bursts, Ordering::Relaxed);
        true
    };
    // A FIFO or pipe (`kat --iq <fifo>`) returns arbitrary byte counts, so regroup the stream into
    // whole samples before the pipeline; a regular file reads on sample boundaries and is a no-op.
    let mut aligner = IqAligner::new(spec.format.bytes_per_sample());
    let mut cancelled = false;
    loop {
        if cancel.load(Ordering::Relaxed) {
            cancelled = true;
            break;
        }
        let n = reader.read(&mut buf).map_err(|e| format!("{}: {e}", spec.path.display()))?;
        if n == 0 {
            break;
        }
        done += n as u64;
        let mut stopped = false;
        aligner.feed(&buf[..n], |samples| {
            if stopped {
                return;
            }
            let bs = pipeline.process(samples, spec.format);
            if !emit(bs) {
                stopped = true;
            }
        });
        if stopped {
            cancelled = true;
            break;
        }
        if total > 0 {
            progress.store(((done as f64 / total as f64) * 1000.0).min(1000.0) as u32, Ordering::Relaxed);
        }
    }
    if !cancelled {
        let bs = pipeline.flush();
        emit(bs);
        progress.store(1000, Ordering::Relaxed);
    }
    Ok(IqFileSummary {
        bursts: n_bursts,
        captures: n_caps,
        seconds: spec.seconds(done),
        elapsed: t0.elapsed(),
        cancelled,
    })
}

/// Resolve a user path: as given (with `~/`), else relative to each of `dirs` in turn.
pub fn find_file(user: &str, dirs: &[&Path]) -> Option<PathBuf> {
    let expanded = if let Some(rest) = user.strip_prefix("~/") {
        dirs::home_dir().map(|h| h.join(rest)).unwrap_or_else(|| PathBuf::from(user))
    } else {
        PathBuf::from(user)
    };
    if expanded.is_file() {
        return Some(expanded);
    }
    if expanded.is_relative() {
        for d in dirs {
            let p = d.join(&expanded);
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}
