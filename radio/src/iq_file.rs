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

use super::dsp::IqFormat;
use super::pipeline::RxPipeline;
use super::rx::burst_captures;

/// How often a stalled live stream (a FIFO between writers, or an `--iq-cmd` reconnect) is
/// rechecked. Also the upper bound on how long `:iq stop` / exit takes to stop such a job, since
/// the reader only notices the cancel flag between polls.
const POLL_INTERVAL: Duration = Duration::from_millis(25);
/// How long to wait before re-running an `--iq-cmd` command whose child exited, so a source that
/// fails immediately (an unreachable host) is retried steadily rather than in a tight loop.
const RECONNECT_DELAY: Duration = Duration::from_secs(1);

/// Result of a finished file.
#[derive(Debug, Clone)]
pub struct IqFileSummary {
    pub bursts: u32,
    pub captures: u32,
    pub seconds: f64,
    pub elapsed: Duration,
    pub cancelled: bool,
}

/// The decoding parameters of a running IQ job, for the header: the header has no radio to read
/// them from, so a live stream would otherwise fall back to the offline HackRF defaults (wrong
/// frequency, and LNA/VGA/AMP gains that do not apply to recorded samples).
#[derive(Debug, Clone, Copy)]
pub struct IqStreamInfo {
    /// Channel being decoded (the frequency the header shows).
    pub target_hz: u32,
    pub sample_rate: u32,
    pub format: IqFormat,
}

/// A recording file or a live command stream being processed in the background.
pub struct IqFileJob {
    /// What is being decoded (format, frequency, rate); the path of an `--iq-cmd` stream is `-`.
    pub spec: IqFileSpec,
    /// What is being read, for the status line: a file name, or the `--iq-cmd` command string.
    pub label: String,
    /// The decoding parameters, for the header (see [`IqStreamInfo`]).
    pub info: IqStreamInfo,
    progress: Arc<AtomicU32>,
    bursts: Arc<AtomicU32>,
    cancel: Arc<AtomicBool>,
    /// The current child of an `--iq-cmd` job (`None` for a file, and between an exited child and
    /// its reconnect); killed on cancel/drop so a piped source such as `ssh` does not outlive KAT.
    /// Shared with the reader thread, which replaces it each time it re-runs the command.
    child: Arc<Mutex<Option<Child>>>,
    handle: Option<JoinHandle<Result<IqFileSummary, String>>>,
}

impl IqFileJob {
    /// Start processing a recording from its file; captures go to `events` as
    /// `RadioEvent::SignalCaptured`.
    pub fn spawn(spec: IqFileSpec, events: Sender<RadioEvent>) -> Result<Self, String> {
        let label = spec.path.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
        let (source, total) = open_file_source(&spec.path)?;
        Self::spawn_reader(spec, source, label, total, Arc::new(Mutex::new(None)), events)
    }

    /// Start processing the stdout of `command` (run through `sh -c`) as a raw IQ stream of
    /// `spec.format`. No file is opened; `spec` carries format, frequency and rate (build it with
    /// [`IqFileSpec::for_stream`]). The child is killed when the job is cancelled or dropped, and
    /// re-run if it exits on its own (a dropped remote source reconnects).
    pub fn spawn_command(spec: IqFileSpec, command: &str, events: Sender<RadioEvent>) -> Result<Self, String> {
        let (reader, child) = spawn_command_child(command)?;
        let child = Arc::new(Mutex::new(Some(child)));
        let source = IqSource::Command { command: command.to_string(), child: Arc::clone(&child), reader };
        Self::spawn_reader(spec, source, command.to_string(), 0, child, events)
    }

    /// Shared launcher: start the reader thread over `source` and build the job. `total` is the
    /// byte length for the progress bar, or 0 for a stream of unknown length (a FIFO or command).
    /// `child` is shared with the thread so cancel/drop can kill the current `--iq-cmd` child (and
    /// the thread can replace it on reconnect); it is empty for a file or FIFO.
    fn spawn_reader(
        spec: IqFileSpec,
        source: IqSource,
        label: String,
        total: u64,
        child: Arc<Mutex<Option<Child>>>,
        events: Sender<RadioEvent>,
    ) -> Result<Self, String> {
        let info = IqStreamInfo { target_hz: spec.target_hz, sample_rate: spec.sample_rate, format: spec.format };
        let progress = Arc::new(AtomicU32::new(0));
        let bursts = Arc::new(AtomicU32::new(0));
        let cancel = Arc::new(AtomicBool::new(false));
        let (p, b, c, s) = (progress.clone(), bursts.clone(), cancel.clone(), spec.clone());
        let handle = std::thread::Builder::new()
            .name("kat-iq-file".to_string())
            .spawn(move || run(source, total, &s, &p, &b, &c, &events))
            .map_err(|e| e.to_string())?;
        Ok(Self { spec, label, info, progress, bursts, cancel, child, handle: Some(handle) })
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

/// Spawn an `--iq-cmd` command through `sh -c` and return its stdout and child handle.
fn spawn_command_child(command: &str) -> Result<(std::process::ChildStdout, Child), String> {
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .spawn()
        .map_err(|e| format!("could not start `{command}`: {e}"))?;
    let stdout = child.stdout.take().ok_or_else(|| "the command produced no stdout".to_string())?;
    Ok((stdout, child))
}

/// Open an `--iq <path>` source for the reader. A named FIFO is opened non-blocking so the reader
/// keeps the descriptor open across a writer disconnecting and reconnecting (its length is unknown,
/// so no progress bar); a regular file is read to EOF, with its length driving the progress bar.
fn open_file_source(path: &Path) -> Result<(IqSource, u64), String> {
    let meta = std::fs::metadata(path).map_err(|e| format!("{}: {e}", path.display()))?;
    #[cfg(unix)]
    if std::os::unix::fs::FileTypeExt::is_fifo(&meta.file_type()) {
        use std::os::unix::fs::OpenOptionsExt;
        let file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NONBLOCK)
            .open(path)
            .map_err(|e| format!("{}: {e}", path.display()))?;
        return Ok((IqSource::Fifo(file), 0));
    }
    let file = std::fs::File::open(path).map_err(|e| format!("{}: {e}", path.display()))?;
    Ok((IqSource::File(file), meta.len()))
}

/// Sleep up to `total`, waking every [`POLL_INTERVAL`] to check `cancel`. Returns `false` as soon
/// as the job is cancelled (so the caller stops waiting), `true` if the whole delay elapsed.
fn interruptible_wait(total: Duration, cancel: &AtomicBool) -> bool {
    let mut left = total;
    while !left.is_zero() {
        if cancel.load(Ordering::Relaxed) {
            return false;
        }
        let step = left.min(POLL_INTERVAL);
        std::thread::sleep(step);
        left -= step;
    }
    !cancel.load(Ordering::Relaxed)
}

/// Re-run an `--iq-cmd` command after its previous child exited, after waiting [`RECONNECT_DELAY`]
/// (polling `cancel`). The new child is stored in `child` so cancel/drop can kill it. Returns the
/// new stdout, or `None` if the job was cancelled before the new child was ready.
fn respawn_command(
    command: &str,
    child: &Arc<Mutex<Option<Child>>>,
    cancel: &AtomicBool,
) -> Result<Option<std::process::ChildStdout>, String> {
    // Reap the exited child still recorded in the shared slot, if any.
    if let Ok(mut guard) = child.lock() {
        if let Some(mut old) = guard.take() {
            let _ = old.kill();
            let _ = old.wait();
        }
    }
    if !interruptible_wait(RECONNECT_DELAY, cancel) {
        return Ok(None);
    }
    let (stdout, new_child) = spawn_command_child(command)?;
    // Publish the new child, unless the job was cancelled while it was starting: then kill it here
    // so no process is left behind (the reader thread owns this between-children window).
    match child.lock() {
        Ok(mut guard) if !cancel.load(Ordering::Relaxed) => *guard = Some(new_child),
        _ => {
            let mut new_child = new_child;
            let _ = new_child.kill();
            let _ = new_child.wait();
            return Ok(None);
        }
    }
    Ok(Some(stdout))
}

/// Where an [`IqFileJob`] reads bytes, and what the end of the current source means.
enum IqSource {
    /// A recording file: end-of-file means the recording is fully processed.
    File(std::fs::File),
    /// A named FIFO opened non-blocking: a writer closing is not the end — the reader keeps the
    /// same descriptor and picks up whatever the next writer sends (`kat --iq <fifo>`).
    #[cfg(unix)]
    Fifo(std::fs::File),
    /// An `--iq-cmd` command: when the child exits the command is re-run through `sh -c`, so a
    /// dropped remote source (e.g. `ssh` losing its link) reconnects on its own.
    Command { command: String, child: Arc<Mutex<Option<Child>>>, reader: std::process::ChildStdout },
}

/// The result of one read from an [`IqSource`].
enum ReadOutcome {
    /// `n` bytes were read into the buffer.
    Data(usize),
    /// No bytes right now, but the same stream continues (keep any carried partial sample).
    Wait,
    /// The source ended and a new one began (a FIFO writer reconnected, or the command was
    /// re-run): the carried partial sample must be dropped so the new bytes stay I/Q-aligned.
    Boundary,
    /// The source is finished for good: a file reached EOF, or the job was cancelled.
    Done,
}

impl IqSource {
    /// Read the next chunk into `buf`. For a live source (FIFO or command) a temporary gap yields
    /// `Wait`/`Boundary` rather than `Done`, so the reader resumes when the source comes back.
    fn next(&mut self, buf: &mut [u8], cancel: &AtomicBool) -> Result<ReadOutcome, String> {
        match self {
            IqSource::File(f) => match f.read(buf).map_err(|e| e.to_string())? {
                0 => Ok(ReadOutcome::Done),
                n => Ok(ReadOutcome::Data(n)),
            },
            #[cfg(unix)]
            IqSource::Fifo(f) => match f.read(buf) {
                Ok(0) => Ok(ReadOutcome::Boundary), // no writer attached right now
                Ok(n) => Ok(ReadOutcome::Data(n)),
                Err(e) if matches!(e.kind(), std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted) => {
                    Ok(ReadOutcome::Wait)
                }
                Err(e) => Err(e.to_string()),
            },
            IqSource::Command { command, child, reader } => match reader.read(buf) {
                Ok(0) => {
                    // The child's stdout closed: it exited. Reconnect unless the job is stopping.
                    if cancel.load(Ordering::Relaxed) {
                        return Ok(ReadOutcome::Done);
                    }
                    match respawn_command(command, child, cancel)? {
                        Some(new_reader) => {
                            *reader = new_reader;
                            Ok(ReadOutcome::Boundary)
                        }
                        None => Ok(ReadOutcome::Done),
                    }
                }
                Ok(n) => Ok(ReadOutcome::Data(n)),
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => Ok(ReadOutcome::Wait),
                Err(e) => Err(e.to_string()),
            },
        }
    }
}

fn run(
    mut source: IqSource,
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
    // A FIFO or pipe (`kat --iq <fifo>`, `--iq-cmd`) returns arbitrary byte counts, so regroup the
    // stream into whole samples before the pipeline; a regular file reads on sample boundaries and
    // is a no-op.
    let mut aligner = IqAligner::new(spec.format.bytes_per_sample());
    // Set on every path that leaves the loop: true when the job was cancelled (then the pipeline is
    // not flushed), false only when a file reached its natural EOF.
    let cancelled;
    loop {
        if cancel.load(Ordering::Relaxed) {
            cancelled = true;
            break;
        }
        match source.next(&mut buf, cancel)? {
            // EOF of a file, or a cancelled live source: stop (cancel decides whether to flush).
            ReadOutcome::Done => {
                cancelled = cancel.load(Ordering::Relaxed);
                break;
            }
            // Live source idle but still connected: keep the carried partial sample and poll again.
            ReadOutcome::Wait => {
                std::thread::sleep(POLL_INTERVAL);
                continue;
            }
            // Live source restarted (new FIFO writer or re-run command): the carried bytes belong
            // to the old stream, so drop them before reading the new one.
            ReadOutcome::Boundary => {
                aligner.reset();
                std::thread::sleep(POLL_INTERVAL);
                continue;
            }
            ReadOutcome::Data(n) => {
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

#[cfg(test)]
mod tests {
    use super::*;

    /// The point of the FIFO source: when a writer disconnects and a later writer reconnects, the
    /// reader keeps the same descriptor and resumes, rather than ending as it would for a file.
    #[cfg(unix)]
    #[test]
    fn fifo_source_resumes_when_a_writer_reconnects() {
        use std::io::Write;
        use std::os::unix::ffi::OsStrExt;

        let path = std::env::temp_dir().join(format!(
            "kat-iq-fifo-{}-{}.cs8",
            std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos()
        ));
        let c_path = std::ffi::CString::new(path.as_os_str().as_bytes()).unwrap();
        // SAFETY: c_path is a valid NUL-terminated path; mkfifo only reads it and creates the FIFO.
        let rc = unsafe { libc::mkfifo(c_path.as_ptr(), 0o600) };
        assert_eq!(rc, 0, "mkfifo({}) failed", path.display());

        // Read next() until it yields Data (the FIFO is non-blocking, so the write may not be
        // visible on the very first poll), bounded so a bug cannot hang the test.
        fn read_data(source: &mut IqSource, buf: &mut [u8], cancel: &AtomicBool) -> usize {
            for _ in 0..200 {
                match source.next(buf, cancel).unwrap() {
                    ReadOutcome::Data(n) => return n,
                    _ => std::thread::sleep(Duration::from_millis(1)),
                }
            }
            panic!("no data from the FIFO");
        }

        let (mut source, total) = open_file_source(&path).expect("open fifo");
        assert_eq!(total, 0, "a FIFO has no length for the progress bar");
        assert!(matches!(source, IqSource::Fifo(_)));
        let cancel = AtomicBool::new(false);
        let mut buf = [0u8; 64];

        // No writer yet: a boundary (wait for one), never Done.
        assert!(matches!(source.next(&mut buf, &cancel).unwrap(), ReadOutcome::Boundary));

        {
            let mut w = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            w.write_all(&[1, 2, 3, 4]).unwrap();
            w.flush().unwrap();
            let n = read_data(&mut source, &mut buf, &cancel);
            assert_eq!(&buf[..n], &[1, 2, 3, 4]);
        } // first writer closes

        // Writer gone, but the stream is not over: a boundary again.
        assert!(matches!(source.next(&mut buf, &cancel).unwrap(), ReadOutcome::Boundary));

        {
            let mut w = std::fs::OpenOptions::new().write(true).open(&path).unwrap();
            w.write_all(&[5, 6, 7, 8]).unwrap();
            w.flush().unwrap();
            let n = read_data(&mut source, &mut buf, &cancel);
            assert_eq!(&buf[..n], &[5, 6, 7, 8], "reader resumed on the reconnected writer");
        }

        let _ = std::fs::remove_file(&path);
    }
}
