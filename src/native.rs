//! The Swift actor owns one cancellable task and serializes events into Rust.
use super::{error, CompletionError, NativeStatus, Value};
use tokio::sync::{mpsc, watch};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Availability {
    Available,
    Disabled,
    NotReady,
    Unsupported,
    Unavailable,
}

impl Availability {
    pub fn reason(self) -> Option<&'static str> {
        match self {
            Self::Available => None,
            Self::Disabled => Some("Turn on Apple Intelligence in System Settings."),
            Self::NotReady => Some("Apple Intelligence isn’t ready yet. Try again later."),
            Self::Unsupported => {
                Some("Apple Intelligence needs a supported Mac running macOS 26 or later.")
            }
            Self::Unavailable => Some("Apple Intelligence is unavailable. Try again later."),
        }
    }
}

/// Call off the UI thread. A probe neither starts a session nor changes model preferences.
pub fn availability() -> Availability {
    #[cfg(target_os = "macos")]
    // SAFETY: No arguments or retained memory. The result is the system status code.
    return match unsafe { rig_apple_availability() } {
        0 => Availability::Available,
        1 => Availability::Disabled,
        2 => Availability::NotReady,
        3 => Availability::Unsupported,
        _ => Availability::Unavailable,
    };
    #[cfg(not(target_os = "macos"))]
    Availability::Unsupported
}

#[cfg(target_os = "macos")]
extern "C" {
    fn rig_apple_availability() -> i32;
    fn rig_apple_create(
        context: usize,
        emit: extern "C" fn(usize, *const u8, usize),
        scripted: bool,
    ) -> usize;
    fn rig_apple_send(run: usize, bytes: *const u8, count: usize);
    fn rig_apple_cancel(run: usize);
    fn rig_apple_release(run: usize);
}

pub(super) struct Run(#[cfg(target_os = "macos")] usize);

impl Run {
    pub(super) fn new(
        events: mpsc::UnboundedSender<Value>,
        status: watch::Sender<NativeStatus>,
        scripted: bool,
    ) -> Result<Self, CompletionError> {
        #[cfg(target_os = "macos")]
        {
            if !scripted {
                if let Some(reason) = availability().reason() {
                    return Err(error(reason));
                }
            }
            let sender = Box::into_raw(Box::new(Sender { events, status })) as usize;
            // SAFETY: Swift owns the sender until the final null callback, including on failure.
            let run = unsafe { rig_apple_create(sender, emit, scripted) };
            if run != 0 {
                return Ok(Self(run));
            }
        }
        #[cfg(not(target_os = "macos"))]
        let _ = (events, status, scripted);
        Err(error("Apple Foundation Models requires macOS 26 or later"))
    }

    pub(super) fn send(&self, command: &Value) -> Result<(), CompletionError> {
        #[cfg(target_os = "macos")]
        {
            let bytes = serde_json::to_vec(command)?;
            // SAFETY: The retained actor lives through this call and copies bytes before returning.
            unsafe { rig_apple_send(self.0, bytes.as_ptr(), bytes.len()) }
            Ok(())
        }
        #[cfg(not(target_os = "macos"))]
        {
            let _ = command;
            Err(error("Apple Foundation Models requires macOS 26 or later"))
        }
    }

    pub(super) fn cancel(&self) {
        #[cfg(target_os = "macos")]
        // SAFETY: Swift retains the actor while its cancellation task is in flight.
        unsafe {
            rig_apple_cancel(self.0)
        }
    }
}

#[cfg(target_os = "macos")]
impl Drop for Run {
    fn drop(&mut self) {
        // SAFETY: Release exactly the reference returned by create, once the last owner drops.
        unsafe { rig_apple_release(self.0) }
    }
}

#[cfg(target_os = "macos")]
struct Sender {
    events: mpsc::UnboundedSender<Value>,
    status: watch::Sender<NativeStatus>,
}

#[cfg(target_os = "macos")]
extern "C" fn emit(context: usize, bytes: *const u8, len: usize) {
    let sender = context as *mut Sender;
    // SAFETY: The actor lends each buffer for this call. Its sink releases the box exactly once,
    // after the last callback, even when the Rust receiver has already gone away.
    if bytes.is_null() {
        unsafe {
            drop(Box::from_raw(sender));
        }
        return;
    }
    let (sender, data) = unsafe { (&*sender, std::slice::from_raw_parts(bytes, len)) };
    let event: Value = serde_json::from_slice(data)
        .unwrap_or_else(|_| serde_json::json!({"kind":"error","message":"Invalid native event"}));
    match event["kind"].as_str() {
        Some("delta") => {}
        kind => sender.status.send_modify(|status| {
            match kind {
                Some("generating") => status.generating = true,
                Some("tool") => {
                    status.tool_calls += 1;
                    status.pending += 1;
                }
                Some("cancelled") => {
                    status.cancelled = true;
                    status.settled = true;
                    status.generation_error = event["generation_error"].as_str().map(str::to_owned);
                }
                Some("done" | "error" | "refusal") => status.settled = true,
                _ => {}
            }
            if let Some(n) = event["pending"].as_u64() {
                status.pending = n as usize;
            }
            if let Some(n) = event["resumed"].as_u64() {
                status.resumed = n as usize;
            }
        }),
    }
    let _ = sender.events.send(event);
}
