//! Stopping when the gateway stops the app.
//!
//! An app is usually its container's first process, and the kernel
//! delivers a signal to that process only if it has asked for it, so a
//! stop is otherwise ignored and the app is killed when the stop times
//! out. Runtimes stop a container with different signals: SIGTERM from
//! crun, Dobby and Docker, SIGPWR from LXC (prplOS), SIGINT from a
//! terminal.

use std::sync::atomic::{AtomicBool, Ordering};

const SIGINT: i32 = 2;
const SIGTERM: i32 = 15;
#[cfg(any(target_arch = "mips", target_arch = "mips64"))]
const SIGPWR: i32 = 19;
#[cfg(not(any(target_arch = "mips", target_arch = "mips64")))]
const SIGPWR: i32 = 30;

extern "C" {
    fn signal(sig: i32, handler: usize) -> usize;
    fn _exit(status: i32) -> !;
}

static STOP: AtomicBool = AtomicBool::new(false);

extern "C" fn flag(_: i32) {
    STOP.store(true, Ordering::Relaxed);
}

extern "C" fn quit(_: i32) {
    // SAFETY: _exit is async-signal-safe.
    unsafe { _exit(0) }
}

fn install(handler: extern "C" fn(i32)) {
    for sig in [SIGTERM, SIGINT, SIGPWR] {
        // SAFETY: both handlers only store to an atomic or call _exit.
        unsafe {
            signal(sig, handler as usize);
        }
    }
}

/// Ends the process at once when it is asked to stop: for an app with
/// nothing to give back first.
pub fn exit_on_signal() {
    install(quit);
}

/// Notes a stop for [`requested`] to report, so the app can undo what it
/// set on the gateway before it exits.
pub fn watch() {
    install(flag);
}

/// Whether a stop has arrived since [`watch`].
pub fn requested() -> bool {
    STOP.load(Ordering::Relaxed)
}

#[cfg(test)]
mod tests {
    #[test]
    fn a_stop_signal_is_noted() {
        super::watch();
        assert!(!super::requested());
        // SAFETY: raise only sends this process a signal it now handles.
        extern "C" {
            fn raise(sig: i32) -> i32;
        }
        unsafe { raise(super::SIGPWR) };
        assert!(super::requested());
    }
}
