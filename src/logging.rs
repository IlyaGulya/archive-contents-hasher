use std::sync::atomic::{AtomicBool, Ordering};

static DEBUG_ENABLED: AtomicBool = AtomicBool::new(false);

pub fn set_debug(enabled: bool) {
    DEBUG_ENABLED.store(enabled, Ordering::Relaxed);
}

pub fn debug(msg: impl AsRef<str>) {
    if DEBUG_ENABLED.load(Ordering::Relaxed) {
        let tid = std::thread::current().id();
        eprintln!("[dbg {:?}] {}", tid, msg.as_ref());
    }
}

