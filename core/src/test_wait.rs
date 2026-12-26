use std::time::Duration;

const TEST_DEADLINE: u64 = 20;
#[used]
#[cfg_attr(target_os = "macos", link_section = "__DATA,__mod_init_func")]
#[cfg_attr(not(target_os = "macos"), link_section = ".init_array")]
static ARM_TEST_DEADLINE: extern "C" fn() = arm_test_deadline;

extern "C" fn arm_test_deadline() {
    let args: Vec<String> = std::env::args().collect();
    if !args.iter().any(|argument| argument == "--exact") { return; }
    let name = args.iter().find(|argument| argument.contains("::")).cloned().unwrap_or_default();
    std::thread::spawn(move || {
        let (_alive, never) = std::sync::mpsc::channel::<()>();
        let _ = never.recv_timeout(Duration::from_secs(TEST_DEADLINE));
        eprintln!("TIMEOUT {TEST_DEADLINE}s {name}: the test hangs, a blocked thread cannot be caught by a bounded wait");
        std::process::abort();
    });
}

/// Loom has no timed join. Only an `--exact` process has the deadline above armed, so a join anywhere else is refused.
#[cfg(dblayer_loom)]
#[track_caller]
pub(crate) fn join_in_bounded_child(thread: loom::thread::JoinHandle<()>) {
    assert!(std::env::args().any(|argument| argument == "--exact"), "a loom join runs only in a process with the test deadline armed");
    thread.join().expect("a loom thread panicked");
}

#[track_caller]
pub(crate) fn within<T>(work: impl std::future::Future<Output = T>) -> impl std::future::Future<Output = T> {
    let location = std::panic::Location::caller();
    static PROCESS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
    async move {
        let _slot = tokio::time::timeout(Duration::from_secs(8), PROCESS.lock()).await.expect("test process slot occupied");
        tokio::time::timeout(Duration::from_secs(8), work).await.unwrap_or_else(|_| panic!("deadline exceeded at {location}"))
    }
}
