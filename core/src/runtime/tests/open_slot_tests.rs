use std::process::Stdio;

use loom::thread;
use tokio::process::Command;

use crate::runtime::sync::{Arc, AtomicUsize, Ordering};
use crate::runtime::{EpochGate, Occupied, OpenSlot};
use crate::test_wait::{join_in_bounded_child, within};

const LOOM_CHILD: &str = "DBLAYER_LOOM_CHILD";

/// Two closers of one database share its lease: once a release returns, the next open is admitted and the other release leaves it alone.
/// Loom has no timed join, so the model runs in a child process that the parent kills at its deadline.
#[test]
fn loom_a_returned_release_admits_the_next_open() {
    let (_, name) = concat!(module_path!(), "::loom_a_returned_release_admits_the_next_open").split_once("::").unwrap();
    let selector = [name, "--exact", "--nocapture"];
    // An inherited variable alone is not enough: the model needs a process whose only selector is this test.
    if std::env::var_os(LOOM_CHILD).is_some() && std::env::args().skip(1).eq(selector) {
        model_two_releases();
    } else {
        pass_in_bounded_child(selector);
    }
}

fn pass_in_bounded_child(selector: [&str; 3]) {
    let runtime = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
    let output = runtime.block_on(within(async {
        Command::new(std::env::current_exe().unwrap()).args(selector).env(LOOM_CHILD, "1").stdin(Stdio::null()).kill_on_drop(true).output().await.unwrap()
    }));
    let (stdout, stderr) = (String::from_utf8_lossy(&output.stdout), String::from_utf8_lossy(&output.stderr));
    // A child that selects no test also exits with success.
    let passed = stdout.contains("running 1 test\n") && stdout.contains("test result: ok. 1 passed;");
    assert!(output.status.success() && passed, "the loom model did not run and pass: {}\n{stderr}\n{stdout}", output.status);
}

fn model_two_releases() {
    loom::model(|| {
        let slot = OpenSlot::new();
        let lease = Arc::new(slot.acquire().expect("a vacant slot"));
        let gate = std::sync::Arc::new(EpochGate::default());
        lease.bind(&gate);
        gate.shutdown();
        assert!(matches!(slot.admit(), Err(Occupied::Closing)), "a shut gate must refuse an open as Closing before any release");
        let returned = Arc::new(AtomicUsize::new(0));
        let (other, other_returned) = (lease.clone(), returned.clone());
        let other = thread::spawn(move || {
            other.release();
            other_returned.store(1, Ordering::SeqCst);
        });

        lease.release();
        // Diagnostic only: `true` means this thread saw the other release return before the open. `false` proves nothing about its order.
        let seen_return = returned.load(Ordering::SeqCst) == 1;
        let next = slot.admit();
        // Every assertion follows the join: a panic never unwinds past a suspended release.
        join_in_bounded_child(other);

        let next = match next {
            Ok(next) => next,
            Err(Occupied::Closing) => panic!("release returned and the next open was refused as Closing, return of the other release seen before the open: {seen_return}"),
            Err(Occupied::Held) => panic!("release returned and the next open was refused as Held, return of the other release seen before the open: {seen_return}"),
        };
        assert!(matches!(slot.admit(), Err(Occupied::Held)), "the live successor must still hold the slot: a stale release freed the reservation");
        next.release();
    });
}
