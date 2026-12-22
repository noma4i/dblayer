use std::future::Future;
use std::sync::{mpsc, Arc};
use std::task::{Context, Waker};

use super::close_tests::local_notes;
use crate::test_wait::join_within;

#[tokio::test]
async fn a_write_yields_while_sqlite_is_busy_and_finishes_after_release() {
    let database = local_notes().await;
    let writer = database.db.lock();
    let writing = Arc::clone(&database);
    let (sent, received) = mpsc::channel();
    let thread = std::thread::spawn(move || {
        let mut future = Box::pin(async { writing.create(writing.session_epoch(), "Note".into(), r#"{"text":"saved"}"#.into(), "{}".into()).await });
        let polled = future.as_mut().poll(&mut Context::from_waker(Waker::noop()));
        sent.send(polled.is_pending()).unwrap();
        match polled {
            std::task::Poll::Ready(row) => row,
            std::task::Poll::Pending => super::database::executor().unwrap().block_on(future),
        }
    });
    let yielded = crate::test_wait::recv_within(&received);
    drop(writer);
    let row = join_within(thread).unwrap().optimistic_value.unwrap();
    assert!(yielded);
    assert_eq!(database.db.find("Note", &crate::identity::RowId::new(&row.id).unwrap()).unwrap().unwrap().get("text"), Some(&serde_json::json!("saved")));
}
