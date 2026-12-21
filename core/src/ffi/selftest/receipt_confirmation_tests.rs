use serde_json::{json, Value};
use super::bridge_command_tests::{announced_offline_create_declared, AnnouncedCreate};
use super::rig_tests::bound;
use crate::ffi::{Database, OperationInfo, OperationQueueStatus, QuerySpec, ReadRequest, ReadValue};

/// `Group.announce` answers a `Message` and declares which independent row confirms it: the key, the author, the account and the filter.
fn declare_confirmation(models: &mut Value, operations: &mut Vec<Value>) {
    let mut key = crate::schema::FieldSpec::scalar("clientKey", crate::value::ScalarKind::Str);
    key.nullable = true;
    let models = models.as_array_mut().unwrap();
    let message = models.iter_mut().find(|model| model["key"] == "Message").unwrap();
    message["fields"].as_array_mut().unwrap().push(serde_json::to_value(key).unwrap());
    let group = models.iter_mut().find(|model| model["key"] == "Group").unwrap();
    let announce = group["actions"].as_array_mut().unwrap().iter_mut().find(|action| action["name"] == "announce").unwrap();
    announce["ignore_response"] = json!(false);
    announce["lands"] = json!([{"model": "Message", "root": "announceGroup.message"}]);
    announce["confirmation"] = json!({"model": "Message", "key": "clientKey", "author": "chatId", "account": "User", "conditions": {"text": "NOTICE"}});
    for operation in operations.iter_mut() {
        match operation["name"].as_str() {
            Some("AnnounceGroup") => operation["document"] = json!("mutation AnnounceGroup($groupId: ID!, $note: String!, $tone: String) { announceGroup(groupId: $groupId, note: $note, tone: $tone) { id name message { id chatId text at clientKey } } }"),
            Some("Thread") => operation["document"] = json!("query Thread($chatId: ID!) { thread(chatId: $chatId) { id chatId text at clientKey } }"),
            _ => {}
        }
    }
}

async fn queue(database: &Database) -> Vec<OperationInfo> {
    let stream = database.subscribe_values(database.session_epoch(), ReadRequest::Operations);
    let items = match bound(stream.pull_next()).await {
        Some(ReadValue::Operations { items, .. }) => items,
        other => panic!("the operation queue ended: {other:?}"),
    };
    bound(stream.cancel()).await;
    items
}

fn shown(items: &[OperationInfo]) -> Vec<(i64, String, OperationQueueStatus)> {
    items.iter().map(|item| (item.seq, item.key.clone(), item.status)).collect()
}

/// An independent server row that matches the declared confirmation removes only the unconfirmed intent that carried its key, also after a restart. A row of another author or another filter changes nothing, and a stale consent to repeat the removed intent is refused without a request.
#[tokio::test(flavor = "multi_thread")]
async fn a_matching_independent_row_confirms_only_the_intent_that_sent_its_key() { scenario(false).await; }

/// The same, after an explicit repeat of the first intent changed its key: the row carries the key of the first cycle, the restart keeps the match, and the current key cannot repeat the removed intent.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_confirmation_previous_key_after_repeat_and_reopen() { scenario(true).await; }

async fn scenario(repeated: bool) {
    let AnnouncedCreate { launch, _directory, database, http, accepted, .. } = announced_offline_create_declared(None, None, declare_confirmation).await;
    let receiver = bound(database.confirmed(accepted, false)).await.unwrap().value.expect("the stored receiver").id;
    bound(database.set_online(false)).await.unwrap();
    bound(crate::ffi::settled(&database)).await.unwrap();
    let epoch = database.session_epoch();
    let mut acted = Vec::new();
    for _ in 0..2 {
        acted.push(bound(database.act(epoch, "Group".into(), receiver.clone(), "announce".into(), "{}".into(), json!({"note": "hello"}).to_string())).await.unwrap());
    }
    bound(crate::ffi::settled(&database)).await.unwrap();
    bound(database.set_online(true)).await.unwrap();
    let unknown = |outcome: Result<crate::ffi::WireConfirmed, crate::ffi::DbError>| assert!(matches!(outcome, Err(crate::ffi::DbError::Unconfirmed)), "{outcome:?}");
    unknown(bound(database.confirmed(acted[0].clone(), false)).await);
    bound(crate::ffi::settled(&database)).await.unwrap();
    let original = queue(&database).await.remove(0);
    if repeated {
        let repeat = bound(database.send_again(epoch, original.seq, original.key.clone())).await.unwrap();
        unknown(bound(database.confirmed(repeat.clone(), false)).await);
        unknown(bound(database.confirmed(acted[0].clone(), false)).await);
        bound(crate::ffi::settled(&database)).await.unwrap();
        let replaced = queue(&database).await;
        assert_ne!(replaced[0].key, original.key, "the repeat kept the key: {replaced:?}");
        assert_eq!(replaced[0].status, OperationQueueStatus::Unconfirmed, "{replaced:?}");
    }
    let before = queue(&database).await;
    assert_eq!(before.len(), 2, "two identical intents are queued: {before:?}");
    assert_ne!(before[0].key, before[1].key, "the intents share a key");
    let (first, second) = (before[0].clone(), before[1].clone());
    assert_eq!(first.status, OperationQueueStatus::Unconfirmed, "{before:?}");
    let sent = http.announced.lock().unwrap().len();
    bound(database.close_database()).await.unwrap();

    let database = launch.open().await;
    bound(crate::ffi::settled(&database)).await.unwrap();
    let epoch = database.session_epoch();
    assert_eq!(shown(&queue(&database).await), shown(&before), "the restart changed the queue");
    bound(database.load(epoch, "User".into(), "profile".into(), "{}".into())).await.unwrap();
    let profile = bound(database.read_query(epoch, QuerySpec::json(r#"{"model":"User","relation":"profile","params":{}}"#))).await.unwrap();
    assert_eq!(profile.len(), 1, "the account row");
    let account = profile[0].id.clone();

    let arrives = |id: &str, author: &str, text: &str, key: &str| json!({"data": {"thread": [{"__typename": "Message", "id": id, "chatId": author, "text": text, "at": 1, "clientKey": key}]}});
    let reads = |author: String| {
        let database = database.clone();
        async move { bound(database.load(database.session_epoch(), "Message".into(), "thread".into(), json!({"chatId": author}).to_string())).await.unwrap(); bound(crate::ffi::settled(&database)).await.unwrap(); }
    };
    http.world.answer_with("Thread", arrives("m-author", "stranger", "NOTICE", &original.key));
    reads("stranger".into()).await;
    assert_eq!(shown(&queue(&database).await), shown(&before), "a row of another author cleared an intent");
    launch.clock.advance(400_000);
    http.world.answer_with("Thread", arrives("m-filter", &account, "OTHER", &original.key));
    reads(account.clone()).await;
    assert_eq!(shown(&queue(&database).await), shown(&before), "a row of another filter cleared an intent");

    launch.clock.advance(400_000);
    http.world.answer_with("Thread", arrives("m-match", &account, "NOTICE", &original.key));
    reads(account.clone()).await;
    let remaining = queue(&database).await;
    assert_eq!(shown(&remaining).into_iter().map(|(_, key, _)| key).collect::<Vec<_>>(), vec![second.key.clone()], "the matching row must remove only the first intent: {remaining:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    let sent_after = http.announced.lock().unwrap().len();
    let unblocked = queue(&database).await;
    assert_eq!(unblocked.iter().map(|item| (item.key.clone(), item.status, item.blocked_by)).collect::<Vec<_>>(), vec![(second.key.clone(), OperationQueueStatus::Unconfirmed, None)], "the second intent did not go out after the first left: {unblocked:?}");
    assert_eq!(sent_after, sent + 1, "the second intent goes out exactly once after the first left");

    let stale = bound(database.send_again(epoch, first.seq, first.key.clone())).await;
    assert!(stale.is_err(), "a consent to repeat a confirmed intent was accepted: {stale:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(http.announced.lock().unwrap().len(), sent_after, "the stale consent sent a request ({sent} before the match)");
    bound(database.close_database()).await.unwrap();
}

/// A matching independent row that is read while the request is sent and its answer is held: the answer still ends unknown for its cycle, the intent leaves the queue, and the key cannot repeat it.
#[tokio::test(flavor = "multi_thread")]
async fn receipt_confirmation_late_answer_after_a_row_read_during_the_send() {
    let AnnouncedCreate { _directory, database, http, accepted, .. } = announced_offline_create_declared(None, None, declare_confirmation).await;
    let epoch = database.session_epoch();
    let receiver = bound(database.confirmed(accepted, false)).await.unwrap().value.expect("the stored receiver").id;
    bound(database.load(epoch, "User".into(), "profile".into(), "{}".into())).await.unwrap();
    let profile = bound(database.read_query(epoch, QuerySpec::json(r#"{"model":"User","relation":"profile","params":{}}"#))).await.unwrap();
    let account = profile[0].id.clone();

    let gate = super::rig_tests::Gate::new();
    *http.announce_gate.lock().unwrap() = Some(gate.clone());
    let sent = bound(database.act(epoch, "Group".into(), receiver, "announce".into(), "{}".into(), json!({"note": "hello"}).to_string())).await.unwrap();
    bound(gate.entered()).await;
    let held = queue(&database).await;
    assert_eq!(held.len(), 1, "{held:?}");
    let key = held[0].key.clone();
    assert_eq!(http.announced.lock().unwrap().len(), 1);

    http.world.answer_with("Thread", json!({"data": {"thread": [{"__typename": "Message", "id": "m-match", "chatId": account, "text": "NOTICE", "at": 1, "clientKey": key}]}}));
    bound(database.load(epoch, "Message".into(), "thread".into(), json!({"chatId": account}).to_string())).await.unwrap();
    gate.release();
    let outcome = bound(database.confirmed(sent, false)).await;
    assert!(matches!(outcome, Err(crate::ffi::DbError::Unconfirmed)), "{outcome:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    let left = queue(&database).await;
    assert!(left.is_empty(), "the late unknown answer kept an intent that its row already confirmed: {left:?}");
    let stale = bound(database.send_again(epoch, held[0].seq, key)).await;
    assert!(stale.is_err(), "{stale:?}");
    bound(crate::ffi::settled(&database)).await.unwrap();
    assert_eq!(http.announced.lock().unwrap().len(), 1, "the stale consent sent a request");
    bound(database.close_database()).await.unwrap();
}
