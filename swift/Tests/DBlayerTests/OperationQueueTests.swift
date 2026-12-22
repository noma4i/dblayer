import DBlayerTesting
import Foundation
import Testing
@testable import DBlayer

private let queueFeed = #"{"data":{"feed":{"nodes":[{"__typename":"Moment","id":"1","uuid":"a","text":"m","likedByMe":false,"media":{},"createdAt":"2026-10-08T00:00:00.000Z"}],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}"#
private let queueUpdated = #"{"data":{"updateMoment":{"__typename":"Moment","id":"1","uuid":"a","text":"edited","likedByMe":false,"media":{},"createdAt":"2026-10-08T00:00:00.000Z"}}}"#
private let queueDefs = #"[{"name":"MomentsFeed","document":"query MomentsFeed($first: Int, $after: String) { feed(first: $first, after: $after) { nodes { id uuid text likedByMe media createdAt } pageInfo { hasNextPage endCursor } } }"},{"name":"UpdateMoment","document":"mutation UpdateMoment($id: ID!, $text: String) { updateMoment(id: $id, text: $text) { id uuid text likedByMe media createdAt } }"},{"name":"DeleteMoment","document":"mutation DeleteMoment($id: ID!) { deleteMoment(id: $id) { id } }"}]"#

private func momentsKeepingUpdates() throws -> String {
  var models = try JSONSerialization.jsonObject(with: Data(modelsArrayJSON.utf8)) as! [[String: Any]]
  let index = models.firstIndex { $0["key"] as? String == "Moment" }!
  var actions = models[index]["actions"] as! [[String: Any]]
  let update = actions.firstIndex { $0["name"] as? String == "update" }!
  actions[update]["on_failure"] = "keep"
  models[index]["actions"] = actions
  return specs(String(decoding: try JSONSerialization.data(withJSONObject: models), as: UTF8.self))
}

private extension OperationQueueStream {
  var queues: AsyncCompactMapSequence<OperationQueueStream, [OperationInfo]> {
    compactMap { if case let .queue(_, items) = $0 { items } else { nil } }
  }
}

/// The queue of operations through its public API: `operations()` shows each write with its status, and `retry` takes the fields of an `OperationInfo`.
extension BridgeProbeTests {
  @Test @MainActor
  func bridge_discard_same_action_parity_c9() async throws {
    let transport = MockTransport()
    transport.enqueue("MomentsFeed", reply: queueFeed)
    transport.enqueue("UpdateMoment", reply: #"{"errors":[{"message":"refused","extensions":{"code":"FORBIDDEN"}}]}"#)
    try await openSigned(config: Config(path: nil), modelsJson: try momentsKeepingUpdates(), transport: transport)
    try await registerStandOperations(DB.database, defsJson: queueDefs)
    let changes = Cursor(try await Moment.recent.live.stream())
    try await Moment.feed.load()
    let moment = try #require(await changes.first("the loaded moment") { $0.map(\.text) == ["m"] }?.first)
    let scope = try DB.account()
    let queue = Cursor(scope.operations().queues)
    let first = try await moment.update(text: "first")
    do {
      _ = try await first.confirmed()
      Issue.record("the first update was not refused")
    } catch let DbError.Rejected(_, kept) {
      #expect(kept)
    }
    try await DB.database.setOnline(online: false)
    _ = try await moment.update(text: "second")
    #expect(await queue.first("both updates are present") { $0.count == 2 && $0.contains { $0.status == .failed } } != nil)
    try await moment.discard(action: "update", in: scope)
    do {
      _ = try await first.confirmed(discardOnFailure: true)
      Issue.record("the discarded receipt confirmed")
    } catch let DbError.Interrupted(detail, reason) {
      #expect(detail == "Discarded")
      #expect(reason == nil)
    }
    let remaining = try #require(await queue.first("the failed update is gone") { $0.count == 1 && $0[0].status == .pending })
    #expect(remaining[0].action == "update")
    #expect(try await Moment.find(moment.id).current()?.text == "second")
  }

  @Test @MainActor
  func receipt_unknown_from_signed_server() async throws {
    let transport = MockTransport()
    transport.enqueue("MomentsFeed", reply: queueFeed)
    transport.enqueue("UpdateMoment", failure: .Unconfirmed)
    _ = try await openSignedClocked(modelsJson: modelsJSON, transport: transport, operations: queueDefs, writeReceipts: true)
    let changes = Cursor(try await Moment.recent.live.stream())
    try await Moment.feed.load()
    let moment = try #require(await changes.first("the loaded row") { $0.map(\.text) == ["m"] }?.first)
    let account = try DB.account()
    let queue = Cursor(account.operations().queues)
    let receipt = try await moment.update(text: "edited")
    do {
      _ = try await receipt.confirmed()
      Issue.record("the unknown receipt confirmed")
    } catch DbError.Unconfirmed {}
    let kept = try #require(await queue.first("the unconfirmed update is kept") { $0.count == 1 && $0[0].status == .unconfirmed })
    #expect(kept[0].action == "update")
    #expect(transport.calls.filter { $0.operationName == "UpdateMoment" }.count == 1)
    #expect((transport.cable as? EncryptedCablePeer)?.server.operationRequests("UpdateMoment") == 1)
    transport.enqueue("UpdateMoment", failure: .CompletedWithoutData(receiptIds: ["m77"]))
    let repeated = try await account.sendAgain(kept[0])
    try #require(await finishes("the repeat ends", timeout: .seconds(10)) {
      do {
        try await repeated.confirmed()
        Issue.record("the repeat confirmed")
      } catch let DbError.CompletedWithoutData(receiptIds) {
        #expect(receiptIds == ["m77"])
      } catch {
        Issue.record("the repeat ended with \(error)")
      }
    })
    #expect(await queue.first("the queue is empty") { $0.isEmpty } != nil)
    #expect(transport.calls.filter { $0.operationName == "UpdateMoment" }.count == 2)
    #expect((transport.cable as? EncryptedCablePeer)?.server.operationRequests("UpdateMoment") == 2)
  }

  @Test @MainActor
  func aRefusedUpdateStaysFailedWithItsErrorAndRetryByItsFieldsSendsItAgain() async throws {
    let transport = MockTransport()
    transport.enqueue("MomentsFeed", reply: queueFeed)
    transport.enqueue("UpdateMoment", failure: .Http(status: 422, detail: "refused"))
    transport.enqueue("UpdateMoment", reply: queueUpdated)
    try await openSigned(config: Config(path: nil), modelsJson: try momentsKeepingUpdates(), transport: transport)
    try await registerStandOperations(DB.database, defsJson: queueDefs)
    let changes = Cursor(try await Moment.recent.live.stream())
    try await Moment.feed.load()
    let moment = try #require(await changes.first("the loaded row") { $0.map(\.text) == ["m"] }?.first)
    let queue = Cursor(try DB.account().operations().queues)
    _ = try await moment.update(text: "edited")
    let failed = try #require(await queue.first("the update failed") { $0.first?.status == .failed }?.first)
    #expect(failed.error != nil && failed.model == "Moment" && failed.action == "update" && failed.rowId == moment.id)
    try await DB.account().retry(model: failed.model, id: failed.rowId, action: failed.action)
    #expect(await queue.first("the queue is empty") { $0.isEmpty } != nil)
    #expect(transport.calls.filter { $0.operationName == "UpdateMoment" }.count == 2)
  }

  @Test @MainActor
  func theStatusAndQueueStreamsEndWithTheCauseOfTheCore() async throws {
    let transport = MockTransport()
    transport.enqueue("MomentsFeed", reply: queueFeed)
    try await openSigned(config: Config(path: nil), modelsJson: modelsJSON, transport: transport)
    try await registerStandOperations(DB.database, defsJson: queueDefs)
    let changes = Cursor(try await Moment.recent.live.stream())
    try await Moment.feed.load()
    let moment = try #require(await changes.first("the loaded row") { $0.map(\.text) == ["m"] }?.first)
    let queue = Cursor(try DB.account().operations())
    let status = Cursor(try DB.account().uploadStatus(moment, action: "upload_clip"))
    #expect(await queue.next("the first queue") != nil)
    #expect(await status.next("the first status") != nil)

    await DB.closeForCleanup()

    guard case .ended(.closed)? = await queue.first("the end of the queue stream", where: { if case .ended = $0 { true } else { false } }) else { Issue.record("the queue stream did not end with Closed"); return }
    guard case .ended(.closed)? = await status.first("the end of the status stream", where: { if case .ended = $0 { true } else { false } }) else { Issue.record("the status stream did not end with Closed"); return }
  }
}
