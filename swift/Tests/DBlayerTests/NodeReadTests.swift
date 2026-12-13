import DBlayerTesting
import Foundation
import Testing
@testable import DBlayer

extension BridgeProbeTests {
  private static let nodeDocuments: [(String, String)] = [
    ("ContainerNode", "query ContainerNode($id: ID!) { node(id: $id) { ... on Container { id title shareUrl isPublic } } }"),
    ("ContainersByIds", "query ContainersByIds($ids: [ID!]!) { nodes(ids: $ids) { ... on Container { id title } } }"),
    ("MomentTranscodeStatus", "query MomentTranscodeStatus($momentId: ID!) { node(id: $momentId) { ... on Moment { id uuid createdAt media } } }"),
  ]

  private func openNodeRig() async throws -> (MockTransport, TestClock) {
    let transport = MockTransport()
    let defs = Self.nodeDocuments.map { JSONValue.object(["name": .string($0.0), "document": .string($0.1)]) }
    let clock = try await openSignedClocked(modelsJson: modelsJSON, transport: transport, operations: JSONValue.array(defs).text)
    return (transport, clock)
  }

  private func nodeCalls(_ transport: MockTransport, _ operation: String) -> [TransportRequest] {
    transport.calls.filter { $0.operationName == operation }
  }

  @Test(.timeLimit(.minutes(1)))
  func nodePassesItsIdAndForceAndDecodesTheTypedRow() async throws {
    let (transport, clock) = try await openNodeRig()
    transport.enqueue("ContainerNode", reply: #"{"data":{"node":{"id":"c1","title":"one","shareUrl":"u","isPublic":true}}}"#)
    transport.enqueue("ContainerNode", reply: #"{"data":{"node":{"id":"c1","title":"two","shareUrl":"v","isPublic":false}}}"#)

    let first = try await Container.node("c1")
    #expect(first?.title == "one" && first?.shareUrl == "u" && first?.isPublic == true)
    #expect(nodeCalls(transport, "ContainerNode").first?.variablesJson == #"{"id":"c1"}"#)
    clock.advance(by: 1)
    let rereads = try await Container.node("c1", force: true)
    #expect(rereads?.title == "two")
    #expect(nodeCalls(transport, "ContainerNode").count == 2)
  }

  @Test(.timeLimit(.minutes(1)))
  func theVariableNameOfANodeReadFollowsTheDeclaration() async throws {
    let (transport, _) = try await openNodeRig()
    transport.enqueue("MomentTranscodeStatus", reply: #"{"data":{"node":{"id":"mo1","uuid":"u","createdAt":"2026-10-01T00:00:00.000Z","media":{"kind":"VIDEO"}}}}"#)
    #expect(try await Moment.transcodeStatus("mo1")?.id == "mo1")
    #expect(nodeCalls(transport, "MomentTranscodeStatus").first?.variablesJson == #"{"momentId":"mo1"}"#)
  }

  @Test(.timeLimit(.minutes(1)))
  func nodesPassesIdsAndDecodesTypedRows() async throws {
    let (transport, _) = try await openNodeRig()
    transport.enqueue("ContainersByIds", reply: #"{"data":{"nodes":[{"id":"c2","title":"b"},{"id":"c1","title":"a"}]}}"#)
    let rows = try await Container.nodes(["c2", "c1"])
    #expect(Dictionary(uniqueKeysWithValues: rows.map { ($0.id, $0.title) }) == ["c2": "b", "c1": "a"])
    #expect(nodeCalls(transport, "ContainersByIds").count == 1)
    #expect(nodeCalls(transport, "ContainersByIds").first?.variablesJson == #"{"ids":["c1","c2"]}"#)
  }
}

extension BridgeProbeTests {
  @MainActor
  @Test
  func publishedEntitiesAreAvailableInRequestedOrderBeforeListDelivery() async throws {
    let (transport, _) = try await openNodeRig()
    let ids = ["c1", "c2", "c3"]
    transport.enqueue("ContainersByIds", reply: #"{"data":{"nodes":[{"id":"c1","title":"one"},{"id":"c2","title":"two"},{"id":"c3","title":"three"}]}}"#)
    _ = try await Container.nodes(ids)
    let account = try DB.account()
    func peek(_ keys: [String], _ fetch: ReadFetch = .never) -> [String] {
      account.peekProjectedEntities(Container.self, ids: keys, fetch: fetch).map(\.id)
    }
    let calls = transport.calls.count
    let baseline = try await DB.subscriptionCensus().observedQueries
    #expect(peek(ids).isEmpty)
    #expect(try await DB.subscriptionCensus().observedQueries == baseline)
    var held = ids.map { account.projectedEntity(Container.self, $0) }
    await eventually("all three live rows have arrived") { held.allSatisfy { $0.value != nil } }
    let order = ["c3", "c1", "c2"]
    #expect(peek(order) == order)
    #expect(peek(["c3", "absent", "c1", "c3"]) == ["c3", "c1", "c3"])
    #expect(peek(ids, .ifMissing).isEmpty)
    #expect(peek(["absent"], .force).isEmpty)
    #expect(try await DB.subscriptionCensus().observedQueries == baseline + 3)
    #expect(transport.calls.count == calls)
    held.removeFirst()
    #expect(peek(order) == ["c3", "c2"])
    try await DB.sessionReset()
    #expect(peek(order).isEmpty)
    await eventually("end reaches live rows") { held.last?.projection.ended == .sessionEnded }
    #expect(peek(order).isEmpty)
  }

  @MainActor
  @Test
  func secondReaderReadsWarmValueSynchronously() async throws {
    let (transport, clock) = try await openNodeRig()
    transport.enqueue("ContainerNode", reply: #"{"data":{"node":{"id":"c1","title":"warm"}}}"#)
    _ = try await Container.node("c1")
    let scope = try DB.account()
    var first: ProjectedEntity<Container>? = scope.projectedEntity(Container.self, "c1", fetch: .never)
    await eventually("the first reader has the row") { first?.value?.title == "warm" }
    let revision = try #require(first?.projection.revision)
    #expect(try await DB.subscriptionCensus().observedQueries == 1)
    let second = scope.projectedEntity(Container.self, "c1", fetch: .never)
    #expect(second.value?.title == "warm")
    #expect(second.projection.revision == revision)
    #expect(second.state != nil)
    let observed = try await DB.subscriptionCensus().observedQueries
    #expect(observed == 1)
    weak var previous = first
    first = nil
    #expect(previous == nil)
    clock.advance(by: 1)
    transport.enqueue("ContainerNode", reply: #"{"data":{"node":{"id":"c1","title":"next"}}}"#)
    _ = try await Container.node("c1", force: true)
    await eventually("the remaining reader advances") { second.value?.title == "next" }
    try await DB.sessionReset()
    await eventually("the reader reports the epoch end") { second.projection.ended == .sessionEnded }
    let stale = scope.projectedEntity(Container.self, "c1")
    await eventually("the stale scope ends before a snapshot") { stale.projection.ended == .sessionEnded }
    #expect(stale.projection.revision == nil)
    #expect(stale.value == nil)
  }
}
