import DBlayerTesting
import Foundation
import Testing
@_spi(Testing) @testable import DBlayer

extension BridgeProbeTests {
  @Test @MainActor func awaitedCloseReleasesSQLiteFiles() async throws {
    let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
    try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
    defer { try? FileManager.default.removeItem(at: directory) }
    let path = directory.appendingPathComponent("close.sqlite").path
    do {
      try await openSignedOffline(config: Config(path: path), modelsJson: modelsJSON)
      #expect(openDescriptors(of: path) > 0, "the open database holds its file")
      try await DB.close()
      for suffix in ["", "-wal", "-shm"] {
        #expect(openDescriptors(of: path + suffix) == 0, "the awaited close releases close.sqlite\(suffix)")
      }
    } catch {
      await DB.closeForCleanup()
      throw error
    }
  }
}

extension BridgeProbeTests {
  @Test @MainActor func life_prop_not_open_typed() async throws {
    func code(_ call: () async throws -> Void) async -> String {
      do { try await call() } catch DbError.NotOpen(_) { return "not_open" } catch DbError.Closed(_) { return "closed" } catch { return "other \(error)" }
      return "none"
    }
    func entries() async -> [String] {
      [
        await code { _ = try await DB.call("Probe", variables: [:], as: JSONValue.self) },
        await code { try await DB.call("Probe", variables: [:]) },
        await code { try await DB.sessionCall("Probe", body: JSONValue.null) },
        await code { _ = try await DB.sessionCall("Probe", body: JSONValue.null, as: JSONValue.self) },
        await code { try await DB.sessionReset() },
        await code { _ = try await DB.subscriptionCensus() },
        await code { _ = try DB.openReport() },
        await code { _ = try DB.account() },
        await code { _ = try await Moment.recent.live.current() },
        await code { try await DB.close() },
      ]
    }
    await DB.closeForCleanup()
    #expect(await code { _ = try OpenDatabase().opened() } == "not_open")
    try await openSignedOffline(config: Config(path: nil), modelsJson: modelsJSON)
    try await DB.close()
    let afterClose = await entries()
    let gated = (0...8).map { afterClose[$0] }
    #expect(gated == Array(repeating: "closed", count: 9), "\(afterClose)")
    #expect(afterClose[9] == "none", "a second close answers success")
  }
}

extension BridgeProbeTests {
  @Test @MainActor func aQueryWithoutARelationIsInvalidFromTheCore() async throws {
    try await openSigned(config: Config(path: nil), modelsJson: modelsJSON, transport: MockTransport())
    func invalid(_ call: () async throws -> Void) async -> Bool {
      do { try await call() } catch DbError.Invalid(_) { return true } catch { return false }
      return false
    }
    #expect(await invalid { try await Query<Moment>().refresh() })
    #expect(await invalid { try await Query<Moment>().load() })
    await DB.closeForCleanup()
  }
}
