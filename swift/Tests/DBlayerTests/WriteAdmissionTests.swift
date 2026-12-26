import DBlayer
import Foundation
import XCTest

final class WriteAdmissionTests: XCTestCase {
  func testAccountCreateWithoutSessionPortsThrowsNoSessionAndKeepsDeviceWrites() async throws {
    let directory = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
    try FileManager.default.createDirectory(at: directory, withIntermediateDirectories: true)
    addTeardownBlock { try FileManager.default.removeItem(at: directory) }

    // Both fixture types have one `title` string, so their generated wire layouts match these declarations.
    let fields = #"[{"name":"id","kind":{"type":"scalar","kind":"id"}},{"name":"title","kind":{"type":"scalar","kind":"str"}}]"#
    let models = """
      {"models":[\
      {"key":"LedgerFeed","fields":\(fields),"storage":"local","partition":"device"},\
      {"key":"Shadow","fields":\(fields),"storage":"local","partition":"account"}]}
      """
    // No endpoint, encrypted config or credential store: the shipped open installs no session ports.
    try await DB.open(modelsJSON: models, path: directory.appendingPathComponent("admission.sqlite").path, uploadTaskTitle: "Upload")
    // Teardown blocks run last in, first out: the database closes before its directory goes.
    addTeardownBlock { try await DB.close() }

    let before = try await LedgerFeed.create(title: "before")
    XCTAssertEqual(before.optimisticValue?.title, "before")

    do {
      _ = try await Shadow.create(title: "restricted")
      XCTFail("the account create returned a receipt instead of NoSession")
    } catch DbError.NoSession(_) {
    } catch {
      XCTFail("the account create threw \(error) instead of NoSession")
    }

    let after = try await LedgerFeed.create(title: "after")
    XCTAssertEqual(after.optimisticValue?.title, "after")

    let stored = try await Query<LedgerFeed>().read()
    XCTAssertEqual(stored.map(\.title).sorted(), ["after", "before"])
  }
}
