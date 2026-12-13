import Foundation
import Testing
@testable import DBlayer

private final class LimitProtocol: URLProtocol, @unchecked Sendable {
  override class func canInit(with request: URLRequest) -> Bool { true }
  override class func canonicalRequest(for request: URLRequest) -> URLRequest { request }
  override func startLoading() {
    let url = request.url!
    let parts = url.lastPathComponent.split(separator: "-")
    let length = Int(parts[0])!
    let time = parts[1] == "time" ? "1800000000" : parts[1] == "combined" ? "1800000000, 1800000001" : nil
    let headers = time.map { ["X-Server-Time": $0] } ?? (parts[1] == "length" ? ["Content-Length": String(length)] : [:])
    let response = HTTPURLResponse(url: url, statusCode: length == 0 ? 400 : 200, httpVersion: nil, headerFields: headers)!
    client?.urlProtocol(self, didReceive: response, cacheStoragePolicy: .notAllowed)
    for _ in 0..<length { client?.urlProtocol(self, didLoad: Data([97])) }
    client?.urlProtocolDidFinishLoading(self)
  }
  override func stopLoading() {}
}

private final class LimitProgress: ByteProgress, @unchecked Sendable {
  init() { super.init(noHandle: .init()) }
  required init(unsafeFromHandle handle: UInt64) { fatalError("not a core object") }
  override func sent(bytes: UInt64) {}
  override func isCancelled() -> Bool { false }
}

struct ResponseLimitTests {
  @Test
  func encryptedHttpCarriesOnlyASingleServerTime() async {
    let config = URLSessionConfiguration.ephemeral
    config.protocolClasses = [LimitProtocol.self]
    let session = URLSession(configuration: config)
    defer { session.invalidateAndCancel() }
    let http = UrlSessionTransport(session: session)
    for mode in ["time", "combined", "absent"] {
      let request = HttpRequest(author: .bootstrap, requestId: 1, attempt: 1, url: "https://example.test/0-\(mode)", method: "POST", headers: [:], body: "{}", connectMs: 10_000, requestMs: 30_000, purpose: .standard, responseLimit: 16, operation: "", sequence: nil)
      let outcome = await http.send(request: request)
      #expect(outcome == .response(status: 400, etag: nil, body: "", serverTime: mode == "time" ? "1800000000" : nil))
    }
  }

  @Test
  func boundary_put_response_limit_c9() async throws {
    let file = FileManager.default.temporaryDirectory.appendingPathComponent(UUID().uuidString)
    try Data("file".utf8).write(to: file)
    defer { try? FileManager.default.removeItem(at: file) }
    for length in [16, 17] {
      for mode in ["length", "chunked"] {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [LimitProtocol.self]
        let session = URLSession(configuration: config)
        defer { session.invalidateAndCancel() }
        let url = "https://example.test/\(UUID().uuidString)/\(length)-\(mode)"
        let target = PutTarget(url: url, headers: [:], connectMs: 10_000, requestMs: 30_000, responseLimit: 16)
        let outcome = await UrlSessionTransport(session: session, trace: length == 17).put(target: target, file: PutFile(path: file.path, offset: 0, length: 4), identity: TransferIdentity(operationId: 1, itemId: "x", step: .put), progress: LimitProgress())
        if length == 16 { #expect(outcome == .response(status: 200, etag: nil, body: String(repeating: "a", count: 16))) }
        else {
          let failure = try #require(rawFailure(outcome))
          #expect((failure.domain, failure.code) == ("DBlayer.ResponseLimit", 1))
        }
      }
    }
  }
  @Test
  func boundary_http_response_limit_c9() async throws {
    for length in [16, 17] {
      for mode in ["length", "chunked"] {
        let config = URLSessionConfiguration.ephemeral
        config.protocolClasses = [LimitProtocol.self]
        let session = URLSession(configuration: config)
        defer { session.invalidateAndCancel() }
        let url = "https://example.test/\(UUID().uuidString)/\(length)-\(mode)"
        let request = HttpRequest(author: .session, requestId: 0, attempt: 1, url: url, method: "POST", headers: [:], body: "{}", connectMs: 10_000, requestMs: 30_000, purpose: .standard, responseLimit: 16, operation: "Probe", sequence: nil)
        let outcome = await UrlSessionTransport(session: session, trace: mode == "chunked").send(request: request)
        if length == 16 { #expect(outcome == .response(status: 200, etag: nil, body: String(repeating: "a", count: 16))) }
        else {
          let failure = try #require(rawFailure(outcome))
          #expect((failure.domain, failure.code) == ("DBlayer.ResponseLimit", 1))
        }
      }
    }
  }
}
