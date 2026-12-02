import Foundation

extension RawFailure {
  init(_ error: Error) {
    if let limit = error as? ResponseLimitError {
      self.init(domain: "DBlayer.ResponseLimit", code: 1, message: "the answer is above the limit of \(limit.limit) bytes")
      return
    }
    let native = error as NSError
    self.init(domain: native.domain, code: Int64(native.code), message: error.localizedDescription)
  }
}

extension RawOutcome {
  static func failed(_ error: Error) -> RawOutcome { .failed(failure: RawFailure(error)) }
}

struct UrlSessionHttp: Sendable {
  let session: URLSession
  var trace = false

  func exchange(_ request: HttpRequest) async -> RawOutcome {
    guard let url = URL(string: request.url) else { return .failed(failure: RawFailure(domain: "url", code: nil, message: "")) }
    var urlRequest = URLRequest(url: url, timeoutInterval: TimeInterval(request.requestMs) / 1000)
    urlRequest.httpMethod = request.method
    urlRequest.httpShouldHandleCookies = false
    request.headers.forEach { urlRequest.setValue($1, forHTTPHeaderField: $0) }
    urlRequest.httpBody = Data(request.body.utf8)
    do {
      let (data, response) = try await BoundedExchange(limit: request.responseLimit, trace: trace ? TraceCall(request) : nil).run(in: session) { $0.dataTask(with: urlRequest) }
      let http = response as? HTTPURLResponse
      return .response(status: UInt16(clamping: http?.statusCode ?? 0), etag: nil, body: String(decoding: data, as: UTF8.self), serverTime: http?.value(forHTTPHeaderField: "X-Server-Time").flatMap { $0.contains(",") ? nil : $0 })
    } catch {
      return .failed(error)
    }
  }
}
