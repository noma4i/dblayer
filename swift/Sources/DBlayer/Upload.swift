import Foundation

public struct UploadRequest: Sendable {
  public var path: String?
  public var name: String?
  public var mime: String?
  public var variables: [String: JSONValue]
  public var prepare: Data?
  public var maxBytes: UInt64?

  public init(path: String, name: String? = nil, mime: String? = nil, variables: [String: JSONValue] = [:], prepare: Data? = nil, maxBytes: UInt64? = nil) {
    (self.path, self.name, self.mime, self.variables, self.prepare, self.maxBytes) = (path, name, mime, variables, prepare, maxBytes)
  }

  private init(variables: [String: JSONValue]) {
    (path, name, mime, self.variables, prepare, maxBytes) = (nil, nil, nil, variables, nil, nil)
  }

  public static func pending(variables: [String: JSONValue] = [:]) -> Self { Self(variables: variables) }

  var wire: WireUploadRequest {
    get throws { WireUploadRequest(source: path.map { .file(path: $0, name: name, mime: mime, prepare: prepare, maxBytes: maxBytes) } ?? .pending, variablesJson: try JSONValue.object(variables).text) }
  }
}

/// A staged file associated with a new or existing row.
public struct StagedUpload<Model: DBModel>: Sendable {
  public let id: String
  public let action: String
  let database: Database
  let epoch: UInt64

  /// Sends the final mutation with `values` and `variables`. A second call throws `Invalid`.
  nonisolated(nonsending) public func commit(values: [String: JSONValue], variables: [String: JSONValue] = [:]) async throws -> MutationReceipt<Model> {
    try await DB.ordered(database, epoch: epoch) { root, database, epoch in
      let receipt = try await database.commitStaged(epoch: epoch, model: Model.modelName, rowId: id, action: action, valuesJson: JSONValue.object(values).text, variablesJson: JSONValue.object(variables).text)
      return try MutationReceipt(database: root, wire: receipt)
    }
  }

  /// Removes the transfer and its files. Returns the value of the core.
  nonisolated(nonsending) public func discard() async throws -> Bool {
    try await DB.ordered(database, epoch: epoch) { root, database, epoch in
      try await database.discardStaged(epoch: epoch, model: Model.modelName, rowId: id, action: action)
    }
  }

  nonisolated(nonsending) public func cancelUpload() async throws -> Bool {
    try await DB.ordered(database, epoch: epoch) { root, database, epoch in
      try await database.cancelStaged(epoch: epoch, model: Model.modelName, rowId: id, action: action)
    }
  }
}

public struct UploadItem: Sendable {
  public var values: [String: JSONValue]
  public var path: String?
  public var name: String?
  public var mime: String?
  public var variables: [String: JSONValue]
  public var prepare: Data?
  public var maxBytes: UInt64?

  public init(values: [String: JSONValue], path: String, name: String? = nil, mime: String? = nil, variables: [String: JSONValue] = [:], prepare: Data? = nil, maxBytes: UInt64? = nil) {
    (self.values, self.path, self.name, self.mime, self.variables, self.prepare, self.maxBytes) = (values, path, name, mime, variables, prepare, maxBytes)
  }

  public init(values: [String: JSONValue], request: UploadRequest) {
    (self.values, path, name, mime, variables, prepare, maxBytes) = (values, request.path, request.name, request.mime, request.variables, request.prepare, request.maxBytes)
  }

  var wire: WireUploadItem {
    get throws { WireUploadItem(valuesJson: try JSONValue.object(values).text, source: path.map { .file(path: $0, name: name, mime: mime, prepare: prepare, maxBytes: maxBytes) } ?? .pending, variablesJson: try JSONValue.object(variables).text) }
  }
}

public struct UploadSource: Sendable {
  public var path: String
  public var name: String?
  public var mime: String?
  public var values: [String: JSONValue]
  public var variables: [String: JSONValue]
  public var prepare: Data?
  public var maxBytes: UInt64?

  public init(path: String, name: String? = nil, mime: String? = nil, values: [String: JSONValue] = [:], variables: [String: JSONValue] = [:], prepare: Data? = nil, maxBytes: UInt64? = nil) {
    (self.path, self.name, self.mime, self.values, self.variables, self.prepare, self.maxBytes) = (path, name, mime, values, variables, prepare, maxBytes)
  }

  var wire: WireUploadSource {
    get throws { WireUploadSource(path: path, name: name, mime: mime, valuesJson: try JSONValue.object(values).text, variablesJson: try JSONValue.object(variables).text, prepare: prepare, maxBytes: maxBytes) }
  }
}

public struct UploadBatchRequest: Sendable {
  public var operation: String
  public var variables: [String: JSONValue]

  public init(operation: String, variables: [String: JSONValue] = [:]) {
    (self.operation, self.variables) = (operation, variables)
  }

  var wire: WireUploadBatch {
    get throws { WireUploadBatch(operation: operation, variablesJson: try JSONValue.object(variables).text) }
  }
}

extension DBModel {
  nonisolated(nonsending) public func supplySource(action: String, source: UploadSource, in scope: AccountScope? = nil) async throws { try await Self.supplySource(id: id, action: action, source: source, in: scope) }
  nonisolated(nonsending) public static func supplySource(id: String, action: String, source: UploadSource, in scope: AccountScope? = nil) async throws {
    try await DB.ordered(scope) { root, database, epoch in
      try await database.supplySource(epoch: epoch, model: modelName, rowId: id, action: action, source: source.wire)
    }
  }
  nonisolated(nonsending) public func failSource(action: String, message: String, in scope: AccountScope? = nil) async throws { try await Self.failSource(id: id, action: action, message: message, in: scope) }
  nonisolated(nonsending) public static func failSource(id: String, action: String, message: String, in scope: AccountScope? = nil) async throws {
    try await DB.ordered(scope) { root, database, epoch in
      try await database.failSource(epoch: epoch, model: modelName, rowId: id, action: action, message: message)
    }
  }
  nonisolated(nonsending) public func cancelUpload(action: String, in scope: AccountScope? = nil) async throws -> Bool { try await Self.cancelUpload(id: id, action: action, in: scope) }
  nonisolated(nonsending) public static func cancelUpload(id: String, action: String, in scope: AccountScope? = nil) async throws -> Bool {
    try await DB.ordered(scope) { root, database, epoch in
      try await database.cancelUpload(epoch: epoch, model: modelName, rowId: id, action: action)
    }
  }
}
