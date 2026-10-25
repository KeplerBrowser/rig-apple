import Foundation
import FoundationModels

struct BridgeError: Error, CustomStringConvertible {
  let description: String
  init(_ description: String) { self.description = description }
}

/// Translate the supported JSON Schema subset through Apple's public builders.
/// Unsupported constraints fail explicitly instead of being lost during decoding.
struct Schema: Decodable, Sendable {
  let type: String
  let description: String?
  let value: DynamicGenerationSchema

  private struct Key: CodingKey {
    let stringValue: String
    var intValue: Int? { nil }
    init?(stringValue: String) { self.stringValue = stringValue }
    init?(intValue: Int) { return nil }
  }

  private enum CodingKeys: String, CodingKey, CaseIterable {
    case type, title, description, properties, required, items, additionalProperties
    case choices = "enum"
    case dialect = "$schema"
  }

  init(from decoder: any Decoder) throws {
    let keys = try decoder.container(keyedBy: Key.self).allKeys.map(\.stringValue)
    let unsupported = Set(keys).subtracting(CodingKeys.allCases.map(\.rawValue))
    guard unsupported.isEmpty else {
      throw BridgeError(
        "Unsupported JSON Schema keywords: \(unsupported.sorted().joined(separator: ", "))")
    }
    let fields = try decoder.container(keyedBy: CodingKeys.self)
    type = try fields.decode(String.self, forKey: .type)
    description = try fields.decodeIfPresent(String.self, forKey: .description)
    let name =
      try fields.decodeIfPresent(String.self, forKey: .title)
      ?? decoder.codingPath.map(\.stringValue).joined(separator: "_")
    if let choices = try fields.decodeIfPresent([String].self, forKey: .choices) {
      guard type == "string" else { throw BridgeError("Only string enums are supported") }
      value = DynamicGenerationSchema(name: name, description: description, anyOf: choices)
      return
    }
    switch type {
    case "object":
      if try fields.decodeIfPresent(Bool.self, forKey: .additionalProperties) == true {
        throw BridgeError("Apple tool schemas require closed objects")
      }
      let properties = try fields.decodeIfPresent([String: Schema].self, forKey: .properties) ?? [:]
      let required = Set(try fields.decodeIfPresent([String].self, forKey: .required) ?? [])
      guard required.isSubset(of: Set(properties.keys)) else {
        throw BridgeError("Required properties must be declared in the schema")
      }
      value = DynamicGenerationSchema(
        name: name, description: description,
        properties: properties.keys.sorted().map { key in
          let property = properties[key]!
          return .init(
            name: key, description: property.description, schema: property.value,
            isOptional: !required.contains(key))
        })
    case "array":
      value = DynamicGenerationSchema(arrayOf: try fields.decode(Schema.self, forKey: .items).value)
    case "string": value = DynamicGenerationSchema(type: String.self)
    case "integer": value = DynamicGenerationSchema(type: Int.self)
    case "number": value = DynamicGenerationSchema(type: Double.self)
    case "boolean": value = DynamicGenerationSchema(type: Bool.self)
    default: throw BridgeError("Unsupported JSON Schema type: \(type)")
    }
  }
}

struct Definition: Decodable, Sendable {
  let name: String
  let description: String
  let parameters: Schema
}

struct Command: Decodable, Sendable {
  let kind: String
  let prompt: String?
  let instructions: String?
  let tools: [Definition]?
  let maxTokens: Int?
  let id: String?
  let output: String?
}

/// An actual Apple Tool with its own name and schema; only Rig executes its body.
struct RoutedTool: Tool {
  typealias Arguments = GeneratedContent
  let name: String
  let description: String
  let parameters: GenerationSchema
  let run: Run

  func call(arguments: GeneratedContent) async throws -> String {
    try await run.invoke(name: name, arguments: arguments.jsonString)
  }
}

/// One process owns one session, generation task and set of tool continuations.
actor Run {
  private let scripted: Bool
  private let identifier = UUID().uuidString
  private var generation: Task<Void, Never>?
  private var pending: [String: CheckedContinuation<String, any Error>] = [:]
  private var sequence = 0
  private var resumed = 0
  private var activeCallbacks = 0
  private var callbacksSettled: CheckedContinuation<Void, Never>?
  private var cancelled = false
  private var finished = false

  init(scripted: Bool) { self.scripted = scripted }

  func start(_ command: Command) throws {
    guard generation == nil, !cancelled, let prompt = command.prompt else {
      throw BridgeError("Expected one start command with a prompt per helper")
    }
    let tools = try (command.tools ?? []).map { definition in
      guard definition.parameters.type == "object" else {
        throw BridgeError("Tool parameters must be an object")
      }
      return RoutedTool(
        name: definition.name, description: definition.description,
        parameters: try GenerationSchema(root: definition.parameters.value, dependencies: []),
        run: self)
    }
    generation = Task {
      do {
        let text = try await generate(
          prompt: prompt, instructions: command.instructions ?? "", tools: tools,
          maxTokens: command.maxTokens)
        await finish(.success(text))
      } catch { await finish(.failure(error)) }
    }
  }

  private func generate(prompt: String, instructions: String, tools: [RoutedTool], maxTokens: Int?)
    async throws -> String
  {
    try Task.checkCancellation()
    if scripted {
      if prompt == "wait" {
        emit(["kind": "generating"])
        try await Task.sleep(for: .seconds(3600))
        throw BridgeError("Script must be cancelled")
      }
      if prompt == "schema" {
        let schemas = try tools.map { tool in
          [
            "name": tool.name,
            "parameters": try JSONSerialization.jsonObject(
              with: JSONEncoder().encode(tool.parameters)),
          ]
        }
        return String(decoding: try JSONSerialization.data(withJSONObject: schemas), as: UTF8.self)
      }
      guard let tool = tools.first else { throw BridgeError("Script requires a tool") }
      let json = String(decoding: try JSONEncoder().encode(["value": prompt]), as: UTF8.self)
      let arguments = try GeneratedContent(json: json)
      if prompt.hasPrefix("parallel:") {
        async let first = tool.call(arguments: arguments)
        async let second = tool.call(arguments: arguments)
        let (a, b) = try await (first, second)
        return a + "|" + b
      }
      let first = try await tool.call(arguments: arguments)
      return first + "|" + (try await tool.call(arguments: arguments))
    }
    let session = LanguageModelSession(tools: tools, instructions: instructions)
    emit(["kind": "generating"])
    let options = GenerationOptions(temperature: 0, maximumResponseTokens: maxTokens ?? 512)
    return try await session.respond(to: prompt, options: options).content
  }

  func invoke(name: String, arguments: String) async throws -> String {
    try Task.checkCancellation()
    guard !cancelled, !finished else { throw CancellationError() }
    sequence += 1
    let id = "apple-\(identifier)-\(sequence)"
    activeCallbacks += 1
    defer {
      activeCallbacks -= 1
      if activeCallbacks == 0 {
        callbacksSettled?.resume()
        callbacksSettled = nil
      }
    }
    return try await withTaskCancellationHandler {
      try Task.checkCancellation()
      return try await withCheckedThrowingContinuation { continuation in
        pending[id] = continuation
        emit(["kind": "tool", "id": id, "name": name, "arguments": arguments])
      }
    } onCancel: {
      Task { await self.cancelCall(id) }
    }
  }

  private func cancelCall(_ id: String) {
    pending.removeValue(forKey: id)?.resume(throwing: CancellationError())
  }

  func resume(_ command: Command) throws {
    guard let id = command.id, let output = command.output,
      let continuation = pending.removeValue(forKey: id)
    else {
      throw BridgeError("Result does not match a pending call")
    }
    resumed += 1
    emit(["kind": "resumed", "id": id, "pending": pending.count, "resumed": resumed])
    continuation.resume(returning: output)
  }

  private func releasePending() {
    let waiting = pending.values
    pending.removeAll()
    for continuation in waiting { continuation.resume(throwing: CancellationError()) }
  }

  func cancel() async {
    cancelled = true
    generation?.cancel()
    releasePending()
    if let generation {
      await generation.value
    } else {
      await finish(.failure(CancellationError()))
    }
  }

  func fail(_ error: any Error) async {
    emit(["kind": "error", "message": String(describing: error)])
    await cancel()
  }

  private func finish(_ result: Result<String, any Error>) async {
    finished = true
    releasePending()
    if activeCallbacks > 0 {
      await withCheckedContinuation { callbacksSettled = $0 }
    }
    if cancelled {
      var event: [String: Any] = [
        "kind": "cancelled", "pending": pending.count, "resumed": resumed,
      ]
      if case .failure(let error) = result {
        event["generation_error"] = String(reflecting: error)
      }
      emit(event)
    } else {
      switch result {
      case .success(let text):
        emit(["kind": "done", "text": text, "pending": pending.count, "resumed": resumed])
      case .failure(let error): emit(["kind": "error", "message": String(describing: error)])
      }
    }
    exit(0)
  }
}

/// Stdout carries protocol events only. All calls are serialized by the run actor.
func emit(_ event: [String: Any]) {
  var data = try! JSONSerialization.data(withJSONObject: event, options: [.sortedKeys])
  data.append(10)
  FileHandle.standardOutput.write(data)
}

@main
struct Helper {
  static func main() async {
    let scripted = CommandLine.arguments.contains("--scripted")
    emit(["kind": "ready", "available": scripted || SystemLanguageModel.default.isAvailable])
    let run = Run(scripted: scripted)
    do {
      for try await line in FileHandle.standardInput.bytes.lines {
        let command = try JSONDecoder().decode(Command.self, from: Data(line.utf8))
        switch command.kind {
        case "start": try await run.start(command)
        case "result": try await run.resume(command)
        case "cancel":
          await run.cancel()
          return
        default: throw BridgeError("Unknown command: \(command.kind)")
        }
      }
    } catch {
      await run.fail(error)
      return
    }
    await run.cancel()
  }
}
