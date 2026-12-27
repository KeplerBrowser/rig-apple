import Foundation

#if canImport(FoundationModels)
  import FoundationModels
#endif

@_cdecl("rig_apple_availability")
public func availability() -> Int32 {
  #if canImport(FoundationModels)
    if #available(macOS 26, *) {
      let model = SystemLanguageModel.default
      switch model.availability {
      case .available:
        #if compiler(>=6.3)
          if #available(macOS 26.4, *), model.contextSize == 0 { return 2 }
        #endif
        return 0
      case .unavailable(.appleIntelligenceNotEnabled): return 1
      case .unavailable(.modelNotReady): return 2
      case .unavailable(.deviceNotEligible): return 3
      @unknown default: return 4
      }
    }
  #endif
  return 3
}

public typealias Emit = @Sendable @convention(c) (UInt, UnsafeRawPointer?, Int) -> Void

/// The last reference releases the Rust sender, including after cancellation.
private final class Sink: Sendable {
  let context: UInt
  let callback: Emit

  init(_ context: UInt, _ callback: @escaping Emit) {
    self.context = context
    self.callback = callback
  }

  deinit { callback(context, nil, 0) }

  func send(_ event: [String: Any]) {
    // All events consist of JSON literals, strings and integer counters.
    let bytes = try! JSONSerialization.data(withJSONObject: event)
    bytes.withUnsafeBytes { callback(context, $0.baseAddress, $0.count) }
  }
}

@_cdecl("rig_apple_create")
public func create(_ context: UInt, emit: @escaping Emit, scripted: Bool) -> UInt {
  let sink = Sink(context, emit)
  #if canImport(FoundationModels)
    if #available(macOS 26, *) {
      let run = Run(scripted: scripted, sink: sink)
      return UInt(bitPattern: Unmanaged.passRetained(run).toOpaque())
    }
  #endif
  return 0
}

@_cdecl("rig_apple_send")
public func send(_ handle: UInt, bytes: UnsafeRawPointer, count: Int) {
  #if canImport(FoundationModels)
    if #available(macOS 26, *) {
      let run = Unmanaged<Run>.fromOpaque(UnsafeRawPointer(bitPattern: handle)!)
        .takeUnretainedValue()
      let data = Data(bytes: bytes, count: count)
      Task { await run.receive(data) }
    }
  #endif
}

@_cdecl("rig_apple_cancel")
public func cancel(_ handle: UInt) {
  #if canImport(FoundationModels)
    if #available(macOS 26, *) {
      let run = Unmanaged<Run>.fromOpaque(UnsafeRawPointer(bitPattern: handle)!)
        .takeUnretainedValue()
      Task { await run.cancel() }
    }
  #endif
}

@_cdecl("rig_apple_release")
public func release(_ handle: UInt) {
  #if canImport(FoundationModels)
    if #available(macOS 26, *) {
      Unmanaged<Run>.fromOpaque(UnsafeRawPointer(bitPattern: handle)!).release()
    }
  #endif
}

#if canImport(FoundationModels)
  @available(macOS 26, *)
  private func failure(_ error: Error) -> String {
    if let error = error as? BridgeError { return error.description }
    #if compiler(>=6.4)
      if #available(macOS 27, *), let error = error as? LanguageModelError,
        case .contextSizeExceeded = error
      {
        return "context_length_exceeded"
      }
    #endif
    if let error = error as? LanguageModelSession.GenerationError,
      case .exceededContextWindowSize = error
    {
      return "context_length_exceeded"
    }
    return "Apple Intelligence could not complete this request."
  }

  @available(macOS 26, *)
  private func isRefusal(_ error: Error) -> Bool {
    #if compiler(>=6.4)
      if #available(macOS 27, *), let error = error as? LanguageModelError, case .refusal = error {
        return true
      }
    #endif
    if let error = error as? LanguageModelSession.GenerationError, case .refusal = error {
      return true
    }
    return false
  }

  @available(macOS 26, *)
  private func generationOptions(limit: Int? = nil) -> GenerationOptions {
    #if compiler(>=6.4)
      return GenerationOptions(samplingMode: .greedy, maximumResponseTokens: limit)
    #else
      return GenerationOptions(sampling: .greedy, maximumResponseTokens: limit)
    #endif
  }

  struct BridgeError: Error, CustomStringConvertible {
    let description: String
    init(_ description: String) { self.description = description }
  }

  /// Translate the supported JSON Schema subset through Apple's public builders.
  /// Unsupported constraints fail explicitly instead of being lost during decoding.
  @available(macOS 26, *)
  struct Schema: Decodable, Sendable {
    let type: String
    let nullable: Bool
    let description: String?
    let value: DynamicGenerationSchema

    private struct Key: CodingKey {
      let stringValue: String
      var intValue: Int? { nil }
      init?(stringValue: String) { self.stringValue = stringValue }
      init?(intValue: Int) { return nil }
    }

    private enum CodingKeys: String, CodingKey, CaseIterable {
      case type, title, description, properties, required, items, additionalProperties, anyOf,
        minimum, maximum
      case choices = "enum"
      case defaultValue = "default"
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
      description = try fields.decodeIfPresent(String.self, forKey: .description)
      let name =
        try fields.decodeIfPresent(String.self, forKey: .title)
        ?? decoder.codingPath.map(\.stringValue).joined(separator: "_")
      if fields.contains(.anyOf) {
        var variants = try fields.nestedUnkeyedContainer(forKey: .anyOf)
        var choices = [DynamicGenerationSchema]()
        var hasNull = false
        while !variants.isAtEnd {
          let variant = try variants.superDecoder()
          let kind = try variant.container(keyedBy: CodingKeys.self)
          if try kind.decodeIfPresent(String.self, forKey: .type) == "null" {
            hasNull = true
          } else {
            choices.append(try Schema(from: variant).value)
          }
        }
        guard !choices.isEmpty else { throw BridgeError("Expected a non-null alternative") }
        type = "anyOf"
        nullable = hasNull
        value = choices.count == 1 ? choices[0] : .init(name: name, anyOf: choices)
        return
      }
      if let kind = try? fields.decode(String.self, forKey: .type) {
        type = kind
        nullable = false
      } else {
        let kinds = try fields.decode([String].self, forKey: .type)
        guard kinds.count == 2, kinds.contains("null"),
          let kind = kinds.first(where: { $0 != "null" })
        else { throw BridgeError("Expected a type or a nullable type") }
        type = kind
        nullable = true
      }
      if fields.contains(.minimum) || fields.contains(.maximum) {
        guard type == "number",
          let minimum = try fields.decodeIfPresent(Double.self, forKey: .minimum),
          let maximum = try fields.decodeIfPresent(Double.self, forKey: .maximum),
          minimum <= maximum
        else { throw BridgeError("Expected a bounded number") }
        value = .init(type: Double.self, guides: [.range(minimum...maximum)])
        return
      }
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
        let properties =
          try fields.decodeIfPresent([String: Schema].self, forKey: .properties) ?? [:]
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
              isOptional: !required.contains(key) || property.nullable)
          })
      case "array":
        value = DynamicGenerationSchema(
          arrayOf: try fields.decode(Schema.self, forKey: .items).value)
      case "string": value = DynamicGenerationSchema(type: String.self)
      case "integer": value = DynamicGenerationSchema(type: Int.self)
      case "number": value = DynamicGenerationSchema(type: Double.self)
      case "boolean": value = DynamicGenerationSchema(type: Bool.self)
      default: throw BridgeError("Unsupported JSON Schema type: \(type)")
      }
    }
  }

  @available(macOS 26, *)
  struct Message: Decodable, Sendable {
    enum Role: String, Decodable { case user, assistant, call, tool }
    let role: Role
    let content: String
    let id: String?
    let name: String?

    func entry() throws -> Transcript.Entry {
      let segments: [Transcript.Segment] = [.text(.init(content: content))]
      switch role {
      case .user: return .prompt(.init(segments: segments))
      case .assistant: return .response(.init(assetIDs: [], segments: segments))
      case .call:
        guard let id, let name else { throw BridgeError("Missing tool identity") }
        let call = try Transcript.ToolCall(
          id: id, toolName: name, arguments: GeneratedContent(json: content))
        return .toolCalls(.init([call]))
      case .tool:
        guard let id, let name else { throw BridgeError("Missing tool identity") }
        return .toolOutput(.init(id: id, toolName: name, segments: segments))
      }
    }
  }

  @available(macOS 26, *)
  struct Definition: Decodable, Sendable {
    let name: String
    let description: String
    let parameters: Schema
  }

  @available(macOS 26, *)
  struct Command: Decodable, Sendable {
    let kind: String
    let messages: [Message]?
    let schema: Schema?
    let instructions: String?
    let tools: [Definition]?
    let maxTokens: Int?
    let id: String?
    let output: String?
  }

  /// An actual Apple Tool with its own name and schema; only Rig executes its body.
  @available(macOS 26, *)
  private struct RoutedTool: Tool {
    typealias Arguments = GeneratedContent
    let name: String
    let description: String
    let parameters: GenerationSchema
    let run: Run

    func call(arguments: GeneratedContent) async throws -> String {
      try await run.invoke(name: name, arguments: arguments.jsonString)
    }
  }

  /// One run owns one session, generation task and set of tool continuations.
  /// The actor serializes every callback into Rust.
  @available(macOS 26, *)
  private actor Run {
    private let sink: Sink
    private var inputTokens = 0
    private var outputTokens = 0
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

    init(scripted: Bool, sink: Sink) {
      self.scripted = scripted
      self.sink = sink
    }

    func receive(_ data: Data) async {
      guard !finished else { return }
      do {
        let command = try JSONDecoder().decode(Command.self, from: data)
        switch command.kind {
        case "start": try start(command)
        case "result": try resume(command)
        default: throw BridgeError("Unknown command")
        }
      } catch { await finish(.failure(error)) }
    }

    func start(_ command: Command) throws {
      guard generation == nil, !cancelled, var messages = command.messages,
        let last = messages.last, last.role == .user || last.role == .tool
      else {
        throw BridgeError("Expected one start command with a prompt per run")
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
      let prompt =
        last.role == .tool
        ? "Continue the user's request using the tool result above." : messages.removeLast().content
      generation = Task {
        do {
          try Task.checkCancellation()
          if scripted {
            let text = try await fixture(prompt, tools: tools)
            sink.send(["kind": "delta", "text": text])
          } else {
            try await generate(command, prompt: prompt, history: messages, tools: tools)
          }
          await finish(.success(()))
        } catch { await finish(.failure(error)) }
      }
    }

    private func generate(
      _ command: Command, prompt: String, history: [Message], tools: [RoutedTool]
    ) async throws {
      let definitions = tools.map {
        Transcript.ToolDefinition(
          name: $0.name, description: $0.description, parameters: $0.parameters)
      }
      let system = Transcript.Entry.instructions(
        .init(
          segments: [.text(.init(content: command.instructions ?? ""))],
          toolDefinitions: definitions))
      let entries = try [system] + history.map { try $0.entry() }
      let session = LanguageModelSession(
        model: SystemLanguageModel.default, tools: tools, transcript: Transcript(entries: entries))
      let options = generationOptions(limit: command.maxTokens)
      sink.send(["kind": "generating"])
      if let schema = command.schema {
        let output = try GenerationSchema(root: schema.value, dependencies: [])
        let result = try await session.respond(to: prompt, schema: output, options: options)
        guard result.content.isComplete else { throw BridgeError("Incomplete structured response") }
        sink.send(["kind": "delta", "text": result.content.jsonString])
        return
      }
      var previous = ""
      for try await snapshot in session.streamResponse(to: prompt, options: options) {
        let text = snapshot.content
        guard text.utf8.starts(with: previous.utf8) else {
          throw BridgeError("Non-incremental response")
        }
        let delta = String(decoding: text.utf8.dropFirst(previous.utf8.count), as: UTF8.self)
        previous = text
        if !delta.isEmpty { sink.send(["kind": "delta", "text": delta]) }
        #if compiler(>=6.4)
          if #available(macOS 27, *) {
            inputTokens = snapshot.usage.input.totalTokenCount
            outputTokens = snapshot.usage.output.totalTokenCount
          }
        #endif
      }
      guard !previous.trimmingCharacters(in: .whitespacesAndNewlines).isEmpty else {
        throw BridgeError("Empty response")
      }
    }

    private func fixture(_ prompt: String, tools: [RoutedTool]) async throws -> String {
      if prompt == "wait" {
        sink.send(["kind": "generating"])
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
          sink.send(["kind": "tool", "id": id, "name": name, "arguments": arguments])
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
      sink.send(["kind": "resumed", "id": id, "pending": pending.count, "resumed": resumed])
      continuation.resume(returning: output)
    }

    private func releasePending() {
      let waiting = pending.values
      pending.removeAll()
      for continuation in waiting { continuation.resume(throwing: CancellationError()) }
    }

    func cancel() async {
      guard !finished, !cancelled else { return }
      cancelled = true
      generation?.cancel()
      releasePending()
      if let generation {
        await generation.value
      } else {
        await finish(.failure(CancellationError()))
      }
    }

    private func finish(_ result: Result<Void, any Error>) async {
      guard !finished else { return }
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
          event["generation_error"] = String(describing: type(of: error))
        }
        sink.send(event)
      } else {
        switch result {
        case .success:
          sink.send([
            "kind": "done", "input_tokens": inputTokens, "output_tokens": outputTokens,
            "pending": pending.count, "resumed": resumed,
          ])
        case .failure(let error) where isRefusal(error): sink.send(["kind": "refusal"])
        case .failure(let error): sink.send(["kind": "error", "message": failure(error)])
        }
      }
      generation = nil
    }
  }

#endif
