# rig-apple

Apple Foundation Models provider for [Rig](https://rig.rs). Run Apple's on-device
language model from Rust, with tools executed by Rig.

The crate implements Rig 0.42's provider traits. Cargo links a Swift bridge into
the application. It streams text from the system model, replays Rig conversation
history and uses Apple's generation guides for structured output.
A request never starts a server or selects a cloud model.

## Requirements

- A supported Mac running macOS 26 or later, with Apple Intelligence enabled and ready.
- Xcode 26 or later and a current Rust toolchain for native generation.

The Swift build and this workspace default to macOS 14. Set
`MACOSX_DEPLOYMENT_TARGET=14.0` or your higher minimum in the consuming
workspace too. Cargo does not inherit a dependency's workspace settings.
Rust's older default can leave the executable looking for Swift concurrency
at a missing runtime path. With macOS 14 as the minimum, it uses the system
Swift runtime and weak-links Foundation Models.
Check `rig_apple::availability()` off the UI thread before offering the model.
On other platforms the crate builds without Swift and reports `Availability::Unsupported`.

## Usage

The crate is available from GitHub; it has not been published to crates.io.

```toml
[dependencies]
rig-apple = { git = "https://github.com/KeplerBrowser/rig-apple" }
rig-agent = { version = "=0.42.0", default-features = false }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,no_run
use rig_agent::{client::AgentClientExt, completion::Prompt};
use rig_apple::{Client, SYSTEM};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = Client::new()?.session().await?;
    let agent = session.agent(SYSTEM).build();
    let reply = session
        .run(agent.prompt("Explain a lunar eclipse in two sentences."))
        .await?;
    println!("{reply}");
    Ok(())
}
```

Use `SYSTEM` to select Apple's default model. `Client` and `Session` both implement
Rig's `CompletionClient`. Choose how the application supplies conversation history.

- **An application that owns history** can reuse `rig_apple::CompletionModel::default()`
  across independent calls. Each call reconstructs the transcript from the
  request, including tool IDs and actual results. When Rig receives a tool call,
  the current native run ends. Supply the receipt in the next request.
- **An agent that owns a single run** can use `client.session().await?` as above.
  The native session waits for Rig to execute each tool and resumes its matching
  callback. Model clones share that run. Start a new session after it finishes.

The [tool example](examples/tools.rs) registers an ordinary Rig `Tool`.

```sh
cargo run --example basic
cargo run --example tools
```

## Streaming and cancellation

Rig's `stream()` delivers incremental text. Dropping an unfinished response
cancels generation. To cover time spent executing a Rust tool, use
`session.run(agent.prompt(...))` or wrap the complete agent stream in
`session.scope(stream)`. Dropping the owner releases pending callbacks.
`session.cancel().await` waits for cancellation to settle. `session.status()`
reports pending and resumed callbacks. Cancelling cannot undo completed effects.

## Tool and output schemas

Use Rig's `completion_request(...).output_schema(schema)` for a guided response.
The completed object arrives as JSON text. Check for `FinishReason::ContentFilter`
before reading the answer. Supply tools and an output schema in separate calls.

Schemas support closed objects, optional properties, arrays, strings, integers,
numbers, booleans, string enums and `anyOf` alternatives. Supply both `minimum`
and `maximum` to bound a number. Unsupported constraints such as `minLength`
fail before generation. Tool results can contain text or JSON. Rig's turn limit
counts each tool handoff, including overlapping native callbacks. A session
accepts each pending ID and tool name exactly once.

The provider uses greedy generation and respects `max_tokens`. Forced tool
selection, multimodal input, document attachments and custom sampling settings
are unsupported. Text streams report token usage where macOS provides it.

## Moving from 0.1

Version 0.2 links Swift directly. Remove helper packaging and signing steps,
`RIG_APPLE_HELPER`, `BUNDLED_HELPER`, `Client::with_helper` and `Session::spawn`.
Use `Client::new()` and `client.session().await?`. `ProviderClient::from_val`
takes `()`. Use `NativeStatus::settled` to observe completion. There is no
child process to kill or reap.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for deterministic and live model tests.

## License

[MIT](LICENSE). This is a community provider, unaffiliated with Apple or the Rig project.
