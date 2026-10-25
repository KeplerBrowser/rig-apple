# rig-apple

Apple Foundation Models provider for [Rig](https://rig.rs). Run Apple's on-device
language model from Rust, with tools executed by Rig.

The crate implements Rig 0.42's public provider traits. A small Swift helper uses
Apple's Foundation Models framework and communicates over process pipes. Each
session has its own helper and tool callbacks. No Rig fork or third-party Apple
binding is required.

This is an experimental release: a session handles one user prompt and its tool
calls. Replaying a saved conversation and token-by-token streaming are not yet
supported.

## Requirements

- Apple silicon Mac running macOS 26 or later.
- Apple Intelligence enabled, with the system model available.
- Xcode 26 or later selected as the active developer directory, and a current Rust toolchain.

Cargo compiles the Swift helper automatically. No API key is needed.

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

`Client` holds reusable helper configuration. Each `session()` creates an isolated
native session. `Session` implements Rig's `CompletionClient`, so its `agent()`
method comes from Rig's `AgentClientExt`. Its model implements `CompletionModel`.
Use `SYSTEM` to select Apple's default on-device model.

The [tool example](examples/tools.rs) registers an ordinary Rig `Tool`:

```sh
cargo run --example basic
cargo run --example tools
```

## Sessions and cancellation

Create a fresh session for each agent run. Model clones share the same session
and must not be reused for another conversation.

`session.run(agent.prompt(...))` keeps the session alive through tool execution.
Dropping that future cancels native generation and releases waiting callbacks.
For Rig's streaming API, wrap the whole stream in `session.scope(stream)` and
consume it normally. Text arrives as a complete response; tool calls arrive at
each handoff.

You can also retain the session and call `session.cancel().await` explicitly.
`session.status()` reports helper shutdown and pending callbacks. Cancellation
allows two seconds for cooperative shutdown before killing the helper. It cannot
undo side effects from a tool that has already executed.

## Tool support

Apple calls a native tool whose callback waits for Rust. The provider returns a
normal Rig tool call, Rig executes the tool, and the next completion delivers its
result to the waiting callback. The callback ID is unique to its session and can
be resumed once. A new model-requested call is a separate invocation, even if its
arguments match an earlier call. There is no recovery across process restarts.

Schemas support objects, arrays, strings, integers, numbers, booleans and string
enums, including nested objects and optional properties. Objects are closed:
omitting `additionalProperties` is treated as `false`; explicit `true` is rejected.
References, schema combinators and additional validation constraints are rejected
before generation. Tool results can contain text or JSON.

Native callbacks may overlap; the provider passes them to Rig one at a time.
Rig's turn limit counts these handoffs. Structured output, forced tool selection,
multimodal input, document attachments and custom generation parameters are not
supported. Generation uses temperature zero and accepts Rig's `max_tokens`.
Token usage is not reported by the helper.

## Shipping an app

`BUNDLED_HELPER` is the helper's path on the build machine. Copy that executable
into your application bundle, then use `Client::with_helper(installed_path)`.
`RIG_APPLE_HELPER` can also select an installed executable. Sign and package the
helper with your app; this repository does not provide an app packaging pipeline.

## Development

See [CONTRIBUTING.md](CONTRIBUTING.md) for deterministic and live model tests.

## License

[MIT](LICENSE). This is a community provider, unaffiliated with Apple or the Rig project.
