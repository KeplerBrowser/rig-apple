//! Apple Foundation Models provider for Rig 0.42.
//!
//! Create a [`Session`] for each agent run. Model clones share that session;
//! create another session for another conversation. Use [`Session::run`] or
//! [`Session::scope`] to cancel native work when the agent future or stream drops,
//! including while Rig executes a tool.

use std::{future::IntoFuture, path::PathBuf, process::Stdio, sync::Arc, time::Duration};

use futures::stream;
use rig_core::{
    client::{completion::CompletionClient, ProviderClient, ProviderClientError},
    completion::{
        CompletionError, CompletionModel as RigCompletionModel, CompletionRequest,
        CompletionResponse, FinishReason, Usage,
    },
    message::{AssistantContent, Message, ToolCall, ToolFunction, ToolResultContent, UserContent},
    streaming::{
        RawStreamingChoice, RawStreamingToolCall, StreamFinal, StreamingCompletionResponse,
    },
};
use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    sync::{mpsc, watch, Mutex},
};

const PROVIDER: &str = "apple";

/// Apple's default on-device language model. Its version is managed by macOS.
pub const SYSTEM: &str = "system";

/// Helper compiled by Cargo. This build-machine path is for development; packaged
/// applications must copy the executable and pass its installed path to [`Client::with_helper`].
#[cfg(target_os = "macos")]
pub const BUNDLED_HELPER: &str = env!("RIG_APPLE_BUILT_HELPER");

/// Reusable helper configuration. Each [`Client::session`] starts an isolated native session.
#[derive(Clone, Debug)]
pub struct Client {
    helper: PathBuf,
}

impl Client {
    /// Use `RIG_APPLE_HELPER` if set, otherwise the helper compiled by Cargo.
    pub fn new() -> Result<Self, ProviderClientError> {
        if let Some(helper) = std::env::var_os("RIG_APPLE_HELPER") {
            return Ok(Self::with_helper(helper));
        }
        #[cfg(target_os = "macos")]
        {
            Ok(Self::with_helper(BUNDLED_HELPER))
        }
        #[cfg(not(target_os = "macos"))]
        {
            Err(ProviderClientError::InvalidConfiguration(
                "Apple Foundation Models requires macOS 26 or later",
            ))
        }
    }

    /// Configure an installed helper, for example one copied into an application bundle.
    pub fn with_helper(path: impl Into<PathBuf>) -> Self {
        Self {
            helper: path.into(),
        }
    }

    /// Start one native session and check system-model availability.
    pub async fn session(&self) -> Result<Session, CompletionError> {
        Session::spawn(Command::new(&self.helper)).await
    }
}

impl ProviderClient for Client {
    type Input = PathBuf;
    type Error = ProviderClientError;

    fn from_env() -> Result<Self, Self::Error> {
        Self::new()
    }
    fn from_val(input: Self::Input) -> Result<Self, Self::Error> {
        Ok(Self::with_helper(input))
    }
}

/// Observable native lifecycle, including evidence that pending callbacks settled.
#[derive(Clone, Debug, Default)]
pub struct NativeStatus {
    /// Whether native generation has started; remains true after shutdown.
    pub generating: bool,
    /// Number of native callbacks received by this session.
    pub tool_calls: usize,
    /// Number of callbacks resumed with a Rust tool result.
    pub resumed: usize,
    /// Last reported count of callbacks waiting for a result.
    pub pending: usize,
    /// Whether the helper acknowledged cooperative cancellation.
    pub cancelled: bool,
    /// Native generation error reported during cancellation, when available.
    pub generation_error: Option<String>,
    /// Whether the helper exceeded the cancellation grace period and was killed.
    pub forced: bool,
    /// Whether the helper process has exited and been reaped.
    pub exited: bool,
}

struct Shared {
    commands: mpsc::UnboundedSender<Value>,
    state: Mutex<State>,
    status: watch::Receiver<NativeStatus>,
}

struct State {
    events: mpsc::UnboundedReceiver<Value>,
    phase: Phase,
}

enum Phase {
    New,
    Waiting { id: String, name: String },
    Done,
}

/// Owns cancellation for one native generation across all Rig tool rounds.
pub struct Session(Arc<Shared>);

/// Rig's completion model, scoped to its [`Session`] owner.
#[derive(Clone)]
pub struct CompletionModel(Arc<Shared>, String);

impl Session {
    /// Spawn the separately compiled macOS helper. The command is injectable for packaging and tests.
    pub async fn spawn(mut command: Command) -> Result<Self, CompletionError> {
        let mut child = command
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .kill_on_drop(true)
            .spawn()
            .map_err(error)?;
        let mut input = child.stdin.take().expect("piped stdin");
        let mut lines = BufReader::new(child.stdout.take().expect("piped stdout")).lines();
        let (commands, mut incoming) = mpsc::unbounded_channel::<Value>();
        let (events, output) = mpsc::unbounded_channel();
        let (status_tx, status) = watch::channel(NativeStatus::default());
        tokio::spawn(async move {
            let mut cancelling = false;
            let mut commands_open = true;
            let deadline = tokio::time::sleep(Duration::from_secs(2));
            tokio::pin!(deadline);
            let outcome: Result<(), String> = async {
                loop {
                    tokio::select! {
                        command = incoming.recv(), if commands_open => {
                            commands_open = command.is_some();
                            let command = command.unwrap_or_else(|| json!({"kind": "cancel"}));
                            if command["kind"] == "cancel" {
                                if cancelling { continue; }
                                cancelling = true;
                                deadline.as_mut().reset(tokio::time::Instant::now() + Duration::from_secs(2));
                            }
                            let mut data = serde_json::to_vec(&command).map_err(|e| e.to_string())?;
                            data.push(b'\n');
                            input.write_all(&data).await.map_err(|e| e.to_string())?;
                        }
                        line = lines.next_line() => {
                            let Some(line) = line.map_err(|e| e.to_string())? else { break; };
                            let event: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
                            status_tx.send_modify(|status| {
                                match event["kind"].as_str() {
                                    Some("generating") => status.generating = true,
                                    Some("tool") => { status.tool_calls += 1; status.pending += 1; }
                                    Some("cancelled") => {
                                        status.cancelled = true;
                                        status.generation_error = event["generation_error"].as_str().map(str::to_owned);
                                    }
                                    _ => {}
                                }
                                if let Some(n) = event["pending"].as_u64() { status.pending = n as usize; }
                                if let Some(n) = event["resumed"].as_u64() { status.resumed = n as usize; }
                            });
                            let _ = events.send(event);
                        }
                        _ = &mut deadline, if cancelling => {
                            status_tx.send_modify(|status| status.forced = true);
                            child.start_kill().map_err(|e| e.to_string())?;
                            break;
                        }
                    }
                }
                Ok(())
            }.await;
            if let Err(message) = outcome {
                let _ = events.send(json!({"kind": "error", "message": message}));
                let _ = child.start_kill();
            }
            let _ = child.wait().await;
            status_tx.send_modify(|status| status.exited = true);
        });
        let run = Self(Arc::new(Shared {
            commands,
            state: Mutex::new(State {
                events: output,
                phase: Phase::New,
            }),
            status,
        }));
        let ready = run
            .0
            .state
            .lock()
            .await
            .events
            .recv()
            .await
            .ok_or_else(|| error("helper exited before readiness"))?;
        if ready["kind"] != "ready" || ready["available"] != true {
            return Err(error(format!("Apple model unavailable: {ready}")));
        }
        Ok(run)
    }

    /// Access the system model for low-level completion requests.
    pub fn model(&self) -> CompletionModel {
        self.completion_model(SYSTEM)
    }

    /// Observe helper progress and shutdown, including pending native callbacks.
    pub fn status(&self) -> watch::Receiver<NativeStatus> {
        self.0.status.clone()
    }

    /// Bind this session to a complete Rig agent future, including tool execution.
    /// Dropping the returned future cancels the native generation.
    pub async fn run<F: IntoFuture>(self, future: F) -> F::Output {
        let output = future.await;
        drop(self);
        output
    }

    /// Bind the owner to the whole Rig stream, including time spent executing tools.
    /// Dropping this stream cancels the native generation at any handoff stage.
    pub fn scope<S: futures::Stream>(self, inner: S) -> impl futures::Stream<Item = S::Item> {
        stream::unfold((self, Box::pin(inner)), |(run, mut inner)| async move {
            use futures::StreamExt;
            inner.next().await.map(|item| (item, (run, inner)))
        })
    }

    /// Request cooperative native cancellation and wait until the helper exits.
    pub async fn cancel(&self) -> NativeStatus {
        let _ = self.0.commands.send(json!({"kind": "cancel"}));
        let mut status = self.status();
        let _ = status.wait_for(|status| status.exited).await;
        let result = status.borrow().clone();
        result
    }
}

impl CompletionClient for Session {
    type CompletionModel = CompletionModel;

    fn completion_model(&self, model: impl Into<String>) -> Self::CompletionModel {
        CompletionModel(self.0.clone(), model.into())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        let _ = self.0.commands.send(json!({"kind": "cancel"}));
    }
}

struct CancelOnDrop(Option<mpsc::UnboundedSender<Value>>);

impl Drop for CancelOnDrop {
    fn drop(&mut self) {
        if let Some(commands) = &self.0 {
            let _ = commands.send(json!({"kind": "cancel"}));
        }
    }
}

impl RigCompletionModel for CompletionModel {
    async fn completion(
        &self,
        request: CompletionRequest,
    ) -> Result<CompletionResponse, CompletionError> {
        let mut state = self.0.state.try_lock().map_err(|_| {
            error("one active request per session; create a session per conversation")
        })?;
        let mut cancellation = CancelOnDrop(Some(self.0.commands.clone()));
        if self.1 != SYSTEM {
            return Err(error(format!("unsupported model: {}; use SYSTEM", self.1)));
        }
        request.validate_message_content()?;
        let command = match &state.phase {
            Phase::New => start_command(&request)?,
            Phase::Waiting { id, name } => {
                let Some(Message::User { content }) = request.chat_history.last() else {
                    return Err(error("expected the pending tool result"));
                };
                let [UserContent::ToolResult(result)] = content.as_slice() else {
                    return Err(error("expected exactly one pending tool result"));
                };
                if result.call.as_str() != id || &result.name != name {
                    return Err(error(
                        "tool result belongs to a different call or conversation",
                    ));
                }
                let output = result
                    .content
                    .iter()
                    .map(|content| match content {
                        ToolResultContent::Text(text) => Ok(text.text.clone()),
                        ToolResultContent::Json { value } => Ok(value.to_string()),
                        _ => Err(error("only text and JSON tool results are supported")),
                    })
                    .collect::<Result<Vec<_>, _>>()?
                    .join("\n");
                json!({"kind": "result", "id": id, "output": output})
            }
            Phase::Done => return Err(error("this session has completed; create a new session")),
        };
        self.0.commands.send(command).map_err(error)?;
        while let Some(event) = state.events.recv().await {
            let (choice, reason) = match event["kind"].as_str() {
                Some("tool") => {
                    let id = field(&event, "id")?.to_owned();
                    let name = field(&event, "name")?.to_owned();
                    let arguments = serde_json::from_str(field(&event, "arguments")?)?;
                    let call =
                        ToolCall::from_wire(id.clone(), ToolFunction::new(name.clone(), arguments));
                    state.phase = Phase::Waiting { id, name };
                    (
                        vec![AssistantContent::ToolCall(call)],
                        FinishReason::ToolCalls,
                    )
                }
                Some("done") => {
                    state.phase = Phase::Done;
                    (
                        vec![AssistantContent::text(field(&event, "text")?)],
                        FinishReason::Stop,
                    )
                }
                Some("error") => return Err(error(field(&event, "message")?)),
                Some("cancelled") => return Err(error("Apple run cancelled")),
                Some("generating" | "resumed") => continue,
                _ => return Err(error("unexpected native helper event")),
            };
            let mut response =
                CompletionResponse::new(choice, Usage::new(), PROVIDER).with_finish_reason(reason);
            response.raw = event;
            cancellation.0 = None;
            return Ok(response);
        }
        Err(error("native helper exited before completing the response"))
    }

    async fn stream(
        &self,
        request: CompletionRequest,
    ) -> Result<StreamingCompletionResponse, CompletionError> {
        // Text is buffered; each tool handoff is a separate Rig completion.
        let response = self.completion(request).await?;
        let mut items = Vec::new();
        for content in &response.choice {
            items.push(Ok(match content {
                AssistantContent::Text(text) => RawStreamingChoice::Message(text.text.clone()),
                AssistantContent::ToolCall(call) => {
                    RawStreamingChoice::ToolCall(RawStreamingToolCall::new(
                        call.id.as_str().to_owned(),
                        call.function.name.clone(),
                        call.function.arguments.clone(),
                    ))
                }
                _ => return Err(error("unexpected native output")),
            }));
        }
        let mut terminal = StreamFinal::new(PROVIDER, response.usage)
            .with_optional_finish_reason(response.finish_reason());
        terminal.raw = response.raw;
        items.push(Ok(RawStreamingChoice::FinalResponse(terminal)));
        Ok(StreamingCompletionResponse::stream(
            PROVIDER,
            Box::pin(stream::iter(items)),
        ))
    }
}

fn start_command(request: &CompletionRequest) -> Result<Value, CompletionError> {
    if request.output_schema.is_some()
        || request.tool_choice.is_some()
        || request.additional_params.is_some()
        || !request.documents.is_empty()
        || request.temperature.is_some()
        || request.model.is_some()
    {
        return Err(error("only default text generation and native tools are supported; structured output, tool choice, documents, temperature, model overrides and additional parameters are unsupported"));
    }
    let mut instructions = Vec::new();
    if let Some(preamble) = &request.preamble {
        instructions.push(preamble.clone());
    }
    let mut prompt = None;
    for message in &request.chat_history {
        match message {
            Message::System { content } if prompt.is_none() => instructions.push(content.clone()),
            Message::User { content } if prompt.is_none() => {
                prompt = Some(content.iter().map(|part| match part {
                    UserContent::Text(text) => Ok(text.text.clone()),
                    _ => Err(error("a session must start with a text prompt")),
                }).collect::<Result<Vec<_>, _>>()?.join("\n"));
            }
            _ => return Err(error("one user turn per session is supported; persisted history replay is not implemented")),
        }
    }
    Ok(
        json!({"kind": "start", "prompt": prompt.ok_or_else(|| error("missing user prompt"))?,
        "instructions": instructions.join("\n"), "tools": request.tools, "maxTokens": request.max_tokens}),
    )
}

fn field<'a>(event: &'a Value, name: &str) -> Result<&'a str, CompletionError> {
    event[name]
        .as_str()
        .ok_or_else(|| error(format!("native event is missing {name}")))
}

fn error(error: impl std::fmt::Display) -> CompletionError {
    CompletionError::ProviderError(error.to_string())
}
