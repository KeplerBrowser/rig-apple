//! Apple Foundation Models provider for Rig 0.42.
//!
//! Use [`CompletionModel::default`] to replay Rig history on each independent call.
//! Create a [`Session`] to keep native callbacks alive for an agent run. Model clones share that session;
//! create another session for another conversation. Use [`Session::run`] or
//! [`Session::scope`] to cancel native work when the agent future or stream drops,
//! including while Rig executes a tool.

#[cfg(all(test, target_os = "macos"))]
mod handoff;
mod native;

use futures::{stream, StreamExt};
pub use native::{availability, Availability};
use rig_core::{
    client::{completion::CompletionClient, ProviderClient, ProviderClientError},
    completion::{
        CompletionError, CompletionModel as RigCompletionModel, CompletionRequest,
        CompletionResponse, FinishReason, Usage,
    },
    message::{AssistantContent, Message, ToolResultContent, UserContent},
    streaming::{
        RawStreamingChoice, RawStreamingToolCall, StreamFinal, StreamingCompletionResponse,
    },
};
use serde_json::{json, Value};
use std::{future::IntoFuture, sync::Arc};
use tokio::sync::{mpsc, watch, Mutex, OwnedMutexGuard};

const PROVIDER: &str = "apple";

/// Apple's default on-device language model. Its version is managed by macOS.
pub const SYSTEM: &str = "system";

/// Reusable in-process client. Each [`Client::session`] starts an isolated native session.
#[derive(Clone, Debug)]
pub struct Client;

impl Client {
    /// Use the system model, without a helper executable or credentials.
    pub fn new() -> Result<Self, ProviderClientError> {
        if cfg!(target_os = "macos") {
            Ok(Self)
        } else {
            Err(ProviderClientError::InvalidConfiguration(
                "Apple Foundation Models requires macOS 26 or later",
            ))
        }
    }

    /// Start one native session and check system-model availability.
    pub async fn session(&self) -> Result<Session, CompletionError> {
        Ok(Session(Shared::new(false)?))
    }
}

impl ProviderClient for Client {
    type Input = ();
    type Error = ProviderClientError;

    fn from_env() -> Result<Self, Self::Error> {
        Self::new()
    }
    fn from_val(_: ()) -> Result<Self, Self::Error> {
        Self::new()
    }
}

impl CompletionClient for Client {
    type CompletionModel = CompletionModel;
    fn completion_model(&self, model: impl Into<String>) -> CompletionModel {
        CompletionModel(None, model.into())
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
    /// Whether the generation acknowledged cooperative cancellation.
    pub cancelled: bool,
    /// Native generation error reported during cancellation, when available.
    pub generation_error: Option<String>,
    /// Whether the native run has settled, including pending callbacks.
    pub settled: bool,
}

struct Shared {
    run: native::Run,
    state: Arc<Mutex<State>>,
    status: watch::Receiver<NativeStatus>,
}

struct State {
    events: mpsc::UnboundedReceiver<Value>,
    pending: Option<(String, String)>,
    tools: Vec<String>,
}

impl State {
    fn content(&mut self, event: &Value) -> Result<RawStreamingChoice, CompletionError> {
        if event["kind"] == "delta" {
            return Ok(RawStreamingChoice::Message(
                field(event, "text")?.to_owned(),
            ));
        }
        let id = field(event, "id")?.to_owned();
        let name = field(event, "name")?.to_owned();
        let arguments: Value = serde_json::from_str(field(event, "arguments")?)?;
        if id.is_empty() || !arguments.is_object() || !self.tools.contains(&name) {
            return Err(CompletionError::ResponseError(
                "Invalid Apple tool call".into(),
            ));
        }
        let call = RawStreamingToolCall::new(id.clone(), name.clone(), arguments);
        self.pending = Some((id, name));

        Ok(RawStreamingChoice::ToolCall(call))
    }
}

/// Owns cancellation for one native generation across all Rig tool rounds.
pub struct Session(Arc<Shared>);

/// Rig's completion model. By default each call uses the supplied history in a fresh native run.
/// A model from a [`Session`] instead resumes pending callbacks on the same run.
#[derive(Clone)]
pub struct CompletionModel(Option<Arc<Shared>>, String);

impl Default for CompletionModel {
    fn default() -> Self {
        Self(None, SYSTEM.into())
    }
}

impl Shared {
    /// Own the in-process Apple model for one run. Only unit tests request scripted generation.
    fn new(scripted: bool) -> Result<Arc<Self>, CompletionError> {
        let (sender, events) = mpsc::unbounded_channel();
        let (status_tx, status) = watch::channel(NativeStatus::default());
        let run = native::Run::new(sender, status_tx, scripted)?;
        Ok(Arc::new(Self {
            run,
            state: Arc::new(Mutex::new(State {
                events,
                pending: None,
                tools: Vec::new(),
            })),
            status,
        }))
    }
}

impl Session {
    /// Access the system model for low-level completion requests.
    pub fn model(&self) -> CompletionModel {
        self.completion_model(SYSTEM)
    }

    /// Observe generation progress and shutdown, including pending native callbacks.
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

    /// Request cooperative native cancellation and wait until all callbacks settle.
    pub async fn cancel(&self) -> NativeStatus {
        self.0.run.cancel();
        let mut status = self.status();
        let _ = status.wait_for(|status| status.settled).await;
        let result = status.borrow().clone();
        result
    }
}

impl CompletionClient for Session {
    type CompletionModel = CompletionModel;

    fn completion_model(&self, model: impl Into<String>) -> Self::CompletionModel {
        CompletionModel(Some(self.0.clone()), model.into())
    }
}

impl Drop for Session {
    fn drop(&mut self) {
        self.0.run.cancel();
    }
}

// Holding the lock across one Rig response prevents a second caller from stealing its events.
struct Turn {
    shared: Arc<Shared>,
    state: OwnedMutexGuard<State>,
    terminal: Option<StreamFinal>,
    cancel_on_drop: bool,
}

impl Drop for Turn {
    fn drop(&mut self) {
        if self.cancel_on_drop {
            self.shared.run.cancel();
        }
    }
}

impl RigCompletionModel for CompletionModel {
    async fn completion(
        &self,
        request: CompletionRequest,
    ) -> Result<CompletionResponse, CompletionError> {
        let mut response = self.stream(request).await?;
        while let Some(item) = response.next().await {
            item?;
        }
        Ok(response.into())
    }

    async fn stream(
        &self,
        request: CompletionRequest,
    ) -> Result<StreamingCompletionResponse, CompletionError> {
        let shared = match &self.0 {
            Some(shared) => shared.clone(),
            None => Shared::new(false)?,
        };
        let state = shared.state.clone().try_lock_owned().map_err(|_| {
            error("one active request per session; create a session per conversation")
        })?;
        let mut turn = Turn {
            shared,
            state,
            terminal: None,
            cancel_on_drop: true,
        };
        if turn.shared.status.borrow().settled {
            return Err(error("this session has completed; create a new session"));
        }
        if self.1 != SYSTEM {
            return Err(error(format!("unsupported model: {}; use SYSTEM", self.1)));
        }
        request.validate_message_content()?;
        let command = match &turn.state.pending {
            None => {
                turn.state.tools = request.tools.iter().map(|tool| tool.name.clone()).collect();
                start_command(&request)?
            }
            Some((id, name)) => {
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
                let output = tool_output(&result.content)?;
                json!({"kind": "result", "id": id, "output": output})
            }
        };
        turn.shared.run.send(&command)?;
        let scoped = self.0.is_some();
        let events = stream::try_unfold(Some(turn), move |turn| async move {
            let Some(mut turn) = turn else {
                return Ok(None);
            };
            if let Some(terminal) = turn.terminal.take() {
                return Ok(Some((RawStreamingChoice::FinalResponse(terminal), None)));
            }
            while let Some(event) = turn.state.events.recv().await {
                if turn.shared.status.borrow().cancelled {
                    return Err(error("Apple run cancelled"));
                }
                match event["kind"].as_str() {
                    Some("delta" | "tool") => {
                        let choice = turn.state.content(&event)?;
                        if matches!(choice, RawStreamingChoice::ToolCall(_)) {
                            // Only an explicit session carries the callback across Rig calls. A reusable
                            // model gets the actual result in the next request's transcript.
                            turn.cancel_on_drop = !scoped;
                            turn.terminal = Some(
                                StreamFinal::new(PROVIDER, Usage::new())
                                    .with_finish_reason(FinishReason::ToolCalls),
                            );
                        }
                        return Ok(Some((choice, Some(turn))));
                    }
                    Some("done" | "refusal") => {
                        turn.cancel_on_drop = false;
                        let reason = if event["kind"] == "refusal" {
                            FinishReason::ContentFilter
                        } else {
                            FinishReason::Stop
                        };
                        let input_tokens = event["input_tokens"].as_u64().unwrap_or_default();
                        let output_tokens = event["output_tokens"].as_u64().unwrap_or_default();
                        let usage = Usage {
                            input_tokens,
                            output_tokens,
                            total_tokens: input_tokens + output_tokens,
                            ..Usage::new()
                        };
                        let mut terminal =
                            StreamFinal::new(PROVIDER, usage).with_finish_reason(reason);
                        terminal.raw = event;
                        return Ok(Some((RawStreamingChoice::FinalResponse(terminal), None)));
                    }
                    Some("error") => return Err(error(field(&event, "message")?)),
                    Some("cancelled") => return Err(error("Apple run cancelled")),
                    Some("generating" | "resumed") => continue,
                    _ => return Err(error("unexpected native event")),
                }
            }
            Err(error(
                "native generation ended before completing the response",
            ))
        });
        Ok(StreamingCompletionResponse::stream(
            PROVIDER,
            Box::pin(events),
        ))
    }
}

fn tool_output(content: &[ToolResultContent]) -> Result<String, CompletionError> {
    content
        .iter()
        .map(|content| match content {
            ToolResultContent::Text(text) => Ok(text.text.clone()),
            ToolResultContent::Json { value } => Ok(value.to_string()),
            _ => Err(error("only text and JSON tool results are supported")),
        })
        .collect::<Result<Vec<_>, _>>()
        .map(|parts| parts.join("\n"))
}

fn start_command(request: &CompletionRequest) -> Result<Value, CompletionError> {
    if request.output_schema.is_some() && !request.tools.is_empty() {
        return Err(error("structured output and tools cannot be combined"));
    }
    if request.tool_choice.is_some()
        || request.additional_params.is_some()
        || !request.documents.is_empty()
        || request.temperature.is_some()
        || request.model.is_some()
    {
        return Err(error("tool choice, documents, temperature, model overrides and additional parameters are unsupported"));
    }
    let unsupported =
        || CompletionError::RequestError("Apple Intelligence needs a text conversation.".into());
    let mut instructions = request
        .preamble
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>();
    let mut messages = Vec::new();
    for message in &request.chat_history {
        match message {
            Message::System { content } => instructions.push(content),
            Message::User { content } => {
                for part in content {
                    match part {
                        UserContent::Text(text) => {
                            messages.push(json!({"role":"user", "content":text.text}));
                        }
                        UserContent::ToolResult(result) => {
                            let content = tool_output(&result.content)?;
                            messages.push(json!({"role":"tool", "id":result.wire_call_id(), "name":result.name, "content":content}));
                        }
                        _ => return Err(unsupported()),
                    }
                }
            }
            Message::Assistant { content, .. } => {
                for part in content {
                    match part {
                        AssistantContent::Text(text) => {
                            messages.push(json!({"role":"assistant", "content":text.text}));
                        }
                        AssistantContent::ToolCall(call) => {
                            messages.push(json!({"role":"call", "id":call.wire_call_id(), "name":call.function.name, "content":call.function.arguments.to_string()}));
                        }
                        AssistantContent::Reasoning(_) => continue,
                        AssistantContent::Image(_) => return Err(unsupported()),
                    }
                }
            }
        }
    }
    Ok(
        json!({"kind":"start", "instructions":instructions.join("\n"), "messages":messages, "tools":request.tools,
          "maxTokens":request.max_tokens, "schema":request.output_schema}),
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

#[cfg(test)]
mod tests {
    use super::*;
    use rig_core::completion::CompletionRequestBuilder;

    #[test]
    fn only_structured_calls_to_offered_tools_reach_rig() {
        let mut state = State {
            events: mpsc::unbounded_channel().1,
            pending: None,
            tools: vec!["lookup".into()],
        };
        let call = |name: &str, arguments: &str| json!({"kind":"tool", "name":name,"id":"native-1","arguments":arguments});
        let text = json!({"kind":"delta", "text":call("lookup","{}").to_string()});

        assert!(matches!(
            state.content(&text).unwrap(),
            RawStreamingChoice::Message(_)
        ));
        assert!(state.content(&call("unknown", "{}")).is_err());
        assert!(state.content(&call("lookup", "[]")).is_err());
        assert!(state.pending.is_none());
        assert!(matches!(
            state.content(&call("lookup", "{}")).unwrap(),
            RawStreamingChoice::ToolCall(_)
        ));
        assert_eq!(state.pending, Some(("native-1".into(), "lookup".into())));
    }

    #[test]
    fn a_tool_receipt_stays_separate_from_instructions_and_private_reasoning() {
        // Arrange
        let result = UserContent::tool_result(
            "call-1",
            "lookup",
            vec![ToolResultContent::json(json!({"items":[]}))],
        );
        let request = CompletionRequestBuilder::new(
            CompletionModel::default(),
            Message::User {
                content: vec![result],
            },
        )
        .preamble("Answer with evidence.".into())
        .message(Message::user("Which items?"))
        .message(Message::Assistant {
            id: None,
            content: vec![
                AssistantContent::reasoning("private"),
                AssistantContent::tool_call("call-1", "lookup", json!({})),
            ],
        })
        .build();

        // Act
        let input = start_command(&request).unwrap();

        // Assert
        assert_eq!(input["instructions"], "Answer with evidence.");
        assert_eq!(input["messages"][0]["role"], "user");
        assert_eq!(
            input["messages"][1],
            json!({"role":"call", "id":"call-1", "name":"lookup", "content":"{}"})
        );
        assert_eq!(
            input["messages"][2],
            json!({"role":"tool", "id":"call-1", "name":"lookup", "content":r#"{"items":[]}"#})
        );
        assert!(!input.to_string().contains("private"));
    }
}
