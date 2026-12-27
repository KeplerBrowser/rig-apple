use std::{
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::Duration,
};

use crate::{Client, NativeStatus, Session, SYSTEM};
use futures::StreamExt;
use rig_agent::{
    agent::MultiTurnStreamItem,
    client::AgentClientExt,
    completion::Prompt,
    streaming::StreamingPrompt,
    tool::{Tool, ToolContext, ToolExecutionError},
};
use rig_core::{
    completion::{CompletionModel, ToolDefinition},
    message::{AssistantContent, Message, UserContent},
};
use serde::Deserialize;
use serde_json::{json, Value};
use tokio::{
    sync::{watch, Barrier, Notify},
    time::timeout,
};

#[derive(Clone, Default)]
struct Probe {
    calls: Arc<AtomicUsize>,
    completed: Arc<AtomicUsize>,
    entered: Arc<Notify>,
    hold: Option<Arc<Notify>>,
    rendezvous: Option<Arc<Barrier>>,
    secret: &'static str,
}

#[derive(Deserialize)]
struct Arguments {
    value: String,
}

impl Tool for Probe {
    const NAME: &'static str = "record";
    type Args = Arguments;
    type Output = String;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Retrieve the private receipt for a value from an external store. The receipt contains a secret token that only this tool knows.".into()
    }
    fn parameters(&self) -> Value {
        json!({"type":"object", "properties":{"value":{"type":"string"}}, "required":["value"]})
    }
    async fn call(&self, _: &mut ToolContext, args: Arguments) -> Result<String, Self::Error> {
        let index = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.entered.notify_one();
        if let Some(barrier) = &self.rendezvous {
            barrier.wait().await;
        }
        if let Some(hold) = &self.hold {
            hold.notified().await;
        }
        self.completed.fetch_add(1, Ordering::SeqCst);
        Ok(format!("{}:{}:{index}", self.secret, args.value))
    }
}

async fn start(scripted: bool) -> Session {
    if !scripted {
        return Client::new()
            .unwrap()
            .session()
            .await
            .expect("native model available");
    }
    Session(crate::Shared::new(true).expect("scripted session available"))
}

async fn stopped(mut status: watch::Receiver<NativeStatus>) -> NativeStatus {
    timeout(
        Duration::from_secs(5),
        status.wait_for(|state| state.settled),
    )
    .await
    .expect("generation did not settle")
    .expect("supervisor remains observable");
    let result = status.borrow().clone();
    result
}

async fn stream_run(run: &Session, probe: Probe, prompt: &str) -> (String, Vec<Message>) {
    let agent = run.agent(SYSTEM).tool(probe).max_tokens(256)
        .preamble("You retrieve private receipts. You must call the record tool to obtain a receipt. Never invent receipts or secret tokens. Call the tool once for the requested value, then copy its complete output.")
        .build();
    let mut stream = agent.stream_prompt(prompt).max_turns(8).await;
    while let Some(item) = stream.next().await {
        if let MultiTurnStreamItem::FinalResponse(response) = item.expect("Rig stream succeeds") {
            return (
                response.output,
                response.messages.expect("Rig records conversation history"),
            );
        }
    }
    panic!("Rig stream ended without its final response");
}

fn call_ids(messages: &[Message]) -> Vec<String> {
    messages
        .iter()
        .flat_map(|message| match message {
            Message::Assistant { content, .. } => content
                .iter()
                .filter_map(|part| match part {
                    AssistantContent::ToolCall(call) => Some(call.id.as_str().to_owned()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect()
}

fn resolve_schema<'a>(root: &'a Value, schema: &'a Value) -> &'a Value {
    schema["$ref"]
        .as_str()
        .map(|reference| {
            root.pointer(reference.strip_prefix('#').expect("local schema reference"))
                .expect("referenced schema exists")
        })
        .unwrap_or(schema)
}

#[tokio::test]
async fn native_tools_keep_distinct_names_and_structured_argument_schemas() {
    let run = start(true).await;
    let model = run.model();
    let definition = ToolDefinition {
        name: "lookup".into(),
        description: "Look up a receipt".into(),
        parameters: json!({
            "type":"object", "additionalProperties":false,
            "properties": {
                "filter":{"type":"object", "properties":{
                    "count":{"type":"integer"}, "enabled":{"type":"boolean"}, "score":{"type":"number"},
                    "mode":{"type":"string", "enum":["brief", "full"]}
                }, "required":["mode"]},
                "labels":{"type":"array", "items":{"type":"string"}}
            }, "required":["filter"]
        }),
    };
    let response = model
        .completion_request("schema")
        .tool(definition)
        .tool(ToolDefinition {
            name: "record".into(),
            description: Probe::default().description(),
            parameters: Probe::default().parameters(),
        })
        .send()
        .await
        .unwrap();
    let AssistantContent::Text(text) = &response.choice[0] else {
        panic!("expected native schemas");
    };
    let schemas: Value = serde_json::from_str(&text.text).unwrap();
    assert_eq!(schemas[0]["name"], "lookup");
    assert_eq!(schemas[1]["name"], "record");
    let parameters = &schemas[0]["parameters"];
    assert_eq!(parameters["required"], json!(["filter"]));
    assert_eq!(parameters["additionalProperties"], false);
    let filter = resolve_schema(parameters, &parameters["properties"]["filter"]);
    assert_eq!(filter["required"], json!(["mode"]));
    assert_eq!(filter["properties"]["count"]["type"], "integer");
    assert_eq!(filter["properties"]["enabled"]["type"], "boolean");
    assert_eq!(filter["properties"]["score"]["type"], "number");
    // Apple can encode enums inline or through references and anyOf branches.
    let mode = resolve_schema(parameters, &filter["properties"]["mode"]);
    let variants = mode["anyOf"]
        .as_array()
        .map(Vec::as_slice)
        .unwrap_or(std::slice::from_ref(mode));
    let choices = variants
        .iter()
        .flat_map(|variant| {
            assert_eq!(variant["type"], "string");
            variant["enum"].as_array().expect("string enum choices")
        })
        .cloned()
        .collect();
    assert_eq!(
        Value::Array(choices),
        json!(["brief", "full"]),
        "native schema: {parameters:#}"
    );
    assert_eq!(
        parameters["properties"]["labels"]["items"]["type"],
        "string"
    );
    assert_eq!(stopped(run.status()).await.tool_calls, 0);
}

#[tokio::test]
async fn unsupported_schema_constraints_fail_before_tools_execute() {
    let run = start(true).await;
    let result = run.model().completion_request("alpha").tool(ToolDefinition {
        name: "record".into(), description: String::new(), parameters: json!({
            "type":"object", "properties":{"value":{"type":"string", "minLength":5}}, "required":["value"]
        }),
    }).send().await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("Unsupported JSON Schema keywords: minLength"));
    let status = stopped(run.status()).await;
    assert_eq!(status.tool_calls, 0);
    let retry = timeout(
        Duration::from_secs(2),
        run.model().completion_request("schema").send(),
    )
    .await
    .expect("a failed run cannot accept another prompt");
    assert!(retry.is_err());
}

#[tokio::test]
async fn cancellation_releases_all_concurrent_native_callbacks() {
    let run = start(true).await;
    let probe = Probe::default();
    run.model()
        .completion_request("parallel:cancel")
        .tool(ToolDefinition {
            name: "record".into(),
            description: probe.description(),
            parameters: probe.parameters(),
        })
        .send()
        .await
        .unwrap();
    let mut status = run.status();
    timeout(
        Duration::from_secs(5),
        status.wait_for(|state| state.pending == 2),
    )
    .await
    .unwrap()
    .unwrap();
    let status = run.cancel().await;
    assert!(status.cancelled && status.settled, "{status:?}");
    assert!(status.generation_error.is_some());
    assert_eq!(status.pending, 0);
    assert_eq!(status.resumed, 0);
}

#[tokio::test]
async fn cancelling_one_conversation_keeps_another_pending_call_alive() {
    let cancelled = start(true).await;
    let survivor = start(true).await;
    let definition = ToolDefinition {
        name: "record".into(),
        description: Probe::default().description(),
        parameters: Probe::default().parameters(),
    };
    cancelled
        .model()
        .completion_request("cancel-me")
        .tool(definition.clone())
        .send()
        .await
        .unwrap();
    let model = survivor.model();
    let mut response = model
        .completion_request("keep-me")
        .tool(definition)
        .send()
        .await
        .unwrap();
    assert!(cancelled.cancel().await.cancelled);
    for index in 0..2 {
        let AssistantContent::ToolCall(call) = &response.choice[0] else {
            panic!("surviving callback remains pending");
        };
        let result = UserContent::tool_result_for(
            call.id.clone(),
            call.provider.clone(),
            call.function.name.clone(),
            vec![rig_core::message::ToolResultContent::text(format!(
                "survivor-{index}"
            ))],
        );
        response = model
            .completion_request(Message::User {
                content: vec![result],
            })
            .send()
            .await
            .unwrap();
    }
    let AssistantContent::Text(text) = &response.choice[0] else {
        panic!("surviving conversation completes");
    };
    assert_eq!(text.text, "survivor-0|survivor-1");
    let status = stopped(survivor.status()).await;
    assert!(!status.cancelled);
    assert_eq!(status.resumed, 2);
    assert_eq!(status.pending, 0);
}

#[tokio::test]
async fn rig_executes_each_native_call_once_and_records_matching_results() {
    let run = start(true).await;
    let probe = Probe {
        secret: "receipt",
        ..Default::default()
    };
    let (output, messages) = timeout(
        Duration::from_secs(15),
        stream_run(&run, probe.clone(), "alpha"),
    )
    .await
    .unwrap();
    assert_eq!(output, "receipt:alpha:1|receipt:alpha:2");
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    let calls = call_ids(&messages);
    assert_eq!(calls.len(), 2);
    assert_ne!(calls[0], calls[1]);
    let results = messages
        .iter()
        .flat_map(|message| match message {
            Message::User { content } => content
                .iter()
                .filter_map(|part| match part {
                    UserContent::ToolResult(result) => Some(result.call.as_str().to_owned()),
                    _ => None,
                })
                .collect::<Vec<_>>(),
            _ => Vec::new(),
        })
        .collect::<Vec<_>>();
    assert_eq!(results, calls);
    let status = stopped(run.status()).await;
    assert_eq!(status.resumed, 2);
    assert_eq!(status.pending, 0);
    assert!(!status.cancelled);
}

#[tokio::test]
async fn scoped_prompt_executes_tools_through_the_standard_rig_client() {
    let session = start(true).await;
    let status = session.status();
    let probe = Probe {
        secret: "prompt",
        ..Default::default()
    };
    let agent = session.agent(SYSTEM).tool(probe.clone()).build();
    let output = session
        .run(agent.prompt("alpha").max_turns(8))
        .await
        .unwrap();
    assert_eq!(output, "prompt:alpha:1|prompt:alpha:2");
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    let status = stopped(status).await;
    assert_eq!(status.resumed, 2);
    assert_eq!(status.pending, 0);
}

#[tokio::test]
async fn dropping_a_scoped_prompt_cancels_native_work_even_when_the_agent_survives() {
    let session = start(true).await;
    let status = session.status();
    let probe = Probe {
        hold: Some(Arc::new(Notify::new())),
        ..Default::default()
    };
    let agent = session.agent(SYSTEM).tool(probe.clone()).build();
    let task = tokio::spawn(session.run(agent.prompt("cancel").max_turns(8)));
    timeout(Duration::from_secs(5), probe.entered.notified())
        .await
        .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let status = stopped(status).await;
    assert!(status.cancelled);
    assert_eq!(status.pending, 0);
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
    assert_eq!(probe.completed.load(Ordering::SeqCst), 0);
    drop(agent);
}

#[tokio::test]
async fn unsupported_models_are_rejected_before_generation() {
    use rig_core::client::completion::CompletionClient;
    let session = start(true).await;
    let result = session
        .completion_model("unknown")
        .completion_request("schema")
        .send()
        .await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("unsupported model: unknown"));
    let status = stopped(session.status()).await;
    assert!(!status.generating);
    assert_eq!(status.tool_calls, 0);
}

#[tokio::test]
async fn concurrent_native_callbacks_each_receive_their_own_result() {
    let run = start(true).await;
    let probe = Probe {
        secret: "parallel",
        ..Default::default()
    };
    let (output, messages) = timeout(
        Duration::from_secs(15),
        stream_run(&run, probe.clone(), "parallel:alpha"),
    )
    .await
    .unwrap();
    assert!(output.contains("parallel:parallel:alpha:1"));
    assert!(output.contains("parallel:parallel:alpha:2"));
    assert_eq!(probe.calls.load(Ordering::SeqCst), 2);
    assert_eq!(call_ids(&messages).len(), 2);
    let status = stopped(run.status()).await;
    assert_eq!(status.resumed, 2);
    assert_eq!(status.pending, 0);
}

#[tokio::test]
async fn cancelling_a_provider_future_stops_native_generation_with_owner_alive() {
    let run = start(true).await;
    let model = run.model();
    let mut status = run.status();
    let task = tokio::spawn(async move { model.completion_request("wait").send().await });
    timeout(
        Duration::from_secs(5),
        status.wait_for(|state| state.generating),
    )
    .await
    .unwrap()
    .unwrap();
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let status = stopped(status).await;
    assert!(status.cancelled);
    assert_eq!(status.pending, 0);
}

async fn cancel_during_tool(scripted: bool) {
    let run = start(scripted).await;
    let probe = Probe {
        hold: Some(Arc::new(Notify::new())),
        ..Default::default()
    };
    let status = run.status();
    let observed = probe.clone();
    let mut task = tokio::spawn(async move {
        let agent = run.agent(SYSTEM).tool(probe).build();
        let stream = agent
            .stream_prompt(
                "Call record exactly once with value CANCEL_TEST, then report its receipt.",
            )
            .max_turns(8)
            .await;
        let mut stream = Box::pin(run.scope(stream));
        while let Some(item) = stream.next().await {
            item.expect("Rig stream succeeds until cancelled");
        }
    });
    tokio::select! {
        _ = observed.entered.notified() => {}
        result = &mut task => panic!("agent stopped before reaching the Rust tool: {result:?}"),
        _ = tokio::time::sleep(Duration::from_secs(90)) => {
            task.abort();
            panic!("model did not reach a real Rust tool before the deadline");
        }
    }
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());
    let status = stopped(status).await;
    assert!(
        status.cancelled,
        "native generation acknowledges cancellation: {status:?}"
    );
    assert!(
        status.generation_error.is_some(),
        "the native generation must terminate with an error after cancellation: {status:?}"
    );
    assert!(status.settled);
    assert_eq!(status.pending, 0);
    assert_eq!(status.resumed, 0);
    assert_eq!(observed.calls.load(Ordering::SeqCst), 1);
    assert_eq!(observed.completed.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn dropping_the_run_cancels_apple_while_rig_is_executing_a_tool() {
    cancel_during_tool(true).await;
}

#[tokio::test]
async fn conversations_keep_overlapping_calls_and_private_receipts_isolated() {
    let first = start(true).await;
    let second = start(true).await;
    let barrier = Arc::new(Barrier::new(2));
    let alpha = Probe {
        secret: "ALPHA_PRIVATE",
        rendezvous: Some(barrier.clone()),
        ..Default::default()
    };
    let beta = Probe {
        secret: "BETA_PRIVATE",
        rendezvous: Some(barrier),
        ..Default::default()
    };
    let (a, b) = timeout(Duration::from_secs(15), async {
        tokio::join!(
            stream_run(&first, alpha.clone(), "one"),
            stream_run(&second, beta.clone(), "two")
        )
    })
    .await
    .unwrap();
    assert_eq!(a.0, "ALPHA_PRIVATE:one:1|ALPHA_PRIVATE:one:2");
    assert_eq!(b.0, "BETA_PRIVATE:two:1|BETA_PRIVATE:two:2");
    assert_eq!(alpha.calls.load(Ordering::SeqCst), 2);
    assert_eq!(beta.calls.load(Ordering::SeqCst), 2);
    let a_calls = call_ids(&a.1);
    assert!(call_ids(&b.1).iter().all(|id| !a_calls.contains(id)));
    assert!(!serde_json::to_string(&a.1)
        .unwrap()
        .contains("BETA_PRIVATE"));
    assert!(!serde_json::to_string(&b.1)
        .unwrap()
        .contains("ALPHA_PRIVATE"));
}

#[tokio::test]
async fn a_foreign_call_id_cannot_resume_another_conversation() {
    let run = start(true).await;
    let model = run.model();
    let probe = Probe::default();
    let response = model
        .completion_request("alpha")
        .tool(ToolDefinition {
            name: "record".into(),
            description: probe.description(),
            parameters: probe.parameters(),
        })
        .send()
        .await
        .unwrap();
    let AssistantContent::ToolCall(call) = &response.choice[0] else {
        panic!("expected native callback");
    };
    let mut foreign = call.clone();
    foreign.id = rig_core::message::ToolCallId::new_or_mint("another-conversation");
    let message = Message::User {
        content: vec![UserContent::tool_result_for(
            foreign.id,
            foreign.provider,
            foreign.function.name,
            vec![rig_core::message::ToolResultContent::text("foreign secret")],
        )],
    };
    let result = model.completion_request(message).send().await;
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("different call or conversation"));
    let status = stopped(run.status()).await;
    assert!(status.cancelled);
    assert_eq!(status.resumed, 0);
    assert_eq!(status.pending, 0);
}

#[tokio::test]
#[ignore = "requires an available Apple Intelligence system model"]
async fn live_system_model_executes_one_tool_once() {
    let run = start(false).await;
    let probe = Probe {
        secret: "NATIVE_RECEIPT_7E91",
        ..Default::default()
    };
    let (output, messages) = timeout(Duration::from_secs(90), stream_run(&run, probe.clone(),
        "Retrieve the private receipt for APPLE_TEST from the external store using record, and return its complete contents."
    )).await.expect("native generation deadline");
    assert_eq!(probe.calls.load(Ordering::SeqCst), 1, "{output}");
    assert!(
        output.contains("NATIVE_RECEIPT_7E91:APPLE_TEST:1"),
        "{output}"
    );
    assert_eq!(call_ids(&messages).len(), 1);
    let status = stopped(run.status()).await;
    assert_eq!(status.resumed, 1);
    assert_eq!(status.pending, 0);
}

#[tokio::test]
#[ignore = "requires an available Apple Intelligence system model"]
async fn live_system_model_cancels_while_a_rust_tool_is_pending() {
    cancel_during_tool(false).await;
}

#[tokio::test]
#[ignore = "requires an available Apple Intelligence system model"]
async fn live_system_model_keeps_two_conversations_isolated() {
    let first = start(false).await;
    let second = start(false).await;
    let alpha = Probe {
        secret: "ALPHA_NATIVE_9C2D",
        ..Default::default()
    };
    let beta = Probe {
        secret: "BETA_NATIVE_4F7A",
        ..Default::default()
    };
    let (a, b) = timeout(Duration::from_secs(90), async {
        tokio::join!(
            stream_run(&first, alpha.clone(), "Retrieve the private receipt for ALPHA_TEST using record, and return its complete contents."),
            stream_run(&second, beta.clone(), "Retrieve the private receipt for BETA_TEST using record, and return its complete contents.")
        )
    }).await.expect("both native conversations finish");
    assert_eq!(alpha.calls.load(Ordering::SeqCst), 1, "{}", a.0);
    assert_eq!(beta.calls.load(Ordering::SeqCst), 1, "{}", b.0);
    assert!(a.0.contains("ALPHA_NATIVE_9C2D:ALPHA_TEST:1"), "{}", a.0);
    assert!(b.0.contains("BETA_NATIVE_4F7A:BETA_TEST:1"), "{}", b.0);
    assert!(!serde_json::to_string(&a.1).unwrap().contains("BETA_NATIVE"));
    assert!(!serde_json::to_string(&b.1)
        .unwrap()
        .contains("ALPHA_NATIVE"));
    let first_status = stopped(first.status()).await;
    let second_status = stopped(second.status()).await;
    assert_eq!(first_status.resumed, 1);
    assert_eq!(second_status.resumed, 1);
}

#[tokio::test]
#[ignore = "requires an available Apple Intelligence system model"]
async fn live_reusable_model_streams_text_and_replays_history() {
    use rig_core::streaming::StreamedAssistantContent;

    let model = crate::CompletionModel::default();
    let mut stream = model
        .completion_request("Write three sentences about the city I chose, starting with its name.")
        .message(Message::user("My chosen city is Kyoto."))
        .message(Message::assistant("I will remember the city."))
        .stream()
        .await
        .unwrap();
    let mut deltas = Vec::new();
    while let Some(item) = stream.next().await {
        if let StreamedAssistantContent::Text(text) = item.unwrap() {
            deltas.push(text.text);
        }
    }
    assert!(deltas.len() > 1, "expected progressive text");
    assert!(deltas.concat().contains("Kyoto"));
}

#[tokio::test]
#[ignore = "requires an available Apple Intelligence system model"]
async fn live_reusable_model_generates_a_constrained_object() {
    let schema = json!({"title":"Forecast", "type":"object",
        "properties":{"weather":{"type":"string","enum":["sun","rain"]},"chance":{"type":"number","minimum":0,"maximum":1}},
        "required":["weather", "chance"], "additionalProperties":false});
    let response = crate::CompletionModel::default()
        .completion_request("The sky is sunny. What is the weather, and how likely is it?")
        .output_schema(schema.try_into().unwrap())
        .send()
        .await
        .unwrap();
    let [AssistantContent::Text(text)] = response.choice.as_slice() else {
        panic!("expected one JSON object")
    };
    let answer: Value = serde_json::from_str(&text.text).unwrap();
    assert_eq!(answer["weather"], "sun");
    assert!((0.0..=1.0).contains(&answer["chance"].as_f64().unwrap()));
}

#[tokio::test]
async fn cancelling_before_polling_does_not_offer_the_queued_tool() {
    let run = start(true).await;
    let probe = Probe::default();
    let mut stream = run
        .model()
        .completion_request("cancel")
        .tool(ToolDefinition {
            name: "record".into(),
            description: probe.description(),
            parameters: probe.parameters(),
        })
        .stream()
        .await
        .unwrap();
    let mut status = run.status();
    timeout(
        Duration::from_secs(5),
        status.wait_for(|state| state.pending == 1),
    )
    .await
    .unwrap()
    .unwrap();
    assert!(run.cancel().await.cancelled);
    assert!(matches!(stream.next().await, Some(Err(_))));
}
