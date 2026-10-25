use rig_agent::{
    client::AgentClientExt,
    completion::Prompt,
    tool::{Tool, ToolContext, ToolExecutionError},
};
use rig_apple::{Client, SYSTEM};
use serde::Deserialize;
use serde_json::{json, Value};

#[derive(Deserialize)]
struct Arguments {
    left: i32,
    right: i32,
}

struct Add;

impl Tool for Add {
    const NAME: &'static str = "add";
    type Args = Arguments;
    type Output = i64;
    type Error = ToolExecutionError;

    fn description(&self) -> String {
        "Add two integers.".into()
    }

    fn parameters(&self) -> Value {
        json!({
            "type": "object",
            "properties": {
                "left": { "type": "integer" },
                "right": { "type": "integer" }
            },
            "required": ["left", "right"],
            "additionalProperties": false
        })
    }

    async fn call(&self, _: &mut ToolContext, args: Arguments) -> Result<i64, Self::Error> {
        Ok(i64::from(args.left) + i64::from(args.right))
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let session = Client::new()?.session().await?;
    let agent = session
        .agent(SYSTEM)
        .preamble("Use the add tool for arithmetic. Report the result from the tool.")
        .tool(Add)
        .build();
    let reply = session.run(agent.prompt("What is 4217 plus 2386?")).await?;
    println!("{reply}");
    Ok(())
}
