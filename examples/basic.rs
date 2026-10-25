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
