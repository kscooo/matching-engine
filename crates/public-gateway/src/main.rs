#[tokio::main]
async fn main() -> anyhow::Result<()> {
    public_gateway::serve(market_core::settings()?).await
}
