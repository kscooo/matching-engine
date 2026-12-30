#[tokio::main]
async fn main() -> anyhow::Result<()> {
    market_service::serve(market_core::settings()?).await
}
