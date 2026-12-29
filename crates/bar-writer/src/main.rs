#[tokio::main]
async fn main() -> anyhow::Result<()> {
    bar_writer::serve(market_core::settings()?).await
}
