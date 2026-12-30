#[tokio::main]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt().init();
    let path = std::env::args()
        .nth(1)
        .ok_or_else(|| anyhow::anyhow!("provide an ADL config file"))?;
    adl_service::server::run(serde_json::from_slice(&std::fs::read(path)?)?).await
}
