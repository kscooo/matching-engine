use anyhow::{Context, Result};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "warn".into()),
        )
        .init();
    let path = std::env::args_os()
        .nth(1)
        .context("provide a TOML configuration file")?;
    let cfg = toml::from_str(&std::fs::read_to_string(path)?)?;
    market_service::serve(cfg).await
}
