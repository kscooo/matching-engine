#[tokio::main(worker_threads = 4)]
async fn main() -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
        .init();
    counter_server::run(
        counter_server::settings()?,
        std::env::args().nth(2).as_deref() == Some("--bootstrap"),
    )
    .await
}
