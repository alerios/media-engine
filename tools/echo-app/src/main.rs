use echo_app::{Config, app};

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut s) => {
                s.recv().await;
            }
            Err(_) => std::future::pending::<()>().await,
        }
    };
    tokio::select! { _ = ctrl_c => {}, _ = term => {} }
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    engine_common::telemetry::init("echo-app");
    let config = Config::from_env();
    let listener = tokio::net::TcpListener::bind(("0.0.0.0", config.port)).await?;
    tracing::info!(port = config.port, host = %config.public_host, "echo-app listening");
    axum::serve(listener, app(config))
        .with_graceful_shutdown(shutdown_signal())
        .await
}
