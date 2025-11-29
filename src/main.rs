use anyhow::Result;
use metrics_exporter_prometheus::PrometheusBuilder;
use std::sync::Arc;
use tonic::transport::{Certificate, Identity, Server, ServerTlsConfig};
use tracing::info;

mod buffer;
mod config;
mod kafka;
mod server;
mod types;

use buffer::PersistentBuffer;
use config::Config;
use server::{GatewayService, kafkagateway::kafka_gateway_server::KafkaGatewayServer};

pub const FILE_DESCRIPTOR_SET: &[u8] =
    tonic::include_file_descriptor_set!("kafkagateway_descriptor");

#[tokio::main]
async fn main() -> Result<()> {
    // 1. Load Config
    let config = Config::load()?;

    // 2. Setup Logging
    tracing_subscriber::fmt::init();

    // 3. Setup Metrics
    let builder = PrometheusBuilder::new();
    builder
        .with_http_listener(config.metrics_addr.parse::<std::net::SocketAddr>()?)
        .install()?;
    info!("Metrics listening on {}", config.metrics_addr);

    // 4. Initialize Buffer & WAL
    // Ensure wal dir exists
    std::fs::create_dir_all(&config.wal_dir)?;
    let buffer = Arc::new(PersistentBuffer::new(
        &config.wal_dir,
        config.buffer_capacity,
    )?);

    // 5. Start Kafka Consumer (Background)
    let kafka_config = config.clone();
    let kafka_buffer = buffer.clone();
    tokio::spawn(async move {
        kafka::start_kafka_consumer(kafka_config, kafka_buffer).await;
    });

    // 6. Start gRPC Server
    let addr = config.grpc_addr.parse()?;
    let service = GatewayService {
        buffer,
        max_wait_ms: config.max_wait_ms,
    };

    let reflection_service = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .build_v1()?;

    info!("Kafka Gateway listening on {}", addr);

    let mut server_builder = Server::builder();

    if let (Some(cert_path), Some(key_path)) = (&config.tls_cert, &config.tls_key) {
        let cert = std::fs::read(cert_path)?;
        let key = std::fs::read(key_path)?;
        let identity = Identity::from_pem(cert, key);

        let mut tls_config = ServerTlsConfig::new().identity(identity);

        if let Some(ca_path) = &config.tls_client_ca {
            let ca = std::fs::read(ca_path)?;
            tls_config = tls_config.client_ca_root(Certificate::from_pem(ca));
        }

        server_builder = server_builder.tls_config(tls_config)?;
        info!("TLS enabled");
    }

    server_builder
        .add_service(reflection_service)
        .add_service(KafkaGatewayServer::new(service))
        .serve(addr)
        .await?;

    Ok(())
}
