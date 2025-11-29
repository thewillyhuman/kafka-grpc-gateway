use anyhow::Result;
use clap::Parser;
use serde::Deserialize;
use std::fs;

// CLI Arguments
#[derive(Parser, Debug)]
#[command(author, version, about, long_about = None)]
pub struct Cli {
    #[arg(long, short, default_value = "config.yaml")]
    pub config: String,
}

// Internal Config (used by the app)
#[derive(Debug, Clone)]
pub struct Config {
    pub kafka_bootstrap_servers: String,
    pub kafka_topics: Vec<String>,
    pub kafka_user: Option<String>,
    pub kafka_pass: Option<String>,
    pub kafka_group_id: String,
    pub grpc_addr: String,
    pub buffer_capacity: usize,
    pub max_wait_ms: u64,
    pub wal_dir: String,
    pub metrics_addr: String,
    pub tls_cert: Option<String>,
    pub tls_key: Option<String>,
    pub tls_client_ca: Option<String>, // Optional: for mTLS if needed, but basic TLS is first priority.
}

// YAML Structure
#[derive(Debug, Deserialize)]
struct YamlConfig {
    kafka: KafkaConfig,
    gateway: GatewayConfig,
    server: ServerConfig,
}

#[derive(Debug, Deserialize)]
struct KafkaConfig {
    bootstrap_servers: String,
    topics: Vec<String>,
    #[serde(default)]
    authentication: Option<AuthConfig>,
    #[serde(default = "default_group_id")]
    group_id: String,
}

#[derive(Debug, Deserialize)]
struct AuthConfig {
    username: String,
    password: String,
}

#[derive(Debug, Deserialize)]
struct GatewayConfig {
    #[serde(default = "default_buffer_capacity")]
    buffer_capacity: usize,
    #[serde(default = "default_max_wait_ms")]
    max_wait_ms: u64,
    #[serde(default = "default_wal_dir")]
    wal_dir: String,
}

#[derive(Debug, Deserialize)]
struct ServerConfig {
    #[serde(default = "default_grpc_addr")]
    grpc_addr: String,
    #[serde(default = "default_metrics_addr")]
    metrics_addr: String,
    #[serde(default)]
    tls: Option<TlsConfig>,
}

#[derive(Debug, Deserialize)]
struct TlsConfig {
    cert: String,
    key: String,
    client_ca: Option<String>,
}

// Defaults
fn default_group_id() -> String {
    "kafkagateway-group".to_string()
}
fn default_buffer_capacity() -> usize {
    200_000
}
fn default_max_wait_ms() -> u64 {
    20
}
fn default_wal_dir() -> String {
    "./wal".to_string()
}
fn default_grpc_addr() -> String {
    "[::0]:50051".to_string()
}
fn default_metrics_addr() -> String {
    "0.0.0.0:9000".to_string()
}

impl Config {
    pub fn load() -> Result<Self> {
        let cli = Cli::parse();

        // If file doesn't exist, maybe warn or fail? Fail is better for explicit config.
        let content = fs::read_to_string(&cli.config)
            .map_err(|e| anyhow::anyhow!("Failed to read config file '{}': {}", cli.config, e))?;
        let yaml: YamlConfig = serde_yaml::from_str(&content)
            .map_err(|e| anyhow::anyhow!("Failed to parse config file: {}", e))?;

        Ok(Config {
            kafka_bootstrap_servers: yaml.kafka.bootstrap_servers,
            kafka_topics: yaml.kafka.topics,
            kafka_user: yaml
                .kafka
                .authentication
                .as_ref()
                .map(|a| a.username.clone()),
            kafka_pass: yaml
                .kafka
                .authentication
                .as_ref()
                .map(|a| a.password.clone()),
            kafka_group_id: yaml.kafka.group_id,
            grpc_addr: yaml.server.grpc_addr,
            buffer_capacity: yaml.gateway.buffer_capacity,
            max_wait_ms: yaml.gateway.max_wait_ms,
            wal_dir: yaml.gateway.wal_dir,
            metrics_addr: yaml.server.metrics_addr,
            tls_cert: yaml.server.tls.as_ref().map(|t| t.cert.clone()),
            tls_key: yaml.server.tls.as_ref().map(|t| t.key.clone()),
            tls_client_ca: yaml.server.tls.as_ref().and_then(|t| t.client_ca.clone()),
        })
    }
}