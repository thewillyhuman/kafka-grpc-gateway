# Kafka Gateway

High-performance Rust-based gateway for Kafka, decoupling consumption scaling from partition counts.

## Features
*   **Multi-Topic Subscription**: Consumes from multiple Kafka topics.
*   **Persistent Buffering**: Uses a Write-Ahead Log (WAL) to ensure no data loss during restarts.
*   **High Performance**: Built with Rust, Tokio, and Tonic (gRPC).
*   **Scalable**: Decouples consumers from partitions, allowing $N$ clients to poll at high rates.
*   **Observability**: Integrated Prometheus metrics and structured logging.

## Prerequisites
*   Rust (latest stable)
*   Kafka Cluster
*   Protobuf Compiler (`protoc`)

## Configuration
The service is configured via a YAML file. You can specify the path to the configuration file using the `--config` or `-c` CLI argument (default: `config.yaml`).

**Example `config.yaml`:**
```yaml
kafka:
  bootstrap_servers: "localhost:9092"
  topics: 
    - "topic-1"
    - "topic-2"
  group_id: "kafkagateway-group"
  # Optional Authentication
  authentication:
    username: "user"
    password: "password"

gateway:
  buffer_capacity: 200000
  max_wait_ms: 20
  wal_dir: "./wal"

server:
  grpc_addr: "0.0.0.0:50051"
  metrics_addr: "0.0.0.0:9000"
  # TLS Configuration (Optional)
  # tls:
  #   cert: "./certs/server.pem"
  #   key: "./certs/server.key"
  #   client_ca: "./certs/ca.pem" # Enable mTLS
```

## Building & Running

```bash
# Build
cargo build --release

# Run
./target/release/kafkagateway --config my_config.yaml
```

## API
The service exposes a gRPC interface defined in `proto/kafkagateway.proto`.

### `PollMessages`
Fetches a batch of messages from the gateway buffer.

**Request:**
```protobuf
message BatchRequest {
  uint32 batch_size = 1;
}
```

**Response:**
```protobuf
message BatchResponse {
  repeated ProtoMessage messages = 1;
}
```

## Metrics
Prometheus metrics are exposed at `0.0.0.0:9000/metrics` (configurable).
