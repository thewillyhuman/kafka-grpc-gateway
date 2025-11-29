# Kafka Gateway Design

## Overview
The Kafka Gateway is a high-performance, persistent buffering service that decouples Kafka consumers from Kafka partitions. It allows scaling consumption beyond the number of Kafka partitions by acting as an intermediate buffer.

## Architecture

```mermaid
graph LR
    K[Kafka Cluster] -->|Consume (Batch)| G[Gateway Service]
    G -->|Write| W[Write-Ahead Log (WAL)]
    W -->|Read on Startup| G
    G -->|Serve (gRPC)| C[Clients (N)]
    G -->|Metrics| P[Prometheus]
```

### Components

1.  **Kafka Consumer (Ingestor)**
    *   Subscribes to $N$ configured topics.
    *   Uses Basic Authentication (SASL/PLAIN) to connect to Kafka.
    *   Fetches messages in background tasks.
    *   Writes fetched messages to the WAL and the In-Memory Buffer.
    *   Commits offsets to Kafka only after successful write to WAL.

2.  **Buffer & WAL (Persistence Layer)**
    *   **In-Memory Buffer:** A bounded channel or queue (e.g., `VecDeque`) holding messages ready for delivery.
    *   **WAL:** A disk-based log ensuring data durability.
        *   On receiving a message from Kafka: Append to WAL.
        *   On startup: Replay WAL to restore In-Memory Buffer.
        *   On client consumption: Mark as consumed (log compaction or circular buffer logic).

3.  **gRPC Server (Interface)**
    *   Exposes `KafkaGateway` service.
    *   **RPC `PollMessages(PollRequest)`:**
        *   Clients request batch size $N$.
        *   Gateway returns up to $N$ messages from the In-Memory Buffer.
        *   Uses a `timeout` mechanism to wait for data if buffer is empty, avoiding busy loops.

4.  **Observability**
    *   **Logging:** Structured logging using `tracing` (stdout).
    *   **Metrics:** Prometheus endpoint exposing:
        *   `messages_ingested_total`
        *   `messages_served_total`
        *   `buffer_size`
        *   `wal_size_bytes`

## Data Flow
1.  **Ingestion:**
    *   Kafka Consumer polls batch.
    *   For each message:
        *   Write to WAL.
        *   Push to Memory Buffer.
    *   Commit Kafka Offset.

2.  **Consumption:**
    *   Client calls `PollMessages(batch_size=N)`.
    *   Server pops up to $N$ messages from Memory Buffer.
    *   Server returns messages to client.
    *   (Optimization) Background process compacts/truncates WAL periodically based on consumed offset.

## Configuration
Configuration is managed via a YAML file passed at startup using the `--config` argument.

**Structure:**
*   **Kafka:** Bootstrap servers, topics list, group ID, and authentication credentials.
*   **Gateway:** Buffer capacity, max wait time, and WAL directory path.
*   **Server:** gRPC and Metrics listening addresses.

## Reliability
*   **Crash Recovery:** On restart, the gateway reads the WAL to repopulate the memory buffer. Kafka offsets are only committed after WAL persistence, ensuring at-least-once delivery (potentially duplicate delivery if crash happens between WAL write and Kafka commit, which is acceptable for most Kafka patterns).

## Security
*   **Kafka:** SASL/PLAIN (Basic Auth) or Unauthenticated.
*   **gRPC:** 
    *   **TLS:** Configurable via `config.yaml` (server certificate and key).
    *   **mTLS:** Optional mutual authentication using a Client CA certificate.
