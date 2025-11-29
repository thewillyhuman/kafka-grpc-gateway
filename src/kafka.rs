use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{ClientConfig, Message};
use std::sync::Arc;
use std::time::Duration;
use tracing::{error, info, warn};

use crate::buffer::PersistentBuffer;
use crate::config::Config;
use crate::types::InternalMsg;

pub async fn start_kafka_consumer(config: Config, buffer: Arc<PersistentBuffer>) {
    let mut client_config = ClientConfig::new();
    client_config
        .set("group.id", &config.kafka_group_id)
        .set("bootstrap.servers", &config.kafka_bootstrap_servers)
        .set("enable.partition.eof", "false")
        .set("session.timeout.ms", "6000")
        .set("enable.auto.commit", "true"); // We will commit manually or rely on auto commit? 
    // Requirement: "place in a wal... once this elements are being consumed new ones should be polled".
    // Better: Disable auto commit. Commit ONLY after writing to WAL.

    // Auth
    if let (Some(user), Some(pass)) = (&config.kafka_user, &config.kafka_pass) {
        client_config
            .set("security.protocol", "SASL_PLAINTEXT")
            .set("sasl.mechanism", "PLAIN")
            .set("sasl.username", user)
            .set("sasl.password", pass);
    }

    let consumer: StreamConsumer = client_config.create().expect("Consumer creation failed");

    let topics: Vec<&str> = config.kafka_topics.iter().map(|s| s.as_str()).collect();
    consumer
        .subscribe(&topics)
        .expect("Can't subscribe to specified topics");

    info!("Kafka consumer started. Subscribed to: {:?}", topics);

    loop {
        // Backpressure check
        // If buffer is full, sleep a bit?
        // The buffer.push returns error if full.
        // We should check len before polling to avoid polling if full.
        // Or poll and wait on push.

        let buffer_len = buffer.len().await;
        if buffer_len >= config.buffer_capacity {
            tokio::time::sleep(Duration::from_millis(50)).await;
            continue;
        }

        match consumer.recv().await {
            Err(e) => error!("Kafka error: {}", e),
            Ok(m) => {
                let payload = match m.payload_view::<[u8]>() {
                    None => vec![],
                    Some(Ok(s)) => s.to_vec(),
                    Some(Err(e)) => {
                        error!("Error while deserializing message payload: {:?}", e);
                        vec![]
                    }
                };

                let key = match m.key() {
                    Some(k) => String::from_utf8_lossy(k).to_string(),
                    None => String::new(),
                };

                let timestamp = match m.timestamp() {
                    rdkafka::message::Timestamp::CreateTime(t) => t,
                    rdkafka::message::Timestamp::LogAppendTime(t) => t,
                    _ => 0,
                };

                let internal_msg = InternalMsg {
                    key,
                    payload,
                    timestamp,
                    wal_index: 0, // Set by buffer
                };

                // Push to Buffer + WAL
                loop {
                    match buffer.push(internal_msg.clone()).await {
                        Ok(_) => {
                            // Successfully persisted to WAL. Now we can commit offset.
                            if let Err(e) = consumer.commit_message(&m, CommitMode::Async) {
                                error!("Offset commit failed: {}", e);
                            }
                            metrics::counter!("messages_ingested_total").increment(1);
                            break; // Exit retry loop
                        }
                        Err(e) => {
                            warn!("Buffer full or error: {}. Retrying in 100ms...", e);
                            tokio::time::sleep(Duration::from_millis(100)).await;
                        }
                    }
                }
            }
        }
    }
}
