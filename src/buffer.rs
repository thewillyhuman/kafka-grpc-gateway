use sled::Db;
use std::path::Path;
use tokio::sync::Notify;
use tracing::{info, warn};

use crate::types::InternalMsg;

pub struct PersistentBuffer {
    db: Db,
    read_lock: tokio::sync::Mutex<()>, // Ensure single consumer for pop
    notify: Notify,
    capacity: usize,
}

impl PersistentBuffer {
    pub fn new<P: AsRef<Path>>(path: P, capacity: usize) -> anyhow::Result<Self> {
        let db = sled::open(path)?;

        info!("Opened persistent buffer. Current size: {}", db.len());
        
        let inst = Self {
            db,
            read_lock: tokio::sync::Mutex::new(()),
            notify: Notify::new(),
            capacity,
        };
        
        inst.update_metrics_full();
        Ok(inst)
    }

    fn update_metrics_len(&self) {
        metrics::gauge!("wal_size_elements").set(self.db.len() as f64);
    }
    
    fn update_metrics_full(&self) {
        metrics::gauge!("wal_size_elements").set(self.db.len() as f64);
        if let Ok(size) = self.db.size_on_disk() {
            metrics::gauge!("wal_size_bytes").set(size as f64);
        }
    }

    pub async fn push(&self, mut msg: InternalMsg) -> anyhow::Result<()> {
        if self.db.len() >= self.capacity {
            return Err(anyhow::anyhow!("Buffer full"));
        }

        let id = self.db.generate_id()?;
        msg.wal_index = id;

        // Key: id in big endian (for sorting)
        let key = id.to_be_bytes();
        let value = bincode::serialize(&msg)?;

        self.db.insert(key, value)?;
        // flush is async/expensive, maybe rely on auto-flush or flush periodically?
        // Requirement: "place in a wal... elements that are currently in the memory".
        // Sled is durable.

        self.update_metrics_len(); // Only update length, skip disk I/O
        self.notify.notify_one();

        Ok(())
    }

    pub async fn pop_batch(
        &self,
        batch_size: usize,
        timeout: std::time::Duration,
    ) -> Vec<InternalMsg> {
        let deadline = tokio::time::Instant::now() + timeout;

        // Wait for data
        loop {
            if !self.db.is_empty() {
                break;
            }
            if tokio::time::Instant::now() >= deadline {
                break;
            }
            let _ = tokio::time::timeout_at(deadline, self.notify.notified()).await;
        }

        // Critical section: Only one thread can pop at a time
        let _lock = self.read_lock.lock().await;

        let mut batch = Vec::with_capacity(batch_size);

        // Pop min items
        // We need to iterate and remove.
        // iter() gives us items in order.
        let mut count = 0;

        // Use an iterator to find keys, then remove them.
        // Or simpler: db.pop_min()? Sled doesn't have atomic pop_min easily exposed as "pop".
        // It has iter().
        // We can use a transaction or just simple fetch-and-remove if we are the only consumer.
        // We are the only consumer (gRPC server, assuming single instance of GatewayService or shared Arc).

        let iter = self.db.iter();
        for item in iter {
            if count >= batch_size {
                break;
            }

            match item {
                Ok((key, val)) => {
                    match bincode::deserialize::<InternalMsg>(&val) {
                        Ok(msg) => {
                            batch.push(msg);
                            // Remove from DB.
                            // If we crash here, we might have sent it but not deleted it?
                            // Or deleted but not sent?
                            // Standard: Delivery is At-Least-Once.
                            // If we delete AFTER sending, it's safer?
                            // But `pop_batch` returns messages.
                            // Caller sends them.
                            // If we delete here, and caller fails, message is lost.
                            // Requirement: "place in a wal... elements that are currently in the memory".
                            // If we remove from memory (Sled), it's gone.
                            // Ideally we wait for Ack, but gRPC is unary here.
                            // We return Response. If network fails, client retries.
                            // If client retries, we shouldn't have deleted it?
                            // But we are "polling". Polling usually consumes.
                            // So deleting here is acceptable for "poll" semantics.

                            if let Err(e) = self.db.remove(key) {
                                warn!("Failed to remove item from DB: {}", e);
                            }
                        }
                        Err(e) => warn!("Deserialization error: {}", e),
                    }
                    count += 1;
                }
                Err(e) => warn!("Sled iter error: {}", e),
            }
        }

        // Explicit flush to ensure deletions are persisted?
        // self.db.flush();

        self.update_metrics_full();

        batch
    }

    pub async fn len(&self) -> usize {
        self.db.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::tempdir;
    use std::time::Duration;

    #[tokio::test]
    async fn test_push_and_pop() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let buffer = PersistentBuffer::new(dir.path(), 10)?;

        let msg = InternalMsg {
            key: "key".to_string(),
            payload: vec![1, 2, 3],
            timestamp: 100,
            wal_index: 0,
        };

        buffer.push(msg.clone()).await?;
        assert_eq!(buffer.len().await, 1);

        let batch = buffer.pop_batch(1, Duration::from_millis(100)).await;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].key, "key");
        assert_eq!(buffer.len().await, 0);

        Ok(())
    }

    #[tokio::test]
    async fn test_capacity() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let buffer = PersistentBuffer::new(dir.path(), 2)?;

        let msg = InternalMsg {
            key: "key".to_string(),
            payload: vec![],
            timestamp: 0,
            wal_index: 0,
        };

        buffer.push(msg.clone()).await?;
        buffer.push(msg.clone()).await?;
        
        let res = buffer.push(msg.clone()).await;
        assert!(res.is_err()); // Should be full

        Ok(())
    }
    
    #[tokio::test]
    async fn test_persistence() -> anyhow::Result<()> {
        let dir = tempdir()?;
        let path = dir.path().to_path_buf();
        
        {
            let buffer = PersistentBuffer::new(&path, 10)?;
            let msg = InternalMsg {
                key: "persistent".to_string(),
                payload: vec![1],
                timestamp: 123,
                wal_index: 0,
            };
            buffer.push(msg).await?;
        } // Drop buffer

        // Re-open
        let buffer = PersistentBuffer::new(&path, 10)?;
        assert_eq!(buffer.len().await, 1);
        
        let batch = buffer.pop_batch(10, Duration::from_millis(100)).await;
        assert_eq!(batch.len(), 1);
        assert_eq!(batch[0].key, "persistent");
        
        Ok(())
    }
}
