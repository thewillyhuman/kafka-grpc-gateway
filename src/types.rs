use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InternalMsg {
    pub key: String,
    pub payload: Vec<u8>, // Bytes doesn't impl Serialize directly nicely without feature, Vec<u8> is safer for simple WAL
    pub timestamp: i64,
    pub wal_index: u64, // To track position in WAL
}
