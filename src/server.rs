use crate::buffer::PersistentBuffer;
use std::sync::Arc;
use tonic::{Request, Response, Status};

pub mod kafkagateway {
    tonic::include_proto!("kafkagateway");
}

use kafkagateway::kafka_gateway_server::KafkaGateway;
use kafkagateway::{BatchRequest, BatchResponse, ProtoMessage};

pub struct GatewayService {
    pub buffer: Arc<PersistentBuffer>,
    pub max_wait_ms: u64,
}

#[tonic::async_trait]
impl KafkaGateway for GatewayService {
    async fn get_batch(
        &self,
        request: Request<BatchRequest>,
    ) -> Result<Response<BatchResponse>, Status> {
        let req = request.into_inner();
        let batch_size = req.batch_size as usize;

        if batch_size == 0 {
            return Ok(Response::new(BatchResponse { messages: vec![] }));
        }

        let messages = self
            .buffer
            .pop_batch(
                batch_size,
                std::time::Duration::from_millis(self.max_wait_ms),
            )
            .await;

        let proto_msgs = messages
            .into_iter()
            .map(|m| ProtoMessage {
                key: m.key,
                payload: m.payload,
                timestamp: m.timestamp,
            })
            .collect::<Vec<_>>();

        metrics::counter!("messages_served_total").increment(proto_msgs.len() as u64);

        Ok(Response::new(BatchResponse {
            messages: proto_msgs,
        }))
    }
}
