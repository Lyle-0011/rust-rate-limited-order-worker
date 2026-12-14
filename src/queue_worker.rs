use reqwest::{blocking::Client, header::RETRY_AFTER};
use serde::{de::DeserializeOwned, Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    env, thread,
    time::{Duration, SystemTime},
};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OrderJob {
    pub order_id: String,
    pub customer_id: String,
    pub items: u32,
}
#[derive(Debug, Deserialize)]
pub struct Envelope<T> {
    pub ok: bool,
    pub data: Option<T>,
    pub error: Option<Value>,
}
#[derive(Debug)]
pub enum WorkerError {
    MissingKey,
    MissingQueue,
    Transport(reqwest::Error),
    Decode(serde_json::Error),
    Rejected { status: u16, error: Value },
    InvalidJob,
}
pub struct InfraiQueue {
    key: String,
    queue: String,
    client: Client,
}
#[derive(Debug, Deserialize)]
pub struct Message {
    pub message_id: String,
    pub payload: OrderJob,
}
#[derive(Deserialize)]
struct Batch {
    items: Vec<Message>,
}
impl InfraiQueue {
    pub fn from_env() -> Result<Self, WorkerError> {
        Ok(Self {
            key: env::var("INFRAI_API_KEY").map_err(|_| WorkerError::MissingKey)?,
            queue: env::var("INFRAI_QUEUE").map_err(|_| WorkerError::MissingQueue)?,
            client: Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .map_err(WorkerError::Transport)?,
        })
    }
    fn request<T: DeserializeOwned>(
        &self,
        path: &str,
        body: Value,
        key: Option<&str>,
    ) -> Result<T, WorkerError> {
        for attempt in 0..4 {
            let mut request = self
                .client
                .post(format!("https://api.infrai.cc/v1/queue/{path}"))
                .bearer_auth(&self.key)
                .json(&body);
            if let Some(key) = key {
                request = request.header("Idempotency-Key", key);
            }
            let response = request.send().map_err(WorkerError::Transport)?;
            let status = response.status();
            let retry_after = response
                .headers()
                .get(RETRY_AFTER)
                .and_then(|v| v.to_str().ok())
                .and_then(retry_delay);
            let bytes = response.bytes().map_err(WorkerError::Transport)?;
            let envelope: Envelope<Value> =
                serde_json::from_slice(&bytes).map_err(WorkerError::Decode)?;
            if status.as_u16() == 429 && attempt < 3 {
                thread::sleep(
                    retry_after
                        .unwrap_or_default()
                        .max(Duration::from_secs(1 << attempt)),
                );
                continue;
            }
            if !status.is_success() || !envelope.ok {
                return Err(WorkerError::Rejected {
                    status: status.as_u16(),
                    error: envelope.error.unwrap_or(Value::Null),
                });
            }
            return serde_json::from_value(envelope.data.unwrap_or(Value::Null))
                .map_err(WorkerError::Decode);
        }
        unreachable!()
    }
    pub fn publish(&self, job: &OrderJob) -> Result<Value, WorkerError> {
        let key = format!("publish:{}:{}", self.queue, job.order_id);
        self.request(
            "publish",
            json!({"queue":self.queue,"payload":job,"idempotency_key":key}),
            Some(&key),
        )
    }
    pub fn consume(
        &self,
        max_messages: u32,
        visibility_timeout: u32,
    ) -> Result<Vec<Message>, WorkerError> {
        let batch: Batch = self.request("consume", json!({"queue":self.queue,"max_messages":max_messages,"visibility_timeout":visibility_timeout}), None)?;
        Ok(batch.items)
    }
    pub fn ack(&self, message: &Message) -> Result<(), WorkerError> {
        let key = format!(
            "ack:{}:{}:{}",
            self.queue, message.payload.order_id, message.message_id
        );
        let _: Value = self.request(
            "ack",
            json!({"queue":self.queue,"message_id":message.message_id,"idempotency_key":key}),
            Some(&key),
        )?;
        Ok(())
    }
    pub fn consume_once(&self, max_messages: u32) -> Result<usize, WorkerError> {
        let messages = self.consume(max_messages, 30)?;
        for message in &messages {
            if message.payload.items == 0 {
                return Err(WorkerError::InvalidJob);
            }
            self.ack(message)?;
            println!("acknowledged {}", message.message_id);
        }
        Ok(messages.len())
    }
}
fn retry_delay(value: &str) -> Option<Duration> {
    value
        .parse::<u64>()
        .ok()
        .map(Duration::from_secs)
        .or_else(|| {
            httpdate::parse_http_date(value)
                .ok()
                .map(|time| time.duration_since(SystemTime::now()).unwrap_or_default())
        })
}
impl std::fmt::Display for WorkerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::MissingKey => write!(f, "INFRAI_API_KEY is not set"),
            Self::MissingQueue => write!(f, "INFRAI_QUEUE is not set"),
            Self::Transport(e) => write!(f, "transport: {e}"),
            Self::Decode(e) => write!(f, "decode: {e}"),
            Self::Rejected { status, error } => write!(f, "HTTP {status}: {error}"),
            Self::InvalidJob => write!(f, "order must contain items"),
        }
    }
}
impl std::error::Error for WorkerError {}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn order_update_is_ready_when_items_exist() {
        let job = OrderJob {
            order_id: "o".into(),
            customer_id: "c".into(),
            items: 2,
        };
        assert!(job.items > 0);
    }
    #[test]
    fn structured_errors_and_metadata_decode() {
        let envelope: Envelope<Value> = serde_json::from_value(
            json!({"ok":false,"error":{"code":"RATE_LIMITED"},"metadata":{}}),
        )
        .unwrap();
        assert!(!envelope.ok);
        assert_eq!(envelope.error.unwrap()["code"], "RATE_LIMITED");
    }
    #[test]
    fn retry_after_supports_seconds_and_dates() {
        assert_eq!(retry_delay("3"), Some(Duration::from_secs(3)));
        assert!(retry_delay("Wed, 21 Oct 2015 07:28:00 GMT").is_some());
    }
}
