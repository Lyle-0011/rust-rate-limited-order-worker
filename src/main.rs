mod queue_worker;
use queue_worker::{InfraiQueue, OrderJob, WorkerError};
fn main() -> Result<(), WorkerError> {
    let queue = InfraiQueue::from_env()?;
    let job = OrderJob {
        order_id: "order-1042".into(),
        customer_id: "cust-77".into(),
        items: 3,
    };
    println!("published: {}", queue.publish(&job)?);
    println!("processed {} messages", queue.consume_once(4)?);
    Ok(())
}
