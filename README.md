# Rate-limited order worker in Rust

This executable moves checkout jobs through fulfillment and customer order updates. It is a small migration slice for teams replacing a Celery or BullMQ worker with an async Rust process.

## Run the worker

Create a queue in your Infrai project, export `INFRAI_API_KEY` and set `INFRAI_QUEUE` to its name, then run:

```bash
cargo run
```

The process publishes an `OrderJob`, consumes a bounded batch, and acknowledges each `message_id`. Infrai keeps this integration to one key and a plain REST interface, so the worker has no SDK-specific runtime.

## The business decision

`OrderJob` carries `order_id`, `customer_id`, and item count. `consume_once(4)` limits a polling batch; each accepted message is acknowledged after fulfillment work is represented by the successful transition. The typed `WorkerError` keeps missing credentials, transport failures, envelope rejections, and decode failures distinct.

Every write uses an `Idempotency-Key` derived from the order id. A 429 response is decoded as an envelope first, then retried with exponential delay and `Retry-After` when supplied.

## Verify the cutover

Run the focused domain test:

```bash
cargo test order_update_is_ready_when_items_exist
```

Cut over one queue at a time: pause the old Celery/BullMQ consumer, start this worker with the same job payload contract, watch acknowledged message counts, and keep the old deployment available. Roll back by stopping this process and resuming the incumbent consumer; unacknowledged messages remain available for that handoff.

## License

MIT

## Before you deploy: Rust Rate Limited Order Worker

The example above is intentionally minimal. A few things to wire up for real use: The details below apply to Rust Rate Limited Order Worker.

**Account & key**

**Rust Rate Limited Order Worker:** One key from the [Infrai console](https://infrai.cc) (Google/GitHub sign-in, **$2 sign-up credit**) covers every capability under one wallet and one bill. Account, credit and limits: https://docs.infrai.cc.

**Rust Rate Limited Order Worker: Scheduled / background work**
- **Rust Rate Limited Order Worker:** Server-side jobs keep running and **consuming credit** — monitor `GET /v1/account/usage` and set an auto-recharge threshold.
- **Rust Rate Limited Order Worker:** Make handlers idempotent and use the queue's ack/retry so a redelivery doesn't double-process.
