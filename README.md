Event-Driven Order Notification Service (Prototype)

This is a minimal in-memory prototype of an event-driven order notification system.

It simulates how an e-commerce backend can publish order events (e.g. order.placed, order.shipped) and deliver them asynchronously to multiple subscribers (e.g. Inventory, Email, Analytics).

It demonstrates:

Event publishing (POST /events)

Dynamic subscription registration (POST /subscribe)

Background delivery worker with retry logic and DLQ (Dead Letter Queue)

Basic observability endpoints (/metrics, /dlq)

🚀 Getting Started
1️⃣ Requirements

Node.js ≥ 16

npm ≥ 8

2️⃣ Install dependencies
npm install

3️⃣ Run the service
node server.js


Server starts on port 3000 by default.

You’ll see logs as the background worker processes events:

Server listening on 3000
[attempt] event 6f2... subscriber 3c1... attempt 1
[deliver] to https://inventory.internal/hook event 6f2... -> SUCCESS

🧭 API Reference
1️⃣ Publish an event

Publishes a new order event to the internal broker.

curl -X POST http://localhost:3000/events \
  -H "Content-Type: application/json" \
  -d '{"type":"order.placed","payload":{"orderId":"ORD-1","amount":120.50}}'


✅ Response

{
  "status": "accepted",
  "eventId": "e4a38d2b-95a1-4eaf-9c44-b7c5d9a0e58f"
}

2️⃣ Subscribe a service

Registers a subscriber to receive notifications for a specific event type.

curl -X POST http://localhost:3000/subscribe \
  -H "Content-Type: application/json" \
  -d '{"eventType":"order.placed","callbackUrl":"https://inventory.internal/hook"}'


✅ Response

{
  "status": "subscribed",
  "subscriber": {
    "id": "f3b04f73-82a8-4f15-9df6-c0debc7fa8f7",
    "callbackUrl": "https://inventory.internal/hook"
  }
}

3️⃣ List all subscriptions
curl http://localhost:3000/subscriptions


✅ Response

{
  "order.placed": [
    {
      "id": "f3b04f73-82a8-4f15-9df6-c0debc7fa8f7",
      "callbackUrl": "https://inventory.internal/hook"
    }
  ]
}

4️⃣ View metrics
curl http://localhost:3000/metrics


✅ Response

{
  "published": 5,
  "delivered": 4,
  "failed": 1,
  "retries": 1,
  "dlq": 1
}

5️⃣ View Dead Letter Queue (DLQ)
curl http://localhost:3000/dlq


✅ Response

[
  {
    "event": {
      "eventId": "e4a38d2b-95a1-4eaf-9c44-b7c5d9a0e58f",
      "type": "order.placed",
      "timestamp": "2025-10-20T20:14:13.129Z",
      "payload": { "orderId": "ORD-1", "amount": 120.5 },
      "metadata": {}
    },
    "subscriber": {
      "id": "f3b04f73-82a8-4f15-9df6-c0debc7fa8f7",
      "callbackUrl": "https://inventory.internal/hook"
    },
    "failedAt": "2025-10-20T20:14:20.841Z",
    "attempts": 3
  }
]

⚙️ How It Works

/events adds a new event to an in-memory queue (broker).

A background worker periodically scans this queue.

For each event type, it finds matching subscribers and tries to deliver the event (simulated).

If a delivery fails, it retries with exponential backoff (1s, 2s).

After 2 retries, the event is moved to the DLQ.

Metrics and DLQ can be inspected via API.

🧩 Example Flow
# 1. Subscribe an inventory service
curl -X POST http://localhost:3000/subscribe \
  -H "Content-Type: application/json" \
  -d '{"eventType":"order.placed","callbackUrl":"https://inventory.internal/hook"}'

# 2. Publish an order event
curl -X POST http://localhost:3000/events \
  -H "Content-Type: application/json" \
  -d '{"type":"order.placed","payload":{"orderId":"ORD-99","amount":299.99}}'

# 3. Watch console logs for simulated deliveries
# 4. Inspect DLQ and metrics
curl http://localhost:3000/dlq
curl http://localhost:3000/metrics