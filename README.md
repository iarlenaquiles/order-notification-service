# 🚀 Event-Driven Order Notification Service (Prototype)

A lightweight in-memory prototype of an **event-driven notification system** designed for e-commerce order processing.

This project simulates how backend services can publish order-related events (such as `order.placed` and `order.shipped`) and deliver them asynchronously to multiple subscribers like **Inventory**, **Email**, and **Analytics** services.

It demonstrates core event-driven architecture concepts such as asynchronous delivery, retries, dead-letter queues (DLQ), and basic observability.

---

## ✨ Features

- Event publishing via API (`POST /events`)
- Dynamic subscriber registration (`POST /subscribe`)
- Background delivery worker
- Retry logic with exponential backoff
- Dead Letter Queue (DLQ) for failed deliveries
- Metrics endpoint for observability
- Subscription listing endpoint
- Fully in-memory prototype (no database required)

---

## 🚀 Getting Started

### Requirements

- Node.js ≥ 16
- npm ≥ 8

### Install Dependencies

```bash
npm install
```

### Run the Service

```bash
node server.js
```

The server starts on port **3000** by default.

---

## 📡 Main Endpoints

- `POST /events` → Publish a new event
- `POST /subscribe` → Register a subscriber
- `GET /subscriptions` → List all subscriptions
- `GET /metrics` → View delivery metrics
- `GET /dlq` → View Dead Letter Queue

---

## ⚙️ How It Works

1. Events are published to an in-memory queue.
2. A background worker scans and processes pending events.
3. Matching subscribers receive delivery attempts.
4. Failed deliveries trigger retries with exponential backoff.
5. After max retries, events move to the DLQ.
6. Metrics and failures can be inspected via API.

---

## 📌 Notes

This is a prototype built for architectural demonstration purposes and can be extended with:

- RabbitMQ / Kafka
- PostgreSQL / MongoDB
- Real webhook delivery
- Authentication and security
- Docker + CI/CD
- Monitoring with Prometheus + Grafana
