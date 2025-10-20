const express = require("express");
const bodyParser = require("body-parser");
const { v4: uuidv4 } = require("uuid");

const app = express();
app.use(bodyParser.json());

const topic = "orders.events";
const broker = {
  [topic]: [],
};

const subscriptions = new Map();

const DLQ = [];

const metrics = {
  published: 0,
  delivered: 0,
  failed: 0,
  retries: 0,
  dlq: 0,
};

// publish endpoint
app.post("/events", (req, res) => {
  const { type, payload } = req.body;
  if (!type || payload === undefined) {
    return res.status(400).json({ error: "type and payload required" });
  }
  const event = {
    eventId: uuidv4(),
    type,
    timestamp: new Date().toISOString(),
    payload,
    metadata: {},
  };
  broker[topic].push(event);
  metrics.published++;
  res.status(202).json({ status: "accepted", eventId: event.eventId });
});

// subscribe endpoint
app.post("/subscribe", (req, res) => {
  const { eventType, callbackUrl } = req.body;
  if (!eventType || !callbackUrl) {
    return res
      .status(400)
      .json({ error: "eventType and callbackUrl required" });
  }
  const subscriber = { id: uuidv4(), callbackUrl };
  if (!subscriptions.has(eventType)) subscriptions.set(eventType, new Set());
  subscriptions.get(eventType).add(subscriber);
  res.status(201).json({ status: "subscribed", subscriber });
});

// get subscriptions (admin)
app.get("/subscriptions", (req, res) => {
  const out = {};
  for (const [k, set] of subscriptions.entries()) {
    out[k] = Array.from(set);
  }
  res.json(out);
});

// DLQ inspection
app.get("/dlq", (req, res) => {
  res.json(DLQ);
});

// metrics
app.get("/metrics", (req, res) => {
  res.json(metrics);
});

const PORT = process.env.PORT || 3000;
app.listen(PORT, () => console.log(`Server listening on ${PORT}`));

/**
 * Delivery worker
 * - Scans broker periodically and attempts to deliver each event to subscribers of event.type
 * - Each delivery has attempts and exponential backoff
 * - After max attempts -> DLQ
 */

// Config
const POLL_INTERVAL_MS = 1000; // check every second
const MAX_DELIVERY_ATTEMPTS = 2; // original try + 2 retries (total 3 tries) — adjust per requirement
const BASE_BACKOFF_MS = 1000; // base backoff (exponential)

// Delivery state map: eventId -> { deliveries: { subscriberId: { attempts, nextAttemptAt } } }
const deliveryState = new Map();

/**
 * Simulated delivery to subscriber.
 * In a real system you would do an HTTP POST to subscriber.callbackUrl
 * Here we simulate a success/failure randomly.
 * Returns a Promise that resolves true (success) or false (failure)
 */
function simulateDelivery(subscriber, event) {
  return new Promise((resolve) => {
    // Simulate network latency
    const latency = 100 + Math.floor(Math.random() * 200);
    setTimeout(() => {
      // Simulate failure 30% of the time
      const success = Math.random() > 0.3;
      console.log(
        `[deliver] to ${subscriber.callbackUrl} event ${event.eventId} -> ${
          success ? "SUCCESS" : "FAIL"
        }`
      );
      resolve(success);
    }, latency);
  });
}

/**
 * Try deliver single event to a single subscriber
 */
async function attemptDeliver(event, subscriber) {
  let state = deliveryState.get(event.eventId);
  if (!state) {
    state = { deliveries: {} };
    deliveryState.set(event.eventId, state);
  }
  const sState = state.deliveries[subscriber.id] || {
    attempts: 0,
    nextAttemptAt: Date.now(),
  };
  const now = Date.now();
  if (now < sState.nextAttemptAt) {
    // not time yet
    return false;
  }

  sState.attempts++;
  metrics.retries += sState.attempts - 1; // count retries beyond first attempt
  console.log(
    `[attempt] event ${event.eventId} subscriber ${subscriber.id} attempt ${sState.attempts}`
  );

  const ok = await simulateDelivery(subscriber, event);
  if (ok) {
    metrics.delivered++;
    // mark subscriber as delivered
    sState.status = "delivered";
    state.deliveries[subscriber.id] = sState;
    return true;
  } else {
    // failed
    metrics.failed++;
    if (sState.attempts > MAX_DELIVERY_ATTEMPTS) {
      sState.status = "failed";
      state.deliveries[subscriber.id] = sState;
      // push to DLQ with metadata
      DLQ.push({
        event,
        subscriber,
        failedAt: new Date().toISOString(),
        attempts: sState.attempts,
      });
      metrics.dlq = DLQ.length;
      console.warn(
        `[dlq] event ${event.eventId} -> subscriber ${subscriber.id} after ${sState.attempts} attempts`
      );
      return false;
    } else {
      // schedule next attempt with exponential backoff
      const backoff = BASE_BACKOFF_MS * Math.pow(2, sState.attempts - 1);
      sState.nextAttemptAt = Date.now() + backoff;
      state.deliveries[subscriber.id] = sState;
      console.log(
        `[retry-scheduled] subscriber ${subscriber.id} in ${backoff}ms`
      );
      return false;
    }
  }
}

/**
 * Worker loop: try to deliver events from broker
 * - For simplicity we leave events in broker until all subscribers have delivered or DLQ
 * - In a real broker (Kafka), we would commit offsets after success per consumer group
 */
async function workerLoop() {
  const events = broker[topic].slice(); // snapshot
  for (const event of events) {
    const subs = subscriptions.get(event.type);
    if (!subs || subs.size === 0) {
      // nothing to deliver; optionally drop or keep for later
      continue;
    }
    const subscribersArray = Array.from(subs);
    for (const subscriber of subscribersArray) {
      const state = deliveryState.get(event.eventId);
      const prev = state && state.deliveries[subscriber.id];
      if (prev && prev.status === "delivered") {
        // already delivered to this subscriber
        continue;
      }
      await attemptDeliver(event, subscriber);
    }

    // If all subscribers delivered or failed (status set), we can remove the event from broker
    const st = deliveryState.get(event.eventId);
    const allDone = subscribersArray.every((sub) => {
      const s = st && st.deliveries[sub.id];
      return s && (s.status === "delivered" || s.status === "failed");
    });
    if (allDone) {
      // remove event from broker
      const idx = broker[topic].findIndex((e) => e.eventId === event.eventId);
      if (idx >= 0) broker[topic].splice(idx, 1);
      // optionally remove delivery state
      deliveryState.delete(event.eventId);
      console.log(`[cleanup] event ${event.eventId} removed from broker`);
    }
  }
}

// Start worker interval
setInterval(() => {
  workerLoop().catch((err) => console.error("worker error", err));
}, POLL_INTERVAL_MS);
