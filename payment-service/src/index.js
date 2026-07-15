const express = require('express');
const { createPool, ensureQuery, withTransaction } = require('../../shared/db');
const { connectBroker, publishEvent, assertConsumerQueue, ack, reject } = require('../../shared/broker');
const { createEvent, parseEvent } = require('../../shared/event');

const PORT = Number(process.env.PAYMENT_SERVICE_PORT || 3001);
const DATABASE_URL = process.env.PAYMENT_DATABASE_URL;
const BROKER_URL = process.env.BROKER_URL;

if (!DATABASE_URL) {
  throw new Error('PAYMENT_DATABASE_URL is required');
}

if (!BROKER_URL) {
  throw new Error('BROKER_URL is required');
}

const app = express();
let ready = false;
let pool;
let brokerChannel;

app.get('/healthz', (req, res) => {
  res.status(ready ? 200 : 503).json({ ok: ready });
});

async function initDatabase() {
  pool = createPool(DATABASE_URL);
  await ensureQuery(
    pool,
    `
      CREATE TABLE IF NOT EXISTS payments (
        id SERIAL PRIMARY KEY,
        order_id TEXT NOT NULL UNIQUE,
        total_price NUMERIC NOT NULL,
        status VARCHAR(50) NOT NULL,
        created_at TIMESTAMP NOT NULL DEFAULT NOW()
      )
    `,
  );

  await ensureQuery(
    pool,
    `
      CREATE TABLE IF NOT EXISTS processed_events (
        event_id TEXT PRIMARY KEY,
        processed_at TIMESTAMP NOT NULL DEFAULT NOW()
      )
    `,
  );
}

async function consumeOrders() {
  const queueName = 'payment.service.orders';
  await assertConsumerQueue(brokerChannel, queueName, {
    routingKeys: ['OrderCreated'],
  });

  await brokerChannel.consume(queueName, async (message) => {
    if (!message) {
      return;
    }

    try {
      const event = parseEvent(message.content);

      await withTransaction(pool, async (client) => {
        const processed = await client.query('SELECT 1 FROM processed_events WHERE event_id = $1', [event.eventId]);
        if (processed.rowCount > 0) {
          return;
        }

        await new Promise((resolve) => setTimeout(resolve, 200));

        await client.query(
          `
            INSERT INTO payments (order_id, total_price, status)
            VALUES ($1, $2, 'PAID')
            ON CONFLICT (order_id) DO UPDATE
            SET total_price = EXCLUDED.total_price,
                status = EXCLUDED.status
          `,
          [event.aggregateId, event.payload.totalPrice],
        );

        await client.query('INSERT INTO processed_events (event_id) VALUES ($1)', [event.eventId]);
      });

      const paymentEvent = createEvent('PaymentProcessed', event.aggregateId, {
        orderId: event.aggregateId,
        totalPrice: event.payload.totalPrice,
        items: event.payload.items,
        paymentStatus: 'PAID',
      });

      await publishEvent(brokerChannel, paymentEvent);
      ack(brokerChannel, message);
    } catch (error) {
      console.error('Payment consumer failed', error);
      reject(brokerChannel, message, true);
    }
  }, { noAck: false });
}

async function start() {
  await initDatabase();

  const broker = await connectBroker(BROKER_URL);
  brokerChannel = broker.channel;
  await brokerChannel.prefetch(10);
  await consumeOrders();

  app.listen(PORT, () => {
    ready = true;
    console.log(`Payment service listening on ${PORT}`);
  });
}

start().catch((error) => {
  console.error('Payment service failed to start', error);
  process.exit(1);
});
