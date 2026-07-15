const express = require('express');
const { createPool, ensureQuery, withTransaction } = require('../../shared/db');
const { connectBroker, publishEvent, assertConsumerQueue, ack, reject } = require('../../shared/broker');
const { createEvent, parseEvent } = require('../../shared/event');
const { randomUUID } = require('crypto');

const PORT = Number(process.env.SHIPPING_SERVICE_PORT || 3003);
const DATABASE_URL = process.env.SHIPPING_DATABASE_URL;
const BROKER_URL = process.env.BROKER_URL;

if (!DATABASE_URL) {
  throw new Error('SHIPPING_DATABASE_URL is required');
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
      CREATE TABLE IF NOT EXISTS shipments (
        id SERIAL PRIMARY KEY,
        order_id TEXT NOT NULL UNIQUE,
        tracking_number TEXT NOT NULL,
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

async function consumeInventoryReservations() {
  const queueName = 'shipping.service.inventory';
  await assertConsumerQueue(brokerChannel, queueName, {
    routingKeys: ['InventoryReserved'],
  });

  await brokerChannel.consume(queueName, async (message) => {
    if (!message) {
      return;
    }

    try {
      const event = parseEvent(message.content);
      const trackingNumber = `TRK-${randomUUID()}`;

      await withTransaction(pool, async (client) => {
        const processed = await client.query('SELECT 1 FROM processed_events WHERE event_id = $1', [event.eventId]);
        if (processed.rowCount > 0) {
          return;
        }

        await client.query(
          `
            INSERT INTO shipments (order_id, tracking_number, status)
            VALUES ($1, $2, 'CREATED')
            ON CONFLICT (order_id) DO UPDATE
            SET tracking_number = EXCLUDED.tracking_number,
                status = EXCLUDED.status
          `,
          [event.aggregateId, trackingNumber],
        );

        await client.query('INSERT INTO processed_events (event_id) VALUES ($1)', [event.eventId]);
      });

      const shipmentEvent = createEvent('ShipmentCreated', event.aggregateId, {
        orderId: event.aggregateId,
        trackingNumber,
        items: event.payload.items,
        shipmentStatus: 'CREATED',
      });

      await publishEvent(brokerChannel, shipmentEvent);
      ack(brokerChannel, message);
    } catch (error) {
      console.error('Shipping consumer failed', error);
      reject(brokerChannel, message, true);
    }
  }, { noAck: false });
}

async function start() {
  await initDatabase();

  const broker = await connectBroker(BROKER_URL);
  brokerChannel = broker.channel;
  await brokerChannel.prefetch(10);
  await consumeInventoryReservations();

  app.listen(PORT, () => {
    ready = true;
    console.log(`Shipping service listening on ${PORT}`);
  });
}

start().catch((error) => {
  console.error('Shipping service failed to start', error);
  process.exit(1);
});
