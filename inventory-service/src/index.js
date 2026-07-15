const express = require('express');
const { createPool, ensureQuery, withTransaction } = require('../../shared/db');
const { connectBroker, publishEvent, publishToQueue, assertConsumerQueue, ack, reject, DLX } = require('../../shared/broker');
const { createEvent, parseEvent } = require('../../shared/event');

const PORT = Number(process.env.INVENTORY_SERVICE_PORT || 3002);
const DATABASE_URL = process.env.INVENTORY_DATABASE_URL;
const BROKER_URL = process.env.BROKER_URL;
const RETRY_QUEUE = 'inventory.service.retry';
const DLQ_QUEUE = 'inventory.service.dlq';

if (!DATABASE_URL) {
  throw new Error('INVENTORY_DATABASE_URL is required');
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
      CREATE TABLE IF NOT EXISTS inventory_reservations (
        id SERIAL PRIMARY KEY,
        order_id TEXT NOT NULL UNIQUE,
        items JSONB NOT NULL,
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

async function initQueues() {
  await brokerChannel.assertQueue(RETRY_QUEUE, {
    durable: true,
    messageTtl: 5000,
    deadLetterExchange: 'orders.events',
    deadLetterRoutingKey: 'PaymentProcessed',
  });

  await brokerChannel.assertQueue(DLQ_QUEUE, { durable: true });
  await brokerChannel.bindQueue(DLQ_QUEUE, DLX, 'InventoryFailed');
}

function shouldFail(event) {
  return Array.isArray(event.payload.items) && event.payload.items.some((item) => item.productId === 'FAIL-ME');
}

async function consumePayments() {
  const queueName = 'inventory.service.payments';
  await assertConsumerQueue(brokerChannel, queueName, {
    routingKeys: ['PaymentProcessed'],
  });

  await brokerChannel.consume(queueName, async (message) => {
    if (!message) {
      return;
    }

    try {
      const event = parseEvent(message.content);
      const attempts = Number(message.properties.headers?.['x-attempts'] || 0);

      if (shouldFail(event)) {
        const failureEvent = createEvent('InventoryFailed', event.aggregateId, {
          orderId: event.aggregateId,
          reason: 'Hardcoded failure for FAIL-ME product',
          items: event.payload.items,
        });

        if (attempts >= 2) {
          await publishEvent(brokerChannel, failureEvent, { exchange: DLX, routingKey: 'InventoryFailed' });
          ack(brokerChannel, message);
          return;
        }

        await publishToQueue(brokerChannel, RETRY_QUEUE, event, {
          headers: { ...message.properties.headers, 'x-attempts': attempts + 1 },
        });
        ack(brokerChannel, message);
        return;
      }

      await withTransaction(pool, async (client) => {
        const processed = await client.query('SELECT 1 FROM processed_events WHERE event_id = $1', [event.eventId]);
        if (processed.rowCount > 0) {
          return;
        }

        await client.query(
          `
            INSERT INTO inventory_reservations (order_id, items, status)
            VALUES ($1, $2::jsonb, 'RESERVED')
            ON CONFLICT (order_id) DO UPDATE
            SET items = EXCLUDED.items,
                status = EXCLUDED.status
          `,
          [event.aggregateId, JSON.stringify(event.payload.items)],
        );

        await client.query('INSERT INTO processed_events (event_id) VALUES ($1)', [event.eventId]);
      });

      const inventoryEvent = createEvent('InventoryReserved', event.aggregateId, {
        orderId: event.aggregateId,
        totalPrice: event.payload.totalPrice,
        items: event.payload.items,
        inventoryStatus: 'RESERVED',
      });

      await publishEvent(brokerChannel, inventoryEvent);
      ack(brokerChannel, message);
    } catch (error) {
      console.error('Inventory consumer failed', error);
      reject(brokerChannel, message, true);
    }
  }, { noAck: false });
}

async function start() {
  await initDatabase();

  const broker = await connectBroker(BROKER_URL);
  brokerChannel = broker.channel;
  await brokerChannel.prefetch(10);
  await initQueues();
  await consumePayments();

  app.listen(PORT, () => {
    ready = true;
    console.log(`Inventory service listening on ${PORT}`);
  });
}

start().catch((error) => {
  console.error('Inventory service failed to start', error);
  process.exit(1);
});
