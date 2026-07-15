const express = require('express');
const { createPool, ensureQuery, withTransaction } = require('../../shared/db');
const { connectBroker, publishEvent, assertConsumerQueue, ack, reject } = require('../../shared/broker');
const { createEvent, parseEvent } = require('../../shared/event');
const { randomUUID } = require('crypto');

const PORT = Number(process.env.ORDER_SERVICE_PORT || 3000);
const DATABASE_URL = process.env.ORDER_DATABASE_URL;
const BROKER_URL = process.env.BROKER_URL;
const STATUS_EVENT_MAP = {
  PaymentProcessed: 'PAID',
  InventoryReserved: 'INVENTORY_RESERVED',
  ShipmentCreated: 'SHIPPED',
};

if (!DATABASE_URL) {
  throw new Error('ORDER_DATABASE_URL is required');
}

if (!BROKER_URL) {
  throw new Error('BROKER_URL is required');
}

const app = express();
app.use(express.json());

let ready = false;
let pool;
let brokerChannel;

app.get('/healthz', (req, res) => {
  res.status(ready ? 200 : 503).json({ ok: ready });
});

app.post('/api/orders', async (req, res) => {
  const { items, totalPrice } = req.body || {};

  if (!Array.isArray(items) || items.length === 0 || typeof totalPrice !== 'number' || totalPrice <= 0) {
    return res.status(400).json({ error: 'Invalid order payload' });
  }

  const invalidItem = items.some((item) => {
    return !item || typeof item.productId !== 'string' || typeof item.quantity !== 'number' || typeof item.price !== 'number';
  });

  if (invalidItem) {
    return res.status(400).json({ error: 'Each item must contain productId, quantity, and price' });
  }

  const orderId = randomUUID();

  try {
    await withTransaction(pool, async (client) => {
      await client.query(
        `
          INSERT INTO orders (id, items, total_price, status)
          VALUES ($1, $2::jsonb, $3, 'PENDING')
        `,
        [orderId, JSON.stringify(items), totalPrice],
      );
    });

    const event = createEvent('OrderCreated', orderId, { items, totalPrice });
    await publishEvent(brokerChannel, event);

    return res.status(202).json({ orderId });
  } catch (error) {
    console.error('Failed to create order', error);
    return res.status(500).json({ error: 'Failed to create order' });
  }
});

app.get('/api/orders/:orderId', async (req, res) => {
  try {
    const result = await pool.query(
      `
        SELECT id, items, total_price, status, created_at
        FROM orders
        WHERE id = $1
      `,
      [req.params.orderId],
    );

    if (result.rowCount === 0) {
      return res.status(404).json({ error: 'Order not found' });
    }

    const order = result.rows[0];
    return res.json({
      orderId: order.id,
      status: order.status,
      items: order.items,
      totalPrice: Number(order.total_price),
      createdAt: order.created_at,
    });
  } catch (error) {
    console.error('Failed to fetch order', error);
    return res.status(500).json({ error: 'Failed to fetch order' });
  }
});

async function initDatabase() {
  pool = createPool(DATABASE_URL);
  await ensureQuery(
    pool,
    `
      CREATE TABLE IF NOT EXISTS orders (
        id TEXT PRIMARY KEY,
        items JSONB NOT NULL,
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

async function consumeStatusEvents() {
  const queueName = 'order.service.events';
  await assertConsumerQueue(brokerChannel, queueName, {
    routingKeys: Object.keys(STATUS_EVENT_MAP),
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

        const nextStatus = STATUS_EVENT_MAP[event.eventType];
        if (nextStatus) {
          await client.query('UPDATE orders SET status = $1 WHERE id = $2', [nextStatus, event.aggregateId]);
        }

        await client.query('INSERT INTO processed_events (event_id) VALUES ($1)', [event.eventId]);
      });

      ack(brokerChannel, message);
    } catch (error) {
      console.error('Order status consumer failed', error);
      reject(brokerChannel, message, true);
    }
  }, { noAck: false });
}

async function start() {
  await initDatabase();

  const broker = await connectBroker(BROKER_URL);
  brokerChannel = broker.channel;
  await brokerChannel.prefetch(10);
  await consumeStatusEvents();

  app.listen(PORT, () => {
    ready = true;
    console.log(`Order service listening on ${PORT}`);
  });
}

start().catch((error) => {
  console.error('Order service failed to start', error);
  process.exit(1);
});
