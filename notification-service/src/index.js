const express = require('express');
const { connectBroker, assertConsumerQueue, ack, reject } = require('../../shared/broker');
const { parseEvent } = require('../../shared/event');

const PORT = Number(process.env.NOTIFICATION_SERVICE_PORT || 3004);
const BROKER_URL = process.env.BROKER_URL;

if (!BROKER_URL) {
  throw new Error('BROKER_URL is required');
}

const app = express();
let ready = false;
let brokerChannel;

app.get('/healthz', (req, res) => {
  res.status(ready ? 200 : 503).json({ ok: ready });
});

async function consumeEvents() {
  const queueName = 'notification.service.events';
  await assertConsumerQueue(brokerChannel, queueName, {
    routingKeys: ['OrderCreated', 'PaymentProcessed', 'InventoryReserved', 'ShipmentCreated'],
  });

  await brokerChannel.consume(queueName, async (message) => {
    if (!message) {
      return;
    }

    try {
      const event = parseEvent(message.content);
      console.log(`Notification sent for event: ${event.eventType}, Order ID: ${event.aggregateId}`);
      ack(brokerChannel, message);
    } catch (error) {
      console.error('Notification consumer failed', error);
      reject(brokerChannel, message, true);
    }
  }, { noAck: false });
}

async function start() {
  const broker = await connectBroker(BROKER_URL);
  brokerChannel = broker.channel;
  await brokerChannel.prefetch(20);
  await consumeEvents();

  app.listen(PORT, () => {
    ready = true;
    console.log(`Notification service listening on ${PORT}`);
  });
}

start().catch((error) => {
  console.error('Notification service failed to start', error);
  process.exit(1);
});
