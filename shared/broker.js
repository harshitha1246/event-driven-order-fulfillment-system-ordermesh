const amqp = require('amqplib');

const EXCHANGE = 'orders.events';
const DLX = 'orders.dlx';

async function connectBroker(url) {
  const connection = await amqp.connect(url);
  const channel = await connection.createConfirmChannel();

  await channel.assertExchange(EXCHANGE, 'direct', { durable: true });
  await channel.assertExchange(DLX, 'direct', { durable: true });

  return { connection, channel };
}

async function publishEvent(channel, event, options = {}) {
  const routingKey = options.routingKey || event.eventType;
  const exchange = options.exchange || EXCHANGE;
  const buffer = Buffer.from(JSON.stringify(event));

  channel.publish(exchange, routingKey, buffer, {
    contentType: 'application/json',
    persistent: true,
    headers: options.headers || {},
  });

  await channel.waitForConfirms();
}

async function publishToQueue(channel, queueName, event, options = {}) {
  const buffer = Buffer.from(JSON.stringify(event));

  channel.sendToQueue(queueName, buffer, {
    contentType: 'application/json',
    persistent: true,
    headers: options.headers || {},
  });

  await channel.waitForConfirms();
}

async function assertConsumerQueue(channel, queueName, options = {}) {
  await channel.assertQueue(queueName, {
    durable: true,
    deadLetterExchange: options.deadLetterExchange,
    deadLetterRoutingKey: options.deadLetterRoutingKey,
    messageTtl: options.messageTtl,
  });

  for (const routingKey of options.routingKeys || []) {
    await channel.bindQueue(queueName, EXCHANGE, routingKey);
  }
}

function ack(channel, message) {
  channel.ack(message);
}

function reject(channel, message, requeue = false) {
  channel.nack(message, false, requeue);
}

module.exports = {
  EXCHANGE,
  DLX,
  connectBroker,
  publishEvent,
  publishToQueue,
  assertConsumerQueue,
  ack,
  reject,
};
