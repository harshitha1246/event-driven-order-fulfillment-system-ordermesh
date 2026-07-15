const { randomUUID } = require('crypto');

function createEvent(eventType, aggregateId, payload) {
  return {
    eventId: randomUUID(),
    eventType,
    timestamp: new Date().toISOString(),
    aggregateId,
    payload,
  };
}

function parseEvent(buffer) {
  const event = JSON.parse(buffer.toString('utf8'));

  if (!event.eventId || !event.eventType || !event.timestamp || !event.aggregateId) {
    throw new Error('Invalid event envelope');
  }

  return event;
}

function routingKeyFor(eventType) {
  return eventType;
}

module.exports = {
  createEvent,
  parseEvent,
  routingKeyFor,
};
