# Event-Driven E-Commerce Order Fulfillment System

This repository contains a Dockerized, event-driven microservice simulation for order fulfillment using RabbitMQ and isolated PostgreSQL databases.

## Services

- `order_service`: accepts orders, stores them, and publishes `OrderCreated`
- `payment_service`: consumes `OrderCreated`, stores payment records, and publishes `PaymentProcessed`
- `inventory_service`: consumes `PaymentProcessed`, reserves inventory, and publishes `InventoryReserved`
- `shipping_service`: consumes `InventoryReserved`, creates shipments, and publishes `ShipmentCreated`
- `notification_service`: consumes the main domain events and logs notifications to stdout

## Run

1. Copy `.env.example` to `.env` if you want to override defaults.
2. Start the system:

```bash
docker-compose up --build
```

3. Create an order:

```bash
curl -X POST http://localhost:3000/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "items": [
      {"productId": "prod-123", "quantity": 2, "price": 10.5}
    ],
    "totalPrice": 21
  }'
```

4. Poll the order status:

```bash
curl http://localhost:3000/api/orders/<orderId>
```

## Notes

- Each stateful service has its own PostgreSQL database.
- Event envelopes use the shared JSON schema with `eventId`, `eventType`, `timestamp`, `aggregateId`, and `payload`.
- Inventory contains a built-in failure path for `productId: FAIL-ME` to exercise retry and DLQ handling.
