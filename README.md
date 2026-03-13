# Microservices Lab – Event-Driven Architecture with Kafka (KRaft Mode)

## Architecture

```
Client (Postman)
      ↓
API Gateway        :8080
      ↓
Order Service      :8081  → Publishes "OrderCreated" event → Kafka (order-topic)
                                                                    ↓
                                                     ┌──────────────┴──────────────┐
                                               Inventory Service              Billing Service
                                                    :8082                         :8083
                                               (Consumes event,            (Consumes event,
                                               updates stock)              generates invoice)
```

## Project Structure

```
microservices-lab/
├── docker-compose.yml          ← Kafka (KRaft) + Kafka UI
├── api-gateway/                ← Spring Cloud Gateway  (port 8080)
├── order-service/              ← REST + Kafka Producer  (port 8081)
├── inventory-service/          ← Kafka Consumer         (port 8082)
└── billing-service/            ← Kafka Consumer         (port 8083)
```

---

## Step 1 – Start Kafka (KRaft, No ZooKeeper)

```bash
docker-compose up -d
```

Verify Kafka is healthy:
```bash
docker ps
docker logs kafka
```

Kafka UI is available at: http://localhost:9090

---

## Step 2 – Build & Run Each Service

Open **4 separate terminals**.

### Terminal 1 – API Gateway
```bash
cd api-gateway
mvn spring-boot:run
```

### Terminal 2 – Order Service
```bash
cd order-service
mvn spring-boot:run
```

### Terminal 3 – Inventory Service
```bash
cd inventory-service
mvn spring-boot:run
```

### Terminal 4 – Billing Service
```bash
cd billing-service
mvn spring-boot:run
```

---

## Step 3 – Test with Postman

### Create an Order (via API Gateway)
```
POST http://localhost:8080/orders
Content-Type: application/json

{
  "orderId": "ORD-1001",
  "item": "Laptop",
  "quantity": 1
}
```

**Expected response:**
```
Order Created & Event Published: ORD-1001
```

### Health check
```
GET http://localhost:8080/orders/health
```

---

## Expected Log Output

### Order Service (8081)
```
Received order: Order{orderId='ORD-1001', item='Laptop', quantity=1}
Published OrderCreated event to Kafka topic 'order-topic': Order{...}
```

### Inventory Service (8082)
```
=== [INVENTORY SERVICE] Received OrderCreated event ===
Order ID  : ORD-1001
Item      : Laptop
Quantity  : 1
✅ Stock updated for 'Laptop': 50 → 49
=== [INVENTORY SERVICE] Stock update complete ===
```

### Billing Service (8083)
```
=== [BILLING SERVICE] Received OrderCreated event ===
Order ID  : ORD-1001
Item      : Laptop
Quantity  : 1
🧾 Invoice Generated: INVOICE [2024-01-15 10:30:00] | Order: ORD-1001 | Item: Laptop x1 | Unit: $999.99 | Total: $999.99
=== [BILLING SERVICE] Invoice generation complete ===
```

---

## Kafka Topic Management (Optional)

Create the topic manually if needed:
```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 \
  --create --topic order-topic \
  --partitions 1 --replication-factor 1
```

List topics:
```bash
docker exec -it kafka kafka-topics \
  --bootstrap-server localhost:9092 --list
```

Consume messages from the topic (live monitor):
```bash
docker exec -it kafka kafka-console-consumer \
  --bootstrap-server localhost:9092 \
  --topic order-topic --from-beginning
```

---

## Ports Summary

| Service           | Port  |
|-------------------|-------|
| API Gateway       | 8080  |
| Order Service     | 8081  |
| Inventory Service | 8082  |
| Billing Service   | 8083  |
| Kafka Broker      | 9092  |
| Kafka UI          | 9090  |

---

## Troubleshooting

**Kafka not starting?**
- Ensure port 9092 is free: `lsof -i :9092`
- Check logs: `docker logs kafka`

**Services can't connect to Kafka?**
- Wait ~15s after `docker-compose up` for Kafka to be fully ready
- Verify `KAFKA_ADVERTISED_LISTENERS` uses `localhost:9092` (not `kafka:9092`) when running services outside Docker

**JsonDeserializer errors?**
- Ensure `spring.json.trusted.packages: "*"` is set in consumer `application.yml`
