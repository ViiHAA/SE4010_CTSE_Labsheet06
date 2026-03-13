package com.lab.billing.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class BillingConsumer {

    private static final Logger log = LoggerFactory.getLogger(BillingConsumer.class);
    private static final DateTimeFormatter FORMATTER = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");

    // Price lookup (in USD)
    private static final Map<String, Double> PRICES = Map.of(
        "Laptop",  999.99,
        "Phone",   499.99,
        "Tablet",  349.99
    );

    // In-memory invoice store
    private final Map<String, String> invoices = new ConcurrentHashMap<>();

    @KafkaListener(topics = "order-topic", groupId = "billing-group")
    public void consumeOrder(OrderEvent order) {
        log.info("=== [BILLING SERVICE] Received OrderCreated event ===");
        log.info("Order ID  : {}", order.getOrderId());
        log.info("Item      : {}", order.getItem());
        log.info("Quantity  : {}", order.getQuantity());

        double unitPrice = PRICES.getOrDefault(order.getItem(), 0.0);
        double total = unitPrice * order.getQuantity();
        String timestamp = LocalDateTime.now().format(FORMATTER);

        String invoice = String.format(
            "INVOICE [%s] | Order: %s | Item: %s x%d | Unit: $%.2f | Total: $%.2f",
            timestamp, order.getOrderId(), order.getItem(), order.getQuantity(), unitPrice, total
        );

        invoices.put(order.getOrderId(), invoice);

        log.info("🧾 Invoice Generated: {}", invoice);
        log.info("=== [BILLING SERVICE] Invoice generation complete ===\n");
    }
}
