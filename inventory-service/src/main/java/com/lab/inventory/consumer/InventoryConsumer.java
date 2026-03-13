package com.lab.inventory.consumer;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.HashMap;
import java.util.Map;

@Service
public class InventoryConsumer {

    private static final Logger log = LoggerFactory.getLogger(InventoryConsumer.class);

    // In-memory stock simulation
    private final Map<String, int[]> stock = new HashMap<>() {{
        put("Laptop", new int[]{50});
        put("Phone", new int[]{100});
        put("Tablet", new int[]{75});
    }};

    @KafkaListener(topics = "order-topic", groupId = "inventory-group")
    public void consumeOrder(OrderEvent order) {
        log.info("=== [INVENTORY SERVICE] Received OrderCreated event ===");
        log.info("Order ID  : {}", order.getOrderId());
        log.info("Item      : {}", order.getItem());
        log.info("Quantity  : {}", order.getQuantity());

        String item = order.getItem();
        int qty = order.getQuantity();

        if (stock.containsKey(item)) {
            int current = stock.get(item)[0];
            if (current >= qty) {
                stock.get(item)[0] -= qty;
                log.info("✅ Stock updated for '{}': {} → {}", item, current, stock.get(item)[0]);
            } else {
                log.warn("⚠️ Insufficient stock for '{}'. Available: {}, Requested: {}", item, current, qty);
            }
        } else {
            log.warn("⚠️ Item '{}' not found in inventory. Adding with 0 stock.", item);
            stock.put(item, new int[]{0});
        }
        log.info("=== [INVENTORY SERVICE] Stock update complete ===\n");
    }
}
