package com.lab.order.controller;

import com.lab.order.model.Order;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/orders")
public class OrderController {

    private static final Logger log = LoggerFactory.getLogger(OrderController.class);
    private static final String TOPIC = "order-topic";

    private final KafkaTemplate<String, Order> kafkaTemplate;

    public OrderController(KafkaTemplate<String, Order> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping
    public String createOrder(@RequestBody Order order) {
        log.info("Received order: {}", order);
        kafkaTemplate.send(TOPIC, order.getOrderId(), order);
        log.info("Published OrderCreated event to Kafka topic '{}': {}", TOPIC, order);
        return "Order Created & Event Published: " + order.getOrderId();
    }

    @GetMapping("/health")
    public String health() {
        return "Order Service is UP";
    }
}
