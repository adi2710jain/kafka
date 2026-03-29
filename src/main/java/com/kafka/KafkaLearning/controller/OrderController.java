package com.kafka.KafkaLearning.controller;

import com.kafka.KafkaLearning.dto.Order;
import com.kafka.KafkaLearning.service.OrderService;
import org.springframework.beans.factory.annotation.Autowired;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/api/orders")
public class OrderController {

    @Autowired
    OrderService orderProducerService;

    @PostMapping("/with-key")
    public ResponseEntity<String> sendWithKey(@RequestBody Order order) {

        orderProducerService.sendWithKey(order);

        return ResponseEntity.accepted().body("Order created and event published!");

    }

    @GetMapping("/getProduct/{id}")
    public ResponseEntity<String> getProductDetails(@PathVariable String id){
       return ResponseEntity.ok(orderProducerService.fetchProduct(id));
    }

}