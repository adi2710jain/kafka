package com.kafka.KafkaLearning.service;

import com.kafka.KafkaLearning.dto.Order;

import lombok.extern.log4j.Log4j;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;

import java.util.concurrent.CompletableFuture;

@Service
public class OrderService {

    @Autowired
    KafkaTemplate<String, Order> kafkaTemplate;

    @Autowired
    RestClient restClient;

    @Value("${productUrl}")
    private String productUrl;

    public void sendWithKey(Order order) {
        String key = order.getOrderId();


        CompletableFuture<SendResult<String, Order>> future = kafkaTemplate.send("order-events", key, order);

        future.whenComplete((result, ex) -> {
            if (ex == null) {
                System.out.println("Order event sent successfully");
                System.out.println("Partition: " + result.getRecordMetadata().partition());
                System.out.println("Offset: " + result.getRecordMetadata().offset());
            } else {
                System.out.println("Failed to send order event: " + ex.getMessage());
            }

        });

    }

    public String fetchProduct(String id) {
        String url = productUrl + "/" + id;
       return restClient.get()
                .uri(url)
                .retrieve()
               .onStatus(res->{
                   if(res.getStatusCode().is4xxClientError()){
                       throw  new RuntimeException("Request can't be processed");
                   } else if (res.getStatusCode().is5xxServerError()) {
                       throw new RuntimeException("Server side issue");
                   }
                   return false;
               }
               )
                .body(String.class);
    }
}
