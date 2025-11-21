package com.appsdev.ws.products.service;

import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.appsdev.ws.core.ProductCreatedEvent;
import com.appsdev.ws.products.rest.CreateProductRestModel;

import java.util.UUID;

@Service
public class ProductServiceImpl implements ProductService {

    KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate;
    private final Logger logger = LoggerFactory.getLogger(ProductServiceImpl.class);

    public ProductServiceImpl(KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public String createProduct(CreateProductRestModel product) throws Exception {
        String productId = UUID.randomUUID().toString();
        // todo: persist product details into a database before publishing an event
        ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent(productId, product.getTitle(), product.getPrice(),
                product.getQuantity());

        logger.info("Before publishing a ProductCreatedEvent");

        ProducerRecord<String, ProductCreatedEvent> record =
                new ProducerRecord<>("product-created-event-topic", productId, productCreatedEvent);
        record.headers().add("messageId", UUID.randomUUID().toString().getBytes());

        SendResult<String, ProductCreatedEvent> result =
                kafkaTemplate.send(record).get();

        logger.info("Partition: {}", result.getRecordMetadata().partition());
        logger.info("Topic: {}", result.getRecordMetadata().topic());
        logger.info("Offset: {}", result.getRecordMetadata().offset());

        logger.info("****** Returning product id: {}", productId);
        return productId;
    }
}
