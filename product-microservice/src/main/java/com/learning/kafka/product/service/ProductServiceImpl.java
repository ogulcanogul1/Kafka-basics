package com.learning.kafka.product.service;

import com.learning.kafka.common.event.ProductCreatedEvent;
import com.learning.kafka.product.dto.CreateProductDto;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;

@Service
public class ProductServiceImpl implements ProductService{

    private final KafkaTemplate<String,ProductCreatedEvent> kafkaTemplate;

    private final Logger logger = LoggerFactory.getLogger(this.getClass());
    public ProductServiceImpl(KafkaTemplate<String, ProductCreatedEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @Override
    public String createProduct(CreateProductDto createProductDto) throws ExecutionException, InterruptedException {

        String productId = UUID.randomUUID().toString();


        ProductCreatedEvent productCreatedEvent = new ProductCreatedEvent(productId,createProductDto.getTitle(),createProductDto.getPrice(), createProductDto.getQuantity());


        ProducerRecord<String, ProductCreatedEvent> producerRecord = new ProducerRecord<>("product-created-events-topic", productId, productCreatedEvent);

        producerRecord.headers().add("messageId",UUID.randomUUID().toString().getBytes());

        CompletableFuture<SendResult<String,ProductCreatedEvent>> future = kafkaTemplate.send(producerRecord);


        future.whenComplete((result,exception)->{
           if(exception!=null){
                logger.error("Error : " + exception.getMessage());
           }
           else{
                logger.info("Message send successfuly:" + result.getRecordMetadata().toString());
           }
        });



        //future.join(); Bekleme işlemi yapar, ancak bu genellikle önerilmez çünkü asenkron doğayı bozabilir.


//        SendResult<String, ProductCreatedEvent> result =  kafkaTemplate.send("product-created-events-topic",productId,productCreatedEvent).get(); // Bu satır, mesajın gönderilmesini bekler ve sonucu alır. Ancak, bu genellikle önerilmez çünkü asenkron doğayı bozabilir.

//        result.getRecordMetadata().partition();
//        result.getRecordMetadata().offset();
//        result.getRecordMetadata().timestamp();
//        result.getRecordMetadata().topic();



        return productId;
    }
}
