package com.learning.kafka.email.notification.microservice.handler;

import com.learning.kafka.common.event.ProductCreatedEvent;
import com.learning.kafka.email.notification.microservice.error.NotRetryableException;
import com.learning.kafka.email.notification.microservice.error.RetryableException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestTemplate;

@Component
public class ProductCreatedEventHandler {

    private final Logger logger = LoggerFactory.getLogger(ProductCreatedEventHandler.class);

    private final RestTemplate restTemplate;

    @Autowired
    public ProductCreatedEventHandler(RestTemplate restTemplate) {
        this.restTemplate = restTemplate;
    }

    @KafkaListener(topics="product-created-events-topic",groupId = "product-created-events")
    public void handle(ProductCreatedEvent productCreatedEvent,
                       @Header(value = "messageId") String messageId ,
                       @Header(value = KafkaHeaders.RECEIVED_KEY) String messageKey ) {
        logger.info("Received ProductCreatedEvent: {}", productCreatedEvent.getTitle());

        String url = "http://localhost:8082";
        try {
            ResponseEntity<String> response = restTemplate.exchange(url, HttpMethod.GET,null,String.class);

            if(response.getStatusCode().value() == HttpStatus.OK.value())
                logger.info("Received ProductCreatedEvent: {}", response.getBody());
        }
        catch (ResourceAccessException resourceAccessException)
        {
            logger.error("Resource access exception for url {}", url + "\n" + resourceAccessException.getMessage());
            throw new RetryableException(resourceAccessException);
        }
        catch (HttpServerErrorException httpServerErrorException){
            logger.error("Http Server Error: {}", httpServerErrorException.getMessage());
            throw new NotRetryableException(httpServerErrorException);
        }
        catch (Exception exception){
            logger.error("Exception: {}", exception.getMessage());
            throw new NotRetryableException(exception);
        }

    }

}
// yukarıdaki sınıtaki örnek eğer bir topicden birden fazla event alıyorsak bunu kullanabiliriz.

//@Component
//public class ProductCreatedEventHandler {
//
//    private final Logger logger = LoggerFactory.getLogger(ProductCreatedEventHandler.class);
//
//    @KafkaListener(topics="product-created-event-topic")
//    public void handle(ProductCreatedEvent event) {
//        logger.info("Received ProductCreatedEvent: {}", event);
//    }
//}

