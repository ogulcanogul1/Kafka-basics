package com.learning.kafka.email.notification.microservice.configuration;

import com.learning.kafka.email.notification.microservice.error.NotRetryableException;
import com.learning.kafka.email.notification.microservice.error.RetryableException;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.core.env.Environment;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.*;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.support.serializer.ErrorHandlingDeserializer;
import org.springframework.kafka.support.serializer.JsonDeserializer;
import org.springframework.util.backoff.FixedBackOff;

import java.util.HashMap;
import java.util.Map;

@Configuration
public class KafkaConsumerConfiguration {

    @Autowired
    Environment env;

    @Bean
    public ConsumerFactory<String,Object> consumerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG,env.getProperty("spring.kafka.consumer.bootstrap-servers"));
        config.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);

        //        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);

        // Farklı tipte bir veri geldiğinde ProductCreatedEvent'e deseralize edilmeyen bir veri geldiğinde kontrolünü sağlar bu ayar yapılmasaydı hata döngüsüne girerdi.Bu konfigürasyon ile artı hata bir kez gönderilir ve devam edilir.
        config.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, ErrorHandlingDeserializer.class);

        config.put(ErrorHandlingDeserializer.VALUE_DESERIALIZER_CLASS, JsonDeserializer.class);

        config.put(JsonDeserializer.TRUSTED_PACKAGES, env.getProperty("spring.kafka.consumer.properties.spring.json.trusted.packages"));
        config.put(ConsumerConfig.GROUP_ID_CONFIG, env.getProperty("spring.kafka.consumer.group-id"));

        return new DefaultKafkaConsumerFactory<>(config);

    }

    @Bean
    ConcurrentKafkaListenerContainerFactory<String,Object> kafkaListenerContainerFactory(
            ConsumerFactory<String,Object> consumerFactory, KafkaTemplate<String,Object> kafkaTemplate) {
        DefaultErrorHandler errorHandler = new DefaultErrorHandler(new DeadLetterPublishingRecoverer(kafkaTemplate), new FixedBackOff(5000,3));
        // fixedBackOff(5000,3) : Bu, 5 saniyelik bir bekleme süresi ve 3 kez tekrar deneme ile yapılandırılmıştır.

        //DefaultErrorHandler, Kafka dinleyicisinin hata yönetim politikasını belirler.

        //DeadLetterPublishingRecoverer :Bu sınıf, bir mesaj retry edildikten sonra hâlâ işlenemiyorsa, onu "dead-letter-topic" adında başka bir Kafka konusuna (topic) otomatik olarak yayınlar.

        errorHandler.addNotRetryableExceptions(NotRetryableException.class); // , HttpServerErrorException.class
        errorHandler.addRetryableExceptions(RetryableException.class);
        ConcurrentKafkaListenerContainerFactory<String,Object> factory = new ConcurrentKafkaListenerContainerFactory<>();
        factory.setConsumerFactory(consumerFactory);
        factory.setCommonErrorHandler(errorHandler); // Hangi hata yönetimi yapılacak

        return factory;
    }


    @Bean
    KafkaTemplate<String,Object> kafkaTemplate(ProducerFactory<String,Object> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }

    @Bean
    ProducerFactory<String,Object> producerFactory() {
        Map<String, Object> config = new HashMap<>();
        config.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, env.getProperty("spring.kafka.consumer.bootstrap-servers"));
        config.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, org.apache.kafka.common.serialization.StringSerializer.class);
        config.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, org.springframework.kafka.support.serializer.JsonSerializer.class);
        return new DefaultKafkaProducerFactory<>(config);
    }
}


/*
ConcurrentKafkaListenerContainerFactory:
    @KafkaListener anotasyonu arka planda bir "listener container" oluşturur, ama bu container’ın nasıl çalışacağını bilmesi için bir KafkaListenerContainerFactory'ye ihtiyaç duyar. Spring Kafka da bunu default olarak arar:

    Varsayılan olarak şu ismi arar:
    kafkaListenerContainerFactory

    Özel ayar yapmak istiyorsan (ackMode, concurrency vs.),
    value veya key deserializer'ı özelse
    JSON deserialize edilen class'lar güvenlik gerektiriyorsa (trusted.packages gibi),
    Veya farklı bir listener factory kullanacaksan (birden çok varsa)
    */

