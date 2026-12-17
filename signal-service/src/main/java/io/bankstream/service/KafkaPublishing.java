package io.bankstream.service;

import org.apache.kafka.clients.producer.KafkaProducer;
import org.springframework.boot.autoconfigure.condition.ConditionalOnExpression;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration(proxyBeanMethods = false)
@ConditionalOnExpression("${signals.kafka.enabled:true} || ${signals.graph.enabled:false}")
class KafkaPublishing {
    @Bean(destroyMethod = "close")
    KafkaProducer<String, String> signalProducer(KafkaSettings settings) {
        return new KafkaProducer<>(settings.producerProperties());
    }
}
