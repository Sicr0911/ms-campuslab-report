package com.campuslab.report.config;

import com.campuslab.report.messaging.EventoInvalidoException;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.kafka.listener.RetryListener;
import org.springframework.kafka.support.ExponentialBackOffWithMaxRetries;

/**
 * Manejo de errores y DLT del consumidor de report. El cliente consumidor lo
 * arma Spring Boot desde spring.kafka.* (application.yml) y conecta solo el
 * {@link DefaultErrorHandler} de abajo al container factory.
 *
 * <ol>
 *   <li>{@link EventoInvalidoException}: sin reintentos, directo a la DLT.</li>
 *   <li>Otros errores (ej. Oracle caido): 3 reintentos con backoff
 *       exponencial (1 s, 2 s, 4 s), registrados en el log.</li>
 *   <li>Agotados los reintentos: bookings.events.report-svc.DLT, con los
 *       headers kafka_dlt-* del mensaje original.</li>
 * </ol>
 */
@Configuration
@Slf4j
public class KafkaConsumerConfig {

    @Bean
    public DefaultErrorHandler kafkaErrorHandler(KafkaTemplate<?, ?> kafkaTemplate,
                                                 @Value("${spring.kafka.consumer.group-id}") String groupId,
                                                 @Value("${campuslab.kafka.retry.max-attempts:3}") int maxReintentos,
                                                 @Value("${campuslab.kafka.retry.initial-interval-ms:1000}") long intervaloInicial) {

        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(kafkaTemplate,
                (record, ex) -> new TopicPartition(dltDe(record.topic(), groupId), -1));

        ExponentialBackOffWithMaxRetries backOff = new ExponentialBackOffWithMaxRetries(maxReintentos);
        backOff.setInitialInterval(intervaloInicial);
        backOff.setMultiplier(2.0);
        backOff.setMaxInterval(10_000L);

        DefaultErrorHandler handler = new DefaultErrorHandler(recoverer, backOff);
        handler.addNotRetryableExceptions(EventoInvalidoException.class);
        handler.setRetryListeners(new RetryListener() {
            @Override
            public void failedDelivery(ConsumerRecord<?, ?> record, Exception ex, int intento) {
                log.warn("Intento {} fallido de {}-{}@{} (key={}, max {} reintentos): {}", intento,
                        record.topic(), record.partition(), record.offset(), record.key(), maxReintentos, causaRaiz(ex));
            }

            @Override
            public void recovered(ConsumerRecord<?, ?> record, Exception ex) {
                log.error("Mensaje {}-{}@{} (key={}) enviado a {}: {}", record.topic(), record.partition(),
                        record.offset(), record.key(), dltDe(record.topic(), groupId), causaRaiz(ex));
            }

            @Override
            public void recoveryFailed(ConsumerRecord<?, ?> record, Exception original, Exception failure) {
                log.error("No se pudo enviar {}-{}@{} a la DLT; se reintentara: {}", record.topic(),
                        record.partition(), record.offset(), causaRaiz(failure));
            }
        });
        return handler;
    }

    @Bean
    public NewTopic bookingsEventsDlt(@Value("${campuslab.kafka.topics.bookings-events}") String topico,
                                      @Value("${spring.kafka.consumer.group-id}") String groupId,
                                      @Value("${campuslab.kafka.dlt.replicas:3}") short replicas,
                                      @Value("${campuslab.kafka.dlt.retention-ms:1209600000}") long retencion) {
        return TopicBuilder.name(dltDe(topico, groupId))
                .partitions(1)
                .replicas(replicas)
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .config(TopicConfig.RETENTION_MS_CONFIG, String.valueOf(retencion))
                .build();
    }

    static String dltDe(String topico, String groupId) {
        return topico + "." + groupId + ".DLT";
    }

    private static String causaRaiz(Throwable ex) {
        Throwable actual = ex;
        while (actual.getCause() != null && actual.getCause() != actual) {
            actual = actual.getCause();
        }
        return actual.getClass().getSimpleName() + ": " + actual.getMessage();
    }
}
