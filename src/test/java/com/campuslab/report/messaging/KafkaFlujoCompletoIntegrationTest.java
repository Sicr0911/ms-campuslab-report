package com.campuslab.report.messaging;

import com.campuslab.report.repository.ReservaSnapshotRepository;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

/**
 * Prueba de integracion REAL de report: broker Kafka embebido + listener
 * arrancado + H2. Los eventos validos actualizan el snapshot (respetando el
 * orden) y los invalidos van a bookings.events.report-svc.DLT.
 */
@SpringBootTest(properties = {
        "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}",
        "campuslab.kafka.listener.auto-startup=true",
        "spring.kafka.admin.auto-create=true",
        "campuslab.kafka.dlt.replicas=1",
        "campuslab.kafka.retry.initial-interval-ms=200"
})
@ActiveProfiles("test")
@EmbeddedKafka(partitions = 3, topics = "bookings.events")
@DirtiesContext
class KafkaFlujoCompletoIntegrationTest {

    @Autowired
    private EmbeddedKafkaBroker broker;

    @Autowired
    private ReservaSnapshotRepository repository;

    @Test
    void eventosValidosActualizanKpisEInvalidosVanALaDlt() throws Exception {
        try (KafkaProducer<String, String> producer = new KafkaProducer<>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class))) {
            producer.send(new ProducerRecord<>("bookings.events", "50", "{roto")).get();
            producer.send(new ProducerRecord<>("bookings.events", "51", evento("r1", 51, "SOLICITADA", "10:00"))).get();
            producer.send(new ProducerRecord<>("bookings.events", "51", evento("r2", 51, "APROBADA", "11:00"))).get();
            producer.send(new ProducerRecord<>("bookings.events", "51", evento("r3", 51, "EN_USO", "12:00"))).get();
        }

        await().atMost(Duration.ofSeconds(60)).untilAsserted(() ->
                assertThat(repository.findById(51L)).hasValueSatisfying(s ->
                        assertThat(s.getEstadoActual()).isEqualTo("EN_USO")));
        repository.findById(51L).ifPresent(s -> System.out.println("[EVIDENCIA] snapshot reserva 51: estado="
                + s.getEstadoActual() + " ultimoEvento=" + s.getUltimoEventType()));

        List<ConsumerRecord<String, String>> dlt = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(Map.of(
                ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, broker.getBrokersAsString(),
                ConsumerConfig.GROUP_ID_CONFIG, "it-lector-dlt",
                ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest",
                ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class,
                ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class))) {
            consumer.subscribe(List.of("bookings.events.report-svc.DLT"));
            await().atMost(Duration.ofSeconds(60)).until(() -> {
                consumer.poll(Duration.ofMillis(500)).forEach(dlt::add);
                return !dlt.isEmpty();
            });
        }
        ConsumerRecord<String, String> r = dlt.get(0);
        String causa = new String(r.headers().lastHeader("kafka_dlt-exception-cause-fqcn").value(), StandardCharsets.UTF_8);
        System.out.println("[EVIDENCIA] DLT " + r.topic() + " key=" + r.key() + " value=" + r.value() + " causa=" + causa);
        assertThat(r.key()).isEqualTo("50");
        assertThat(causa).endsWith("EventoInvalidoException");
    }

    private static String evento(String id, long reservaId, String estado, String hora) {
        return """
                {"type":"RESERVA_%s","eventId":"%s","timestamp":"2026-11-28T%s:00Z",
                 "payload":{"reservaId":%d,"recursoId":3,"usuarioSolicitanteId":9,"estado":"%s"}}
                """.formatted(estado, id, hora, reservaId, estado);
    }
}
