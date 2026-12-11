package com.campuslab.report;

import com.campuslab.report.messaging.BookingsEventListener;
import com.campuslab.report.messaging.EventoInvalidoException;
import com.campuslab.report.repository.ReservaSnapshotRepository;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.listener.CommonErrorHandler;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.test.context.ActiveProfiles;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Carga el contexto completo con el perfil "test" (H2 en memoria, sin
 * Kafka) y ejercita el listener directamente, sin pasar por el broker.
 */
@SpringBootTest
@ActiveProfiles("test")
class MsCampuslabReportApplicationTests {

    @Autowired
    private BookingsEventListener listener;

    @Autowired
    private ReservaSnapshotRepository repository;

    @Autowired
    private CommonErrorHandler errorHandler;

    @Autowired
    private NewTopic dlt;

    @Test
    void contextLoads() {
        assertThat(listener).isNotNull();
        assertThat(repository.contarPorEstado()).isNotNull();
        assertThat(errorHandler).isInstanceOf(DefaultErrorHandler.class);
        assertThat(dlt.name()).isEqualTo("bookings.events.report-svc.DLT");
    }

    @Test
    void eventoMasNuevoActualizaElSnapshotYUnoViejoNoLoPisa() {
        listener.onMessage(registro(evento("e-2", "2026-10-19T12:00:00Z", "APROBADA")));
        listener.onMessage(registro(evento("e-1", "2026-10-19T10:00:00Z", "SOLICITADA"))); // llega atrasado

        assertThat(repository.findById(77L)).hasValueSatisfying(s -> {
            assertThat(s.getEstadoActual()).isEqualTo("APROBADA");
            assertThat(s.getUltimoEventType()).isEqualTo("RESERVA_APROBADA");
        });
    }

    @Test
    void payloadSinEstado_esRechazadoParaQueVayaALaDlt() {
        String sinEstado = """
                {"type":"RESERVA_CREADA","eventId":"e-x","timestamp":"2026-10-19T10:00:00Z",
                 "payload":{"reservaId":78}}
                """;

        assertThatThrownBy(() -> listener.onMessage(registro(sinEstado)))
                .isInstanceOf(EventoInvalidoException.class)
                .hasMessageContaining("estado");
        assertThat(repository.findById(78L)).isEmpty();
    }

    private static String evento(String id, String timestamp, String estado) {
        return """
                {"type":"RESERVA_%s","eventId":"%s","timestamp":"%s",
                 "payload":{"reservaId":77,"recursoId":3,"usuarioSolicitanteId":9,"estado":"%s"}}
                """.formatted(estado, id, timestamp, estado);
    }

    private static ConsumerRecord<String, String> registro(String valor) {
        return new ConsumerRecord<>("bookings.events", 0, 0L, "77", valor);
    }
}
