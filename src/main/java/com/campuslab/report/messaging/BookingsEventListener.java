package com.campuslab.report.messaging;

import com.campuslab.report.dto.event.ReservaEventPayloadDTO;
import com.campuslab.report.service.ReservaSnapshotService;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

/**
 * Adaptador de mensajeria: consume bookings.events (consumer group
 * report-svc, independiente de audit-svc: ambos reciben todos los eventos),
 * convierte el mensaje en DTO tipado y validado, y delega en
 * {@link ReservaSnapshotService}. Los errores se propagan al
 * DefaultErrorHandler de KafkaConsumerConfig (reintentos + DLT).
 */
@Component
@RequiredArgsConstructor
@Slf4j
public class BookingsEventListener {

    private final EventParser parser;
    private final ReservaSnapshotService snapshotService;

    @KafkaListener(
            id = "report-bookings-events",
            topics = "${campuslab.kafka.topics.bookings-events}",
            groupId = "${spring.kafka.consumer.group-id}",
            autoStartup = "${campuslab.kafka.listener.auto-startup:true}")
    public void onMessage(ConsumerRecord<String, String> record) {
        EventParser.EventoRecibido<ReservaEventPayloadDTO> evento;
        try {
            evento = parser.parsear(record.value(), ReservaEventPayloadDTO.class);
        } catch (EventoInvalidoException ex) {
            log.error("Mensaje invalido en {}-{}@{} (key={}), se envia a la DLT: {}",
                    record.topic(), record.partition(), record.offset(), record.key(), ex.getMessage());
            throw ex;
        }

        log.debug("Procesando {} ({}) desde {}-{}@{}", evento.envelope().type(), evento.envelope().eventId(),
                record.topic(), record.partition(), record.offset());
        snapshotService.aplicarEvento(evento.envelope(), evento.payload());
    }
}
