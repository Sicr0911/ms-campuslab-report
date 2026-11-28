package com.campuslab.report.service;

import com.campuslab.report.dto.event.ReservaEventPayloadDTO;
import com.campuslab.report.messaging.EventEnvelope;
import com.campuslab.report.model.ReservaSnapshot;
import com.campuslab.report.repository.ReservaSnapshotRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

/**
 * Logica de dominio de report: mantiene REPORT_RESERVA_SNAPSHOTS (una fila
 * por reserva con su estado mas reciente), que es lo que consultan los
 * endpoints de KPIs. No conoce topicos ni offsets.
 *
 * Idempotente y tolerante al desorden: solo aplica el evento si es mas nuevo
 * que el ultimo aplicado a esa reserva, asi una reentrega de Kafka
 * (at-least-once) o un evento atrasado no pisa un estado posterior.
 */
@Service
@RequiredArgsConstructor
@Slf4j
public class ReservaSnapshotService {

    private final ReservaSnapshotRepository repository;

    /** @return true si el snapshot se actualizo, false si el evento era viejo o repetido */
    @Transactional
    public boolean aplicarEvento(EventEnvelope envelope, ReservaEventPayloadDTO payload) {
        Long reservaId = payload.reservaId();

        ReservaSnapshot snapshot = repository.findById(reservaId).orElseGet(() -> {
            ReservaSnapshot nuevo = new ReservaSnapshot();
            nuevo.setReservaId(reservaId);
            nuevo.setFechaCreacion(envelope.timestamp());
            return nuevo;
        });

        if (snapshot.getUltimoEventoEn() != null && !envelope.timestamp().isAfter(snapshot.getUltimoEventoEn())) {
            log.info("Evento {} de la reserva {} no es mas nuevo que el ultimo aplicado, se descarta.",
                    envelope.eventId(), reservaId);
            return false;
        }

        snapshot.setRecursoId(payload.recursoId());
        snapshot.setUsuarioId(payload.usuarioSolicitanteId());
        snapshot.setEstadoActual(payload.estado());
        snapshot.setUltimoEventType(envelope.type());
        snapshot.setUltimoEventoEn(envelope.timestamp());

        repository.save(snapshot);
        log.info("Snapshot de la reserva {} actualizado a {} (evento {})",
                reservaId, payload.estado(), envelope.eventId());
        return true;
    }
}
