package com.campuslab.report.messaging;

import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.stream.Collectors;

/**
 * Convierte el JSON recibido de Kafka en el sobre + payload tipado y valida
 * ambos con Bean Validation. Cualquier problema se reporta como
 * {@link EventoInvalidoException} (no reintentable -> DLT).
 */
@Component
@RequiredArgsConstructor
public class EventParser {

    private final ObjectMapper objectMapper;
    private final Validator validator;

    public <T> EventoRecibido<T> parsear(String json, Class<T> tipoPayload) {
        if (json == null || json.isBlank()) {
            throw new EventoInvalidoException("Mensaje vacio");
        }

        EventEnvelope envelope;
        T payload;
        try {
            envelope = objectMapper.readValue(json, EventEnvelope.class);
            validar(envelope, "sobre del evento");
            payload = objectMapper.treeToValue(envelope.payload(), tipoPayload);
        } catch (EventoInvalidoException ex) {
            throw ex;
        } catch (Exception ex) {
            throw new EventoInvalidoException("JSON invalido: " + ex.getMessage(), ex);
        }
        if (payload == null) {
            throw new EventoInvalidoException("El evento " + envelope.eventId() + " no trae payload");
        }
        validar(payload, "payload " + tipoPayload.getSimpleName());
        return new EventoRecibido<>(envelope, payload);
    }

    private void validar(Object objeto, String que) {
        Set<ConstraintViolation<Object>> errores = validator.validate(objeto);
        if (!errores.isEmpty()) {
            String detalle = errores.stream()
                    .map(v -> v.getPropertyPath() + " " + v.getMessage())
                    .sorted()
                    .collect(Collectors.joining(", "));
            throw new EventoInvalidoException(que + " invalido: " + detalle);
        }
    }

    public record EventoRecibido<T>(EventEnvelope envelope, T payload) {
    }
}
