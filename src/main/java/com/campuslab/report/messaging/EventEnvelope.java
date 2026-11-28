package com.campuslab.report.messaging;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.databind.JsonNode;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;

import java.time.Instant;

/**
 * Sobre comun de evento publicado por bookings a Kafka (topico bookings.events),
 * con el mismo formato que el resto de los productores del proyecto. El
 * payload se convierte al DTO tipado en EventParser.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record EventEnvelope(
        @NotBlank String type,
        @NotBlank String eventId,
        @NotNull Instant timestamp,
        String traceId,
        String correlationId,
        @NotNull JsonNode payload
) {
}
