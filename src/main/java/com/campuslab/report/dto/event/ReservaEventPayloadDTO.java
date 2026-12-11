package com.campuslab.report.dto.event;

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Positive;

import java.time.LocalDateTime;

/**
 * Payload tipado de bookings.events (contrato publicado por
 * ms-campuslab-bookings). Ignora campos desconocidos para que bookings pueda
 * agregar datos sin romper a este consumidor.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record ReservaEventPayloadDTO(
        @NotNull @Positive Long reservaId,
        Long recursoId,
        Long usuarioSolicitanteId,
        @NotBlank String estado,
        LocalDateTime fechaInicio,
        LocalDateTime fechaFin,
        Long aprobadoPor,
        LocalDateTime fechaAprobacion,
        String motivoCancelacion
) {
}
