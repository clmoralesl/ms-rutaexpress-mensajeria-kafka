package cl.rutaexpress.mensajeriakafka.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotNull;

public record AumentarParticionesRequest(@NotNull @Min(1) @Max(12) Integer particiones) {}
