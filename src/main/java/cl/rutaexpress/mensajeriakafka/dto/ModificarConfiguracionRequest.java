package cl.rutaexpress.mensajeriakafka.dto;

import jakarta.validation.constraints.NotEmpty;

import java.util.Map;

public record ModificarConfiguracionRequest(@NotEmpty Map<String, String> configuraciones) {}
