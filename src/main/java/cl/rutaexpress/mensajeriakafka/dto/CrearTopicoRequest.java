package cl.rutaexpress.mensajeriakafka.dto;

import jakarta.validation.constraints.AssertTrue;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

public record CrearTopicoRequest(
        @NotBlank @Size(max = 249) @Pattern(regexp = "^[a-zA-Z0-9._-]+$") String nombre,
        @NotNull @Min(1) @Max(12) Integer particiones,
        @NotNull @Min(1) @Max(32767) Integer replicas,
        @Min(60000) Long retencionMs,
        String politicaLimpieza) {
    @AssertTrue(message = "no puede ser '.' ni '..'")
    public boolean isNombreValido() {
        return nombre == null || !(nombre.equals(".") || nombre.equals(".."));
    }
}
