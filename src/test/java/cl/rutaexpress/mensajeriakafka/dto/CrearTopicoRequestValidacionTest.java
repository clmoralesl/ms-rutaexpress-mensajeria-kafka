package cl.rutaexpress.mensajeriakafka.dto;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validation;
import jakarta.validation.Validator;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class CrearTopicoRequestValidacionTest {

    private static Validator validator;

    @BeforeAll
    static void init() {
        validator = Validation.buildDefaultValidatorFactory().getValidator();
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "con espacio", "a/b", ".", ".."})
    void rechazaNombresInvalidos(String nombre) {
        Set<ConstraintViolation<CrearTopicoRequest>> errores = validator.validate(
                new CrearTopicoRequest(nombre, 1, 1, null, null));
        assertFalse(errores.isEmpty());
    }

    @Test
    void rechazaNombreDe250Caracteres() {
        Set<ConstraintViolation<CrearTopicoRequest>> errores = validator.validate(
                new CrearTopicoRequest("a".repeat(250), 1, 1, null, null));
        assertFalse(errores.isEmpty());
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 13})
    void rechazaParticionesFueraDeRango(int particiones) {
        Set<ConstraintViolation<CrearTopicoRequest>> errores = validator.validate(
                new CrearTopicoRequest("demo", particiones, 1, null, null));
        assertFalse(errores.isEmpty());
    }

    @Test
    void rechazaReplicasCeroYRetencionMenorA60000() {
        assertFalse(validator.validate(new CrearTopicoRequest("demo", 1, 0, null, null)).isEmpty());
        assertFalse(validator.validate(new CrearTopicoRequest("demo", 1, 1, 59999L, null)).isEmpty());
    }

    @Test
    void aceptaNombresValidos() {
        assertTrue(validator.validate(new CrearTopicoRequest("Demo_1.v-2", 3, 1, 60000L, "delete")).isEmpty());
        assertTrue(validator.validate(new CrearTopicoRequest("a".repeat(249), 1, 1, null, null)).isEmpty());
    }
}
