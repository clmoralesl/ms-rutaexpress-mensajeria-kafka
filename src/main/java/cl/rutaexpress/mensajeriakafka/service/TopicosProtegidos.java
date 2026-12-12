package cl.rutaexpress.mensajeriakafka.service;

import cl.rutaexpress.mensajeriakafka.exception.RecursoProtegidoException;
import org.springframework.stereotype.Component;

import java.util.Locale;
import java.util.Set;

@Component
public class TopicosProtegidos {

    private static final Set<String> TOPICOS_EXACTOS = Set.of(
            "shipments.events",
            "audit.timeline"
    );

    public boolean esProtegido(String nombre) {
        if (nombre == null || nombre.isBlank()) {
            return false;
        }
        String normalizado = nombre.trim().toLowerCase(Locale.ROOT);
        return TOPICOS_EXACTOS.contains(normalizado)
                || normalizado.endsWith(".dlt")
                || normalizado.startsWith("__");
    }

    public void validarNoProtegido(String nombre) {
        if (esProtegido(nombre)) {
            throw new RecursoProtegidoException(
                    "El topico '" + nombre + "' esta protegido y no admite operaciones de escritura"
            );
        }
    }
}
