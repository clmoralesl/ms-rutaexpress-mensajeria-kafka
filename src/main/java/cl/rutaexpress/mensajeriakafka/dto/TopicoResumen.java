package cl.rutaexpress.mensajeriakafka.dto;

import java.util.Map;

public record TopicoResumen(
        String nombre,
        int particiones,
        int replicas,
        boolean protegido,
        Map<String, String> configuracion) {}
