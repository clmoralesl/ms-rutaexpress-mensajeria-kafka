package cl.rutaexpress.mensajeriakafka.dto;

import java.util.List;
import java.util.Map;

public record TopicoDetalle(
        String nombre,
        boolean interno,
        boolean protegido,
        List<ParticionDetalle> particiones,
        Map<String, String> configuracion) {}
