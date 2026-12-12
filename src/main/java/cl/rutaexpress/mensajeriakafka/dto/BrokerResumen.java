package cl.rutaexpress.mensajeriakafka.dto;

import java.util.Map;

public record BrokerResumen(
        int id,
        String host,
        int puerto,
        String rack,
        boolean controlador,
        Map<String, String> configuracion) {}
