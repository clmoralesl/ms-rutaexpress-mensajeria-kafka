package cl.rutaexpress.mensajeriakafka.dto;

import java.util.List;

public record GrupoResumen(
        String grupo,
        String estado,
        long retrasoTotal,
        List<RetrasoParticion> particiones) {}
