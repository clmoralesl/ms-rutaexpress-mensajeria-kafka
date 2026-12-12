package cl.rutaexpress.mensajeriakafka.dto;

import java.util.List;

public record ParticionDetalle(
        int particion,
        Integer lider,
        List<Integer> replicas,
        List<Integer> isr) {}
