package cl.rutaexpress.mensajeriakafka.dto;

public record RetrasoParticion(
        String topico,
        int particion,
        Long offsetConfirmado,
        long offsetFinal,
        Long retraso) {}
