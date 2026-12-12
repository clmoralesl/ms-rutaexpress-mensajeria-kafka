package cl.rutaexpress.mensajeriakafka.exception;

public class BrokerNoDisponibleException extends RuntimeException {
    public BrokerNoDisponibleException(String message) {
        super(message);
    }

    public BrokerNoDisponibleException(String message, Throwable cause) {
        super(message, cause);
    }
}
