package cl.rutaexpress.mensajeriakafka.exception;

public class NombreInvalidoException extends RuntimeException {
    public NombreInvalidoException(String message) {
        super(message);
    }
}
