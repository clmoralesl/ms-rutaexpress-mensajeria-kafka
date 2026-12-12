package cl.rutaexpress.mensajeriakafka.exception;

public class RecursoExistenteException extends RuntimeException {
    public RecursoExistenteException(String message) {
        super(message);
    }
}
