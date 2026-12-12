package cl.rutaexpress.mensajeriakafka.service;

import cl.rutaexpress.mensajeriakafka.exception.BrokerNoDisponibleException;
import cl.rutaexpress.mensajeriakafka.exception.NombreInvalidoException;
import cl.rutaexpress.mensajeriakafka.exception.RecursoExistenteException;
import cl.rutaexpress.mensajeriakafka.exception.RecursoNoEncontradoException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.junit.jupiter.api.Test;

import java.util.concurrent.ExecutionException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class TraductorErroresKafkaTest {

    private final TraductorErroresKafka traductor = new TraductorErroresKafka();

    @Test
    void topicoDesconocidoEsNoEncontradoAunqueSeaReintentable() {
        assertInstanceOf(RecursoNoEncontradoException.class,
                traductor.traducir(new ExecutionException(new UnknownTopicOrPartitionException("x"))));
    }

    @Test
    void traduceElResto() {
        assertInstanceOf(RecursoExistenteException.class,
                traductor.traducir(new ExecutionException(new TopicExistsException("x"))));
        assertInstanceOf(NombreInvalidoException.class,
                traductor.traducir(new ExecutionException(new InvalidConfigurationException("x"))));
        assertInstanceOf(BrokerNoDisponibleException.class,
                traductor.traducir(new ExecutionException(new org.apache.kafka.common.errors.TimeoutException("x"))));
        assertInstanceOf(BrokerNoDisponibleException.class,
                traductor.traducir(new java.util.concurrent.TimeoutException()));
    }

    @Test
    void interrupcionDevuelve503YRestauraInterrupcion() {
        try {
            RuntimeException ex = traductor.traducir(new InterruptedException("interrumpido"));
            assertInstanceOf(BrokerNoDisponibleException.class, ex);
            assertTrue(Thread.currentThread().isInterrupted());
        } finally {
            Thread.interrupted();
        }
    }

    @Test
    void errorDesconocidoNoFiltraMensajeInterno() {
        RuntimeException ex = traductor.traducir(new ExecutionException(new RuntimeException("secreto-interno")));
        assertFalse(ex.getMessage().contains("secreto-interno"));
        assertEquals("secreto-interno", ex.getCause().getMessage());
    }
}
