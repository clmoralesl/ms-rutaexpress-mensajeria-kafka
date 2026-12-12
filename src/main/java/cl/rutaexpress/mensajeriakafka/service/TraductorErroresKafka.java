package cl.rutaexpress.mensajeriakafka.service;

import cl.rutaexpress.mensajeriakafka.exception.BrokerNoDisponibleException;
import cl.rutaexpress.mensajeriakafka.exception.NombreInvalidoException;
import cl.rutaexpress.mensajeriakafka.exception.RecursoExistenteException;
import cl.rutaexpress.mensajeriakafka.exception.RecursoNoEncontradoException;
import org.apache.kafka.common.errors.InvalidConfigurationException;
import org.apache.kafka.common.errors.InvalidPartitionsException;
import org.apache.kafka.common.errors.InvalidReplicationFactorException;
import org.apache.kafka.common.errors.InvalidRequestException;
import org.apache.kafka.common.errors.InvalidTopicException;
import org.apache.kafka.common.errors.NotControllerException;
import org.apache.kafka.common.errors.PolicyViolationException;
import org.apache.kafka.common.errors.RetriableException;
import org.apache.kafka.common.errors.TopicExistsException;
import org.apache.kafka.common.errors.UnknownTopicOrPartitionException;
import org.springframework.stereotype.Component;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;

@Component
public class TraductorErroresKafka {

    public RuntimeException traducir(Throwable ex) {
        Throwable causa = (ex instanceof ExecutionException && ex.getCause() != null)
                ? ex.getCause()
                : ex;

        if (causa instanceof InterruptedException) {
            Thread.currentThread().interrupt();
            return new BrokerNoDisponibleException("Operacion interrumpida al comunicarse con el cluster Kafka", causa);
        }

        // UnknownTopicOrPartitionException hereda de RetriableException; debe evaluarse antes que el 503.
        if (causa instanceof UnknownTopicOrPartitionException) {
            return new RecursoNoEncontradoException("El topico o particion solicitada no existe en Kafka");
        }

        if (causa instanceof TopicExistsException) {
            return new RecursoExistenteException("El topico ya existe en el cluster Kafka");
        }

        if (causa instanceof InvalidConfigurationException
                || causa instanceof InvalidRequestException
                || causa instanceof InvalidPartitionsException
                || causa instanceof InvalidReplicationFactorException
                || causa instanceof InvalidTopicException
                || causa instanceof PolicyViolationException) {
            return new NombreInvalidoException("Solicitud rechazada por Kafka: " + causa.getMessage());
        }

        if (causa instanceof org.apache.kafka.common.errors.TimeoutException
                || causa instanceof TimeoutException
                || causa instanceof NotControllerException
                || causa instanceof RetriableException) {
            return new BrokerNoDisponibleException("El cluster Kafka no esta disponible o supero el tiempo de espera", causa);
        }

        return new IllegalStateException("Error inesperado al operar sobre el cluster Kafka", causa);
    }
}
