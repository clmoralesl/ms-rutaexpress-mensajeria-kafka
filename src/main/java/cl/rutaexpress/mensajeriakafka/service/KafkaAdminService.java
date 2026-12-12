package cl.rutaexpress.mensajeriakafka.service;

import cl.rutaexpress.mensajeriakafka.dto.BrokerResumen;
import cl.rutaexpress.mensajeriakafka.dto.CrearTopicoRequest;
import cl.rutaexpress.mensajeriakafka.dto.GrupoResumen;
import cl.rutaexpress.mensajeriakafka.dto.ParticionDetalle;
import cl.rutaexpress.mensajeriakafka.dto.RetrasoParticion;
import cl.rutaexpress.mensajeriakafka.dto.TopicoDetalle;
import cl.rutaexpress.mensajeriakafka.dto.TopicoResumen;
import cl.rutaexpress.mensajeriakafka.exception.BrokerNoDisponibleException;
import cl.rutaexpress.mensajeriakafka.exception.NombreInvalidoException;
import cl.rutaexpress.mensajeriakafka.exception.RecursoNoEncontradoException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.ListTopicsOptions;
import org.apache.kafka.clients.admin.NewPartitions;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.Collection;
import java.util.Comparator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);
    private static final long TIMEOUT_SEGUNDOS = 11L;
    private static final int REINTENTOS_CONSISTENCIA = 3;
    private static final long ESPERA_REINTENTO_MS = 200L;

    private static final Pattern PATRON_NOMBRE_TOPICO = Pattern.compile("^[a-zA-Z0-9._-]{1,249}$");
    private static final Set<String> POLITICAS_LIMPIEZA_VALIDAS = Set.of(
            "delete", "compact", "compact,delete", "delete,compact"
    );
    private static final List<String> CLAVES_CONFIG_TOPICO = List.of(
            "retention.ms", "cleanup.policy", "min.insync.replicas", "max.message.bytes"
    );
    private static final List<String> CLAVES_CONFIG_BROKER = List.of(
            "default.replication.factor", "min.insync.replicas", "auto.create.topics.enable",
            "num.partitions", "log.retention.hours", "message.max.bytes", "delete.topic.enable"
    );

    private static final long RETENCION_MIN_MS = 60_000L;
    private static final long RETENCION_MAX_MS = 31_536_000_000L;
    private static final int MAX_MESSAGE_BYTES_MIN = 1_024;
    private static final int MAX_MESSAGE_BYTES_MAX = 1_048_588;
    private static final int MAX_PARTICIONES = 12;

    private final Admin admin;
    private final TopicosProtegidos topicosProtegidos;
    private final TraductorErroresKafka traductor;

    public KafkaAdminService(Admin admin) {
        this(admin, new TopicosProtegidos(), new TraductorErroresKafka());
    }

    @Autowired
    public KafkaAdminService(Admin admin, TopicosProtegidos topicosProtegidos, TraductorErroresKafka traductor) {
        this.admin = admin;
        this.topicosProtegidos = topicosProtegidos;
        this.traductor = traductor;
    }

    public List<TopicoResumen> listarTopicos() {
        Set<String> nombres = esperar(admin.listTopics(new ListTopicsOptions().listInternal(true)).names());
        if (nombres == null || nombres.isEmpty()) {
            return List.of();
        }
        List<String> ordenados = nombres.stream().sorted().toList();
        Map<String, TopicDescription> descripciones = esperar(admin.describeTopics(ordenados).allTopicNames());
        List<ConfigResource> recursos = ordenados.stream()
                .map(n -> new ConfigResource(ConfigResource.Type.TOPIC, n))
                .toList();
        Map<ConfigResource, Config> configs = esperar(admin.describeConfigs(recursos).all());

        List<TopicoResumen> resultado = new ArrayList<>();
        for (String nombre : ordenados) {
            TopicDescription desc = descripciones.get(nombre);
            if (desc == null) {
                continue;
            }
            int particiones = desc.partitions().size();
            int replicas = desc.partitions().isEmpty() ? 0 : desc.partitions().get(0).replicas().size();
            Map<String, String> configFiltrada = filtrarConfig(
                    configs.get(new ConfigResource(ConfigResource.Type.TOPIC, nombre)),
                    CLAVES_CONFIG_TOPICO
            );
            resultado.add(new TopicoResumen(
                    nombre,
                    particiones,
                    replicas,
                    topicosProtegidos.esProtegido(nombre),
                    configFiltrada
            ));
        }
        return resultado;
    }

    public TopicoDetalle obtenerTopico(String nombre) {
        validarNombreTopico(nombre);
        TopicDescription desc = describirTopico(nombre);
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        Map<ConfigResource, Config> configs = esperar(admin.describeConfigs(List.of(recurso)).all());
        Map<String, String> configFiltrada = filtrarConfig(configs.get(recurso), CLAVES_CONFIG_TOPICO);
        return construirDetalle(desc, configFiltrada);
    }

    public TopicoDetalle crearTopico(CrearTopicoRequest request) {
        validarNombreTopico(request.nombre());
        topicosProtegidos.validarNoProtegido(request.nombre());

        if (request.retencionMs() != null
                && (request.retencionMs() < RETENCION_MIN_MS || request.retencionMs() > RETENCION_MAX_MS)) {
            throw new NombreInvalidoException("retencionMs debe estar entre 60000 y 31536000000");
        }
        if (request.politicaLimpieza() != null && !request.politicaLimpieza().isBlank()
                && !POLITICAS_LIMPIEZA_VALIDAS.contains(request.politicaLimpieza().trim())) {
            throw new NombreInvalidoException("politicaLimpieza invalida; valores permitidos: delete, compact, compact,delete");
        }

        Collection<Node> nodos = esperar(admin.describeCluster().nodes());
        if (request.replicas() > nodos.size()) {
            throw new NombreInvalidoException(
                    "El factor de replicacion (" + request.replicas() + ") supera los brokers disponibles (" + nodos.size() + ")"
            );
        }

        Map<String, String> configs = new LinkedHashMap<>();
        configs.put("min.insync.replicas", String.valueOf(Math.min(2, request.replicas())));
        if (request.retencionMs() != null) {
            configs.put("retention.ms", String.valueOf(request.retencionMs()));
        }
        if (request.politicaLimpieza() != null && !request.politicaLimpieza().isBlank()) {
            configs.put("cleanup.policy", request.politicaLimpieza().trim());
        }

        NewTopic nuevo = new NewTopic(request.nombre(), request.particiones(), request.replicas().shortValue())
                .configs(configs);

        log.info("Operacion escritura Kafka: crear topico '{}' (particiones={}, replicas={})",
                request.nombre(), request.particiones(), request.replicas());
        esperar(admin.createTopics(List.of(nuevo)).all());

        return obtenerConReintento(request.nombre(), configs);
    }

    public TopicoDetalle modificarConfiguracion(String nombre, Map<String, String> configuraciones) {
        validarNombreTopico(nombre);
        topicosProtegidos.validarNoProtegido(nombre);
        if (configuraciones == null || configuraciones.isEmpty()) {
            throw new NombreInvalidoException("Debe indicar al menos una clave de configuracion");
        }

        TopicDescription desc = describirTopico(nombre);
        int factorReplicacion = desc.partitions().isEmpty() ? 1 : desc.partitions().get(0).replicas().size();

        List<AlterConfigOp> operaciones = new ArrayList<>();
        for (Map.Entry<String, String> entrada : configuraciones.entrySet()) {
            String clave = entrada.getKey();
            String valor = entrada.getValue();
            validarEntradaConfiguracion(clave, valor, factorReplicacion);
            operaciones.add(new AlterConfigOp(new ConfigEntry(clave, valor.trim()), AlterConfigOp.OpType.SET));
        }

        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
        log.info("Operacion escritura Kafka: modificar configuracion de topico '{}' (claves={})",
                nombre, configuraciones.keySet());
        esperar(admin.incrementalAlterConfigs(Map.of(recurso, operaciones)).all());

        return obtenerTopico(nombre);
    }

    public TopicoDetalle aumentarParticiones(String nombre, int nuevasParticiones) {
        validarNombreTopico(nombre);
        topicosProtegidos.validarNoProtegido(nombre);
        if (nuevasParticiones < 1 || nuevasParticiones > MAX_PARTICIONES) {
            throw new NombreInvalidoException("Las particiones deben estar entre 1 y " + MAX_PARTICIONES);
        }

        TopicDescription desc = describirTopico(nombre);
        int actuales = desc.partitions().size();
        if (nuevasParticiones <= actuales) {
            throw new NombreInvalidoException(
                    "El nuevo total de particiones (" + nuevasParticiones + ") debe ser mayor que el actual (" + actuales + ")"
            );
        }

        log.info("Operacion escritura Kafka: aumentar particiones de topico '{}' de {} a {}",
                nombre, actuales, nuevasParticiones);
        esperar(admin.createPartitions(Map.of(nombre, NewPartitions.increaseTo(nuevasParticiones))).all());

        return obtenerConReintento(nombre, Map.of());
    }

    public void eliminarTopico(String nombre) {
        validarNombreTopico(nombre);
        topicosProtegidos.validarNoProtegido(nombre);
        log.info("Operacion escritura Kafka: eliminar topico '{}'", nombre);
        esperar(admin.deleteTopics(List.of(nombre)).all());
    }

    public List<BrokerResumen> listarBrokers() {
        DescribeClusterResult cluster = admin.describeCluster();
        Collection<Node> nodos = esperar(cluster.nodes());
        Node controlador = esperar(cluster.controller());

        List<Node> ordenados = nodos.stream().sorted(Comparator.comparingInt(Node::id)).toList();
        List<ConfigResource> recursos = ordenados.stream()
                .map(n -> new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(n.id())))
                .toList();
        Map<ConfigResource, Config> configs = recursos.isEmpty()
                ? Map.of()
                : esperar(admin.describeConfigs(recursos).all());

        List<BrokerResumen> resultado = new ArrayList<>();
        for (Node nodo : ordenados) {
            ConfigResource recurso = new ConfigResource(ConfigResource.Type.BROKER, String.valueOf(nodo.id()));
            Map<String, String> configFiltrada = filtrarConfig(configs.get(recurso), CLAVES_CONFIG_BROKER);
            boolean esControlador = controlador != null && controlador.id() == nodo.id();
            resultado.add(new BrokerResumen(
                    nodo.id(),
                    nodo.host(),
                    nodo.port(),
                    nodo.rack(),
                    esControlador,
                    configFiltrada
            ));
        }
        return resultado;
    }

    public List<GrupoResumen> listarGrupos() {
        Collection<ConsumerGroupListing> listado = esperar(admin.listConsumerGroups().all());
        if (listado == null || listado.isEmpty()) {
            return List.of();
        }
        List<String> ids = listado.stream().map(ConsumerGroupListing::groupId).sorted().toList();
        Map<String, ConsumerGroupDescription> descripciones = esperar(admin.describeConsumerGroups(ids).all());

        List<GrupoResumen> resultado = new ArrayList<>();
        for (String groupId : ids) {
            ConsumerGroupDescription desc = descripciones.get(groupId);
            String estado = (desc != null && desc.state() != null) ? desc.state().toString() : "UNKNOWN";

            Map<TopicPartition, OffsetAndMetadata> confirmados = esperar(
                    admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata()
            );
            if (confirmados == null || confirmados.isEmpty()) {
                resultado.add(new GrupoResumen(groupId, estado, 0L, List.of()));
                continue;
            }

            Map<TopicPartition, OffsetSpec> consultaFinal = new LinkedHashMap<>();
            for (TopicPartition tp : confirmados.keySet()) {
                consultaFinal.put(tp, OffsetSpec.latest());
            }
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> finales = esperar(
                    admin.listOffsets(consultaFinal).all()
            );

            List<TopicPartition> particionesOrdenadas = confirmados.keySet().stream()
                    .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                    .toList();

            long retrasoTotal = 0L;
            List<RetrasoParticion> particiones = new ArrayList<>();
            for (TopicPartition tp : particionesOrdenadas) {
                OffsetAndMetadata oam = confirmados.get(tp);
                Long offsetConfirmado = (oam != null) ? oam.offset() : null;
                ListOffsetsResult.ListOffsetsResultInfo infoFinal = finales.get(tp);
                long offsetFinal = (infoFinal != null) ? infoFinal.offset() : 0L;
                Long retraso = (offsetConfirmado != null) ? Math.max(0L, offsetFinal - offsetConfirmado) : null;
                if (retraso != null) {
                    retrasoTotal += retraso;
                }
                particiones.add(new RetrasoParticion(
                        tp.topic(),
                        tp.partition(),
                        offsetConfirmado,
                        offsetFinal,
                        retraso
                ));
            }
            resultado.add(new GrupoResumen(groupId, estado, retrasoTotal, particiones));
        }
        return resultado;
    }

    private TopicDescription describirTopico(String nombre) {
        Map<String, TopicDescription> descripciones = esperar(admin.describeTopics(List.of(nombre)).allTopicNames());
        TopicDescription desc = descripciones != null ? descripciones.get(nombre) : null;
        if (desc == null) {
            throw new RecursoNoEncontradoException("El topico '" + nombre + "' no existe en Kafka");
        }
        return desc;
    }

    private TopicoDetalle obtenerConReintento(String nombre, Map<String, String> configRespaldo) {
        for (int intento = 0; intento < REINTENTOS_CONSISTENCIA; intento++) {
            try {
                return obtenerTopico(nombre);
            } catch (BrokerNoDisponibleException ex) {
                log.warn("Lectura posterior a escritura fallo para topico '{}'; se devuelve detalle de respaldo: {}",
                        nombre, ex.getMessage());
                return new TopicoDetalle(nombre, false, topicosProtegidos.esProtegido(nombre), List.of(), configRespaldo);
            } catch (RecursoNoEncontradoException ex) {
                if (intento == REINTENTOS_CONSISTENCIA - 1) {
                    return new TopicoDetalle(nombre, false, topicosProtegidos.esProtegido(nombre), List.of(), configRespaldo);
                }
                try {
                    Thread.sleep(ESPERA_REINTENTO_MS);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    return new TopicoDetalle(nombre, false, topicosProtegidos.esProtegido(nombre), List.of(), configRespaldo);
                }
            }
        }
        return new TopicoDetalle(nombre, false, topicosProtegidos.esProtegido(nombre), List.of(), configRespaldo);
    }

    private TopicoDetalle construirDetalle(TopicDescription desc, Map<String, String> configFiltrada) {
        List<ParticionDetalle> particiones = desc.partitions().stream()
                .sorted(Comparator.comparingInt(TopicPartitionInfo::partition))
                .map(p -> new ParticionDetalle(
                        p.partition(),
                        p.leader() != null ? p.leader().id() : null,
                        p.replicas().stream().map(Node::id).toList(),
                        p.isr().stream().map(Node::id).toList()
                ))
                .toList();
        return new TopicoDetalle(
                desc.name(),
                desc.isInternal(),
                topicosProtegidos.esProtegido(desc.name()),
                particiones,
                configFiltrada
        );
    }

    private Map<String, String> filtrarConfig(Config config, List<String> clavesPermitidas) {
        Map<String, String> filtrada = new LinkedHashMap<>();
        if (config == null) {
            return filtrada;
        }
        for (String clave : clavesPermitidas) {
            ConfigEntry entrada = config.get(clave);
            if (entrada != null && entrada.value() != null) {
                filtrada.put(clave, entrada.value());
            }
        }
        return filtrada;
    }

    private void validarNombreTopico(String nombre) {
        if (nombre == null || nombre.equals(".") || nombre.equals("..")
                || !PATRON_NOMBRE_TOPICO.matcher(nombre).matches()) {
            throw new NombreInvalidoException("Nombre de topico invalido");
        }
    }

    private void validarEntradaConfiguracion(String clave, String valor, int factorReplicacion) {
        if (clave == null || valor == null || valor.isBlank()) {
            throw new NombreInvalidoException("Clave o valor de configuracion invalido");
        }
        String limpio = valor.trim();
        switch (clave) {
            case "retention.ms" -> {
                long ms = parseLong(clave, limpio);
                if (ms < RETENCION_MIN_MS || ms > RETENCION_MAX_MS) {
                    throw new NombreInvalidoException("retention.ms debe estar entre 60000 y 31536000000");
                }
            }
            case "cleanup.policy" -> {
                if (!POLITICAS_LIMPIEZA_VALIDAS.contains(limpio)) {
                    throw new NombreInvalidoException("cleanup.policy invalida");
                }
            }
            case "min.insync.replicas" -> {
                int minIsr = parseInt(clave, limpio);
                if (minIsr < 1 || minIsr > factorReplicacion) {
                    throw new NombreInvalidoException(
                            "min.insync.replicas debe estar entre 1 y el factor de replicacion (" + factorReplicacion + ")"
                    );
                }
            }
            case "max.message.bytes" -> {
                int maxBytes = parseInt(clave, limpio);
                if (maxBytes < MAX_MESSAGE_BYTES_MIN || maxBytes > MAX_MESSAGE_BYTES_MAX) {
                    throw new NombreInvalidoException("max.message.bytes debe estar entre 1024 y 1048588");
                }
            }
            default -> throw new NombreInvalidoException("Clave de configuracion no permitida: " + clave);
        }
    }

    private long parseLong(String clave, String valor) {
        try {
            return Long.parseLong(valor);
        } catch (NumberFormatException ex) {
            throw new NombreInvalidoException("Valor numerico invalido para " + clave);
        }
    }

    private int parseInt(String clave, String valor) {
        try {
            return Integer.parseInt(valor);
        } catch (NumberFormatException ex) {
            throw new NombreInvalidoException("Valor entero invalido para " + clave);
        }
    }

    private <T> T esperar(KafkaFuture<T> futuro) {
        try {
            return futuro.get(TIMEOUT_SEGUNDOS, TimeUnit.SECONDS);
        } catch (InterruptedException | ExecutionException | TimeoutException ex) {
            throw traductor.traducir(ex);
        }
    }
}
