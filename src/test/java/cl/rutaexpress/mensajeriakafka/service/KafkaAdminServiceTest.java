package cl.rutaexpress.mensajeriakafka.service;

import cl.rutaexpress.mensajeriakafka.dto.CrearTopicoRequest;
import cl.rutaexpress.mensajeriakafka.dto.GrupoResumen;
import cl.rutaexpress.mensajeriakafka.dto.RetrasoParticion;
import cl.rutaexpress.mensajeriakafka.dto.TopicoDetalle;
import cl.rutaexpress.mensajeriakafka.exception.NombreInvalidoException;
import cl.rutaexpress.mensajeriakafka.exception.RecursoProtegidoException;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.AlterConfigsResult;
import org.apache.kafka.clients.admin.Config;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.ConsumerGroupDescription;
import org.apache.kafka.clients.admin.ConsumerGroupListing;
import org.apache.kafka.clients.admin.CreateTopicsResult;
import org.apache.kafka.clients.admin.DeleteTopicsResult;
import org.apache.kafka.clients.admin.DescribeClusterResult;
import org.apache.kafka.clients.admin.DescribeConfigsResult;
import org.apache.kafka.clients.admin.DescribeConsumerGroupsResult;
import org.apache.kafka.clients.admin.DescribeTopicsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupOffsetsResult;
import org.apache.kafka.clients.admin.ListConsumerGroupsResult;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.TopicDescription;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.ConsumerGroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.internals.KafkaFutureImpl;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;

import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.anyCollection;
import static org.mockito.ArgumentMatchers.anyMap;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class KafkaAdminServiceTest {

    private final Admin admin = mock(Admin.class);
    private final KafkaAdminService servicio = new KafkaAdminService(admin);

    @ParameterizedTest
    @ValueSource(strings = {"shipments.events", "audit.timeline", "shipments.events.DLT",
            "otro.dlt", "__consumer_offsets", "SHIPMENTS.EVENTS"})
    void escriturasSobreProtegidoNoLleganAKafka(String nombre) {
        assertThrows(RecursoProtegidoException.class, () -> servicio.eliminarTopico(nombre));
        assertThrows(RecursoProtegidoException.class,
                () -> servicio.modificarConfiguracion(nombre, Map.of("retention.ms", "60000")));
        assertThrows(RecursoProtegidoException.class, () -> servicio.aumentarParticiones(nombre, 6));
        assertThrows(RecursoProtegidoException.class,
                () -> servicio.crearTopico(new CrearTopicoRequest(nombre, 1, 1, null, null)));
        verifyNoInteractions(admin);
    }

    @ParameterizedTest
    @CsvSource({"segment.ms,1000", "retention.ms,59999", "retention.ms,abc", "retention.ms,31536000001",
            "cleanup.policy,borrar", "min.insync.replicas,0", "min.insync.replicas,4",
            "max.message.bytes,1023", "max.message.bytes,1048589"})
    void configuracionInvalidaNoSeAplica(String clave, String valor) {
        describir("demo", 3, 3);
        Map<String, String> cambios = new LinkedHashMap<>();
        cambios.put("cleanup.policy", "delete");
        cambios.put(clave, valor);
        assertThrows(NombreInvalidoException.class, () -> servicio.modificarConfiguracion("demo", cambios));
        verify(admin, never()).incrementalAlterConfigs(anyMap());
    }

    @ParameterizedTest
    @ValueSource(ints = {2, 3})
    void noReduceNiRepiteParticiones(int solicitadas) {
        describir("demo", 3, 3);
        assertThrows(NombreInvalidoException.class, () -> servicio.aumentarParticiones("demo", solicitadas));
        verify(admin, never()).createPartitions(anyMap());
    }

    @Test
    void replicasMayoresQueBrokersSeRechazan() {
        DescribeClusterResult cluster = mock(DescribeClusterResult.class);
        List<Node> nodos = List.of(new Node(1, "a", 1), new Node(2, "b", 1), new Node(3, "c", 1));
        when(cluster.nodes()).thenReturn(KafkaFuture.completedFuture(nodos));
        when(admin.describeCluster()).thenReturn(cluster);
        assertThrows(NombreInvalidoException.class,
                () -> servicio.crearTopico(new CrearTopicoRequest("demo", 1, 4, null, null)));
        verify(admin, never()).createTopics(anyCollection());
    }

    @Test
    void politicaLimpiezaInvalidaEnCreacionSeRechaza() {
        assertThrows(NombreInvalidoException.class,
                () -> servicio.crearTopico(new CrearTopicoRequest("demo", 1, 1, null, "borrar")));
        verify(admin, never()).createTopics(anyCollection());
    }

    @Test
    void retrasoNuloSinOffsetConfirmadoYSumaSoloConocidos() {
        TopicPartition p0 = new TopicPartition("t", 0);
        TopicPartition p1 = new TopicPartition("t", 1);
        Map<TopicPartition, OffsetAndMetadata> confirmados = new HashMap<>();
        confirmados.put(p0, new OffsetAndMetadata(7));
        confirmados.put(p1, null);
        simularGrupo("g", confirmados, Map.of(p0, 10L, p1, 5L));

        GrupoResumen grupo = servicio.listarGrupos().get(0);

        assertEquals(3L, grupo.retrasoTotal());
        RetrasoParticion sinConfirmar = grupo.particiones().stream()
                .filter(p -> p.particion() == 1).findFirst().orElseThrow();
        assertNull(sinConfirmar.retraso());
        assertNull(sinConfirmar.offsetConfirmado());
    }

    @Test
    @SuppressWarnings("unchecked")
    void crearTopicoCapturaNewTopicYMinIsrUnoConUnaReplica() {
        DescribeClusterResult cluster = mock(DescribeClusterResult.class);
        List<Node> nodos = List.of(new Node(1, "a", 9092), new Node(2, "b", 9093));
        when(cluster.nodes()).thenReturn(KafkaFuture.completedFuture(nodos));
        when(admin.describeCluster()).thenReturn(cluster);

        CreateTopicsResult createResult = mock(CreateTopicsResult.class);
        when(createResult.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createTopics(anyCollection())).thenReturn(createResult);

        describir("demo.uno", 3, 1);
        simularConfigs("demo.uno", Map.of());

        servicio.crearTopico(new CrearTopicoRequest("demo.uno", 3, 1, 3600000L, "delete"));

        ArgumentCaptor<Collection<NewTopic>> captor = ArgumentCaptor.forClass(Collection.class);
        verify(admin).createTopics(captor.capture());
        NewTopic creado = captor.getValue().iterator().next();
        assertEquals("demo.uno", creado.name());
        assertEquals(3, creado.numPartitions());
        assertEquals((short) 1, creado.replicationFactor());
        assertEquals("1", creado.configs().get("min.insync.replicas"));
        assertEquals("3600000", creado.configs().get("retention.ms"));
        assertEquals("delete", creado.configs().get("cleanup.policy"));
    }

    @Test
    @SuppressWarnings("unchecked")
    void modificarConfiguracionEnviaOperacionesSetSobreTopico() {
        describir("demo.cfg", 3, 3);
        simularConfigs("demo.cfg", Map.of());

        AlterConfigsResult alterResult = mock(AlterConfigsResult.class);
        when(alterResult.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.incrementalAlterConfigs(anyMap())).thenReturn(alterResult);

        servicio.modificarConfiguracion("demo.cfg", Map.of("retention.ms", "7200000", "min.insync.replicas", "2"));

        ArgumentCaptor<Map<ConfigResource, Collection<AlterConfigOp>>> captor = ArgumentCaptor.forClass(Map.class);
        verify(admin).incrementalAlterConfigs(captor.capture());
        Map<ConfigResource, Collection<AlterConfigOp>> enviado = captor.getValue();
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.TOPIC, "demo.cfg");
        assertTrue(enviado.containsKey(recurso));
        assertEquals(ConfigResource.Type.TOPIC, enviado.keySet().iterator().next().type());
        Collection<AlterConfigOp> ops = enviado.get(recurso);
        assertEquals(2, ops.size());
        assertTrue(ops.stream().allMatch(op -> op.opType() == AlterConfigOp.OpType.SET));
    }

    @Test
    void eliminarTopicoLlamaADeleteTopics() {
        DeleteTopicsResult deleteResult = mock(DeleteTopicsResult.class);
        when(deleteResult.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.deleteTopics(anyCollection())).thenReturn(deleteResult);

        servicio.eliminarTopico("demo.eliminar");

        verify(admin).deleteTopics(List.of("demo.eliminar"));
    }

    @Test
    void brokersSoloExponenClavesPermitidas() {
        Node nodo = new Node(1, "a", 9092);
        DescribeClusterResult cluster = mock(DescribeClusterResult.class);
        when(cluster.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(nodo)));
        when(cluster.controller()).thenReturn(KafkaFuture.completedFuture(nodo));
        when(admin.describeCluster()).thenReturn(cluster);
        ConfigResource recurso = new ConfigResource(ConfigResource.Type.BROKER, "1");
        Config config = new Config(List.of(new ConfigEntry("num.partitions", "3"),
                new ConfigEntry("ssl.keystore.password", "valor-ficticio")));
        DescribeConfigsResult configs = mock(DescribeConfigsResult.class);
        when(configs.all()).thenReturn(KafkaFuture.completedFuture(Map.of(recurso, config)));
        when(admin.describeConfigs(List.of(recurso))).thenReturn(configs);

        assertEquals(Map.of("num.partitions", "3"), servicio.listarBrokers().get(0).configuracion());
    }

    @Test
    void creacionAplicadaNoSeConvierteEnErrorSiFallaLaLectura() {
        DescribeClusterResult cluster = mock(DescribeClusterResult.class);
        when(cluster.nodes()).thenReturn(KafkaFuture.completedFuture(List.of(new Node(1, "a", 9092))));
        when(admin.describeCluster()).thenReturn(cluster);
        CreateTopicsResult creado = mock(CreateTopicsResult.class);
        when(creado.all()).thenReturn(KafkaFuture.completedFuture(null));
        when(admin.createTopics(anyCollection())).thenReturn(creado);
        KafkaFutureImpl<Map<String, TopicDescription>> fallo = new KafkaFutureImpl<>();
        fallo.completeExceptionally(new org.apache.kafka.common.errors.TimeoutException("x"));
        DescribeTopicsResult lectura = mock(DescribeTopicsResult.class);
        when(lectura.allTopicNames()).thenReturn(fallo);
        when(admin.describeTopics(List.of("demo"))).thenReturn(lectura);

        TopicoDetalle detalle = servicio.crearTopico(new CrearTopicoRequest("demo", 1, 1, null, null));

        assertEquals("demo", detalle.nombre());
        assertTrue(detalle.particiones().isEmpty());
    }

    private void describir(String nombre, int particiones, int replicas) {
        List<Node> nodos = new ArrayList<>();
        for (int i = 1; i <= replicas; i++) {
            nodos.add(new Node(i, "kafka" + i, 9092));
        }
        List<TopicPartitionInfo> infos = new ArrayList<>();
        for (int p = 0; p < particiones; p++) {
            infos.add(new TopicPartitionInfo(p, nodos.get(0), nodos, nodos));
        }
        TopicDescription desc = new TopicDescription(nombre, false, infos);
        DescribeTopicsResult result = mock(DescribeTopicsResult.class);
        when(result.allTopicNames()).thenReturn(KafkaFuture.completedFuture(Map.of(nombre, desc)));
        when(admin.describeTopics(List.of(nombre))).thenReturn(result);
    }

    private void simularConfigs(String nombre, Map<ConfigResource, Config> configs) {
        DescribeConfigsResult configsResult = mock(DescribeConfigsResult.class);
        when(configsResult.all()).thenReturn(KafkaFuture.completedFuture(configs));
        when(admin.describeConfigs(List.of(new ConfigResource(ConfigResource.Type.TOPIC, nombre)))).thenReturn(configsResult);
    }

    private void simularGrupo(
            String grupoId,
            Map<TopicPartition, OffsetAndMetadata> confirmados,
            Map<TopicPartition, Long> finales) {
        ListConsumerGroupsResult listResult = mock(ListConsumerGroupsResult.class);
        when(listResult.all()).thenReturn(KafkaFuture.completedFuture(List.of(new ConsumerGroupListing(grupoId, false))));
        when(admin.listConsumerGroups()).thenReturn(listResult);

        DescribeConsumerGroupsResult descResult = mock(DescribeConsumerGroupsResult.class);
        ConsumerGroupDescription desc = new ConsumerGroupDescription(
                grupoId, true, List.of(), "range", ConsumerGroupState.STABLE, new Node(1, "kafka1", 9092));
        when(descResult.all()).thenReturn(KafkaFuture.completedFuture(Map.of(grupoId, desc)));
        when(admin.describeConsumerGroups(List.of(grupoId))).thenReturn(descResult);

        ListConsumerGroupOffsetsResult offsetsResult = mock(ListConsumerGroupOffsetsResult.class);
        when(offsetsResult.partitionsToOffsetAndMetadata()).thenReturn(KafkaFuture.completedFuture(confirmados));
        when(admin.listConsumerGroupOffsets(grupoId)).thenReturn(offsetsResult);

        Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> infoFinales = new HashMap<>();
        finales.forEach((tp, offset) -> infoFinales.put(
                tp, new ListOffsetsResult.ListOffsetsResultInfo(offset, 0L, java.util.Optional.empty())));
        ListOffsetsResult listOffsetsResult = mock(ListOffsetsResult.class);
        when(listOffsetsResult.all()).thenReturn(KafkaFuture.completedFuture(infoFinales));
        when(admin.listOffsets(anyMap())).thenReturn(listOffsetsResult);
    }
}
