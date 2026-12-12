package cl.rutaexpress.mensajeriakafka.controller;

import cl.rutaexpress.mensajeriakafka.config.WebMvcSecurityConfig;
import cl.rutaexpress.mensajeriakafka.dto.TopicoDetalle;
import cl.rutaexpress.mensajeriakafka.exception.BrokerNoDisponibleException;
import cl.rutaexpress.mensajeriakafka.exception.GlobalExceptionHandler;
import cl.rutaexpress.mensajeriakafka.exception.RecursoProtegidoException;
import cl.rutaexpress.mensajeriakafka.security.AutenticacionInternaInterceptor;
import cl.rutaexpress.mensajeriakafka.service.KafkaAdminService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.autoconfigure.web.servlet.WebMvcTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.context.annotation.Import;
import org.springframework.http.MediaType;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.web.servlet.MockMvc;

import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.delete;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

@WebMvcTest(KafkaAdminController.class)
@Import({WebMvcSecurityConfig.class, AutenticacionInternaInterceptor.class, GlobalExceptionHandler.class})
@TestPropertySource(properties = "rutaexpress.secreto.interno=secreto-de-prueba-kafka-admin-12345678")
class KafkaAdminControllerTest {

    private static final String SECRETO = "secreto-de-prueba-kafka-admin-12345678";

    @Autowired
    private MockMvc mockMvc;

    @MockBean
    private KafkaAdminService kafkaAdminService;

    @Test
    void sinCabeceraRetorna401SinTocarServicio() throws Exception {
        mockMvc.perform(get("/api/mensajeria/kafka/topicos"))
                .andExpect(status().isUnauthorized());
        verifyNoInteractions(kafkaAdminService);
    }

    @Test
    void cabeceraInvalidaRetorna401SinTocarServicio() throws Exception {
        mockMvc.perform(get("/api/mensajeria/kafka/topicos")
                        .header("X-Servicio-Interno", "secreto-incorrecto"))
                .andExpect(status().isUnauthorized());
        verifyNoInteractions(kafkaAdminService);
    }

    @Test
    void obtenerTopicoConPuntosEntregaNombreCompleto() throws Exception {
        when(kafkaAdminService.obtenerTopico("shipments.events.DLT"))
                .thenReturn(new TopicoDetalle("shipments.events.DLT", false, true, List.of(), Map.of()));

        mockMvc.perform(get("/api/mensajeria/kafka/topicos/shipments.events.DLT")
                        .header("X-Servicio-Interno", SECRETO))
                .andExpect(status().isOk());

        verify(kafkaAdminService).obtenerTopico("shipments.events.DLT");
    }

    @Test
    void recursoProtegidoRetorna409() throws Exception {
        org.mockito.Mockito.doThrow(new RecursoProtegidoException("protegido"))
                .when(kafkaAdminService).eliminarTopico("shipments.events");

        mockMvc.perform(delete("/api/mensajeria/kafka/topicos/shipments.events")
                        .header("X-Servicio-Interno", SECRETO))
                .andExpect(status().isConflict());
    }

    @Test
    void brokerNoDisponibleRetorna503() throws Exception {
        when(kafkaAdminService.listarBrokers())
                .thenThrow(new BrokerNoDisponibleException("cluster caido"));

        mockMvc.perform(get("/api/mensajeria/kafka/brokers")
                        .header("X-Servicio-Interno", SECRETO))
                .andExpect(status().isServiceUnavailable());
    }

    @Test
    void cuerpoInvalidoRetorna400SinTocarServicio() throws Exception {
        mockMvc.perform(post("/api/mensajeria/kafka/topicos")
                        .header("X-Servicio-Interno", SECRETO)
                        .contentType(MediaType.APPLICATION_JSON)
                        .content("{\"nombre\":\"x y\",\"particiones\":1,\"replicas\":1}"))
                .andExpect(status().isBadRequest());
        verifyNoInteractions(kafkaAdminService);
    }
}
