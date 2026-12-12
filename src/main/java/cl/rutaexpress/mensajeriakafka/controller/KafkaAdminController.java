package cl.rutaexpress.mensajeriakafka.controller;

import cl.rutaexpress.mensajeriakafka.dto.AumentarParticionesRequest;
import cl.rutaexpress.mensajeriakafka.dto.BrokerResumen;
import cl.rutaexpress.mensajeriakafka.dto.CrearTopicoRequest;
import cl.rutaexpress.mensajeriakafka.dto.GrupoResumen;
import cl.rutaexpress.mensajeriakafka.dto.ModificarConfiguracionRequest;
import cl.rutaexpress.mensajeriakafka.dto.TopicoDetalle;
import cl.rutaexpress.mensajeriakafka.dto.TopicoResumen;
import cl.rutaexpress.mensajeriakafka.service.KafkaAdminService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.PutMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import java.util.List;

@RestController
@RequestMapping("/api/mensajeria/kafka")
public class KafkaAdminController {

    private final KafkaAdminService kafkaAdminService;

    public KafkaAdminController(KafkaAdminService kafkaAdminService) {
        this.kafkaAdminService = kafkaAdminService;
    }

    @GetMapping("/topicos")
    public ResponseEntity<List<TopicoResumen>> listarTopicos() {
        return ResponseEntity.ok(kafkaAdminService.listarTopicos());
    }

    @GetMapping("/topicos/{nombre}")
    public ResponseEntity<TopicoDetalle> obtenerTopico(@PathVariable String nombre) {
        return ResponseEntity.ok(kafkaAdminService.obtenerTopico(nombre));
    }

    @PostMapping("/topicos")
    public ResponseEntity<TopicoDetalle> crearTopico(@Valid @RequestBody CrearTopicoRequest request) {
        return ResponseEntity.status(HttpStatus.CREATED).body(kafkaAdminService.crearTopico(request));
    }

    @PutMapping("/topicos/{nombre}/configuracion")
    public ResponseEntity<TopicoDetalle> modificarConfiguracion(
            @PathVariable String nombre,
            @Valid @RequestBody ModificarConfiguracionRequest request) {
        return ResponseEntity.ok(kafkaAdminService.modificarConfiguracion(nombre, request.configuraciones()));
    }

    @PostMapping("/topicos/{nombre}/particiones")
    public ResponseEntity<TopicoDetalle> aumentarParticiones(
            @PathVariable String nombre,
            @Valid @RequestBody AumentarParticionesRequest request) {
        return ResponseEntity.ok(kafkaAdminService.aumentarParticiones(nombre, request.particiones()));
    }

    @DeleteMapping("/topicos/{nombre}")
    public ResponseEntity<Void> eliminarTopico(@PathVariable String nombre) {
        kafkaAdminService.eliminarTopico(nombre);
        return ResponseEntity.noContent().build();
    }

    @GetMapping("/brokers")
    public ResponseEntity<List<BrokerResumen>> listarBrokers() {
        return ResponseEntity.ok(kafkaAdminService.listarBrokers());
    }

    @GetMapping("/grupos")
    public ResponseEntity<List<GrupoResumen>> listarGrupos() {
        return ResponseEntity.ok(kafkaAdminService.listarGrupos());
    }
}
