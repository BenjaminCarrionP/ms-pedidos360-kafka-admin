package cl.duoc.pedidos360.kafkaadmin.web;

import cl.duoc.pedidos360.kafkaadmin.dto.Requests.CreateTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Requests.IncreasePartitionsRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Requests.PublishMessageRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Requests.UpdateConfigsRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.ClusterView;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.MessageView;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.PublishResult;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.TopicDetail;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.TopicSummary;
import cl.duoc.pedidos360.kafkaadmin.service.KafkaAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;
import java.util.List;

import static cl.duoc.pedidos360.kafkaadmin.dto.Requests.TOPIC_MESSAGE;
import static cl.duoc.pedidos360.kafkaadmin.dto.Requests.TOPIC_REGEX;

/**
 * Clúster, tópicos y mensajes.
 * <pre>
 * GET    /api/kafka/cluster                          brokers y controlador
 * GET    /api/kafka/topics?internal=false            tópicos con particiones, RF y particiones sub-replicadas
 * GET    /api/kafka/topics/{name}?defaults=false     particiones (líder, réplicas, ISR, offsets) y configuración
 * POST   /api/kafka/topics                           crea                                      → 201 + Location
 * PATCH  /api/kafka/topics/{name}/configs            modifica configuración {"set":{},"delete":[]}
 * POST   /api/kafka/topics/{name}/partitions         aumenta particiones {"count":n}
 * DELETE /api/kafka/topics/{name}                    elimina (no los del sistema)              → 204
 * GET    /api/kafka/topics/{name}/messages?limit=&amp;partition=   últimos mensajes (sin grupo)
 * POST   /api/kafka/topics/{name}/messages           publica un mensaje de prueba              → 201
 * </pre>
 */
@RestController
@RequestMapping("/api/kafka")
public class TopicController {

    private final KafkaAdminService service;

    public TopicController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping("/cluster")
    public ClusterView cluster() {
        return service.cluster();
    }

    @GetMapping("/topics")
    public List<TopicSummary> list(@RequestParam(defaultValue = "false") boolean internal) {
        return service.listTopics(internal);
    }

    @GetMapping("/topics/{name}")
    public TopicDetail get(@PathVariable @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String name,
                           @RequestParam(defaultValue = "false") boolean defaults) {
        return service.getTopic(name, defaults);
    }

    @PostMapping("/topics")
    public ResponseEntity<TopicDetail> create(@Valid @RequestBody CreateTopicRequest request) {
        TopicDetail created = service.createTopic(request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequest().path("/{name}")
                .buildAndExpand(created.name()).toUri();
        return ResponseEntity.created(location).body(created);
    }

    @PatchMapping("/topics/{name}/configs")
    public TopicDetail updateConfigs(@PathVariable @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String name,
                                     @RequestBody UpdateConfigsRequest request) {
        return service.updateConfigs(name, request);
    }

    @PostMapping("/topics/{name}/partitions")
    public TopicDetail increasePartitions(
            @PathVariable @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String name,
            @Valid @RequestBody IncreasePartitionsRequest request) {
        return service.increasePartitions(name, request.count());
    }

    @DeleteMapping("/topics/{name}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String name) {
        service.deleteTopic(name);
    }

    @GetMapping("/topics/{name}/messages")
    public List<MessageView> peek(@PathVariable @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String name,
                                  @RequestParam(required = false) @Min(0) Integer partition,
                                  @RequestParam(defaultValue = "10") @Min(1) int limit) {
        return service.peek(name, partition, limit);
    }

    @PostMapping("/topics/{name}/messages")
    @ResponseStatus(HttpStatus.CREATED)
    public PublishResult publish(@PathVariable @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String name,
                                 @Valid @RequestBody PublishMessageRequest request) {
        return service.publish(name, request);
    }
}
