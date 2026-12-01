package cl.duoc.pedidos360.kafkaadmin.web;

import cl.duoc.pedidos360.kafkaadmin.dto.Requests.ResetOffsetsRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.GroupDetail;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.GroupSummary;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.ResetResult;
import cl.duoc.pedidos360.kafkaadmin.service.KafkaAdminService;
import jakarta.validation.Valid;
import jakarta.validation.constraints.Pattern;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.*;

import java.util.List;

import static cl.duoc.pedidos360.kafkaadmin.dto.Requests.GROUP_MESSAGE;
import static cl.duoc.pedidos360.kafkaadmin.dto.Requests.GROUP_REGEX;

/**
 * Consumer groups.
 * <pre>
 * GET    /api/kafka/consumer-groups                       grupos y su estado
 * GET    /api/kafka/consumer-groups/{id}                  miembros, particiones asignadas, offsets y lag
 * POST   /api/kafka/consumer-groups/{id}/reset-offsets    reprocesar o saltar eventos (grupo sin consumidores)
 * DELETE /api/kafka/consumer-groups/{id}                  elimina el grupo (sin consumidores)        → 204
 * </pre>
 */
@RestController
@RequestMapping("/api/kafka/consumer-groups")
public class ConsumerGroupController {

    private final KafkaAdminService service;

    public ConsumerGroupController(KafkaAdminService service) {
        this.service = service;
    }

    @GetMapping
    public List<GroupSummary> list() {
        return service.listGroups();
    }

    @GetMapping("/{groupId}")
    public GroupDetail get(@PathVariable @Pattern(regexp = GROUP_REGEX, message = GROUP_MESSAGE) String groupId) {
        return service.getGroup(groupId);
    }

    @PostMapping("/{groupId}/reset-offsets")
    public ResetResult reset(@PathVariable @Pattern(regexp = GROUP_REGEX, message = GROUP_MESSAGE) String groupId,
                             @Valid @RequestBody ResetOffsetsRequest request) {
        return service.resetOffsets(groupId, request);
    }

    @DeleteMapping("/{groupId}")
    @ResponseStatus(HttpStatus.NO_CONTENT)
    public void delete(@PathVariable @Pattern(regexp = GROUP_REGEX, message = GROUP_MESSAGE) String groupId) {
        service.deleteGroup(groupId);
    }
}
