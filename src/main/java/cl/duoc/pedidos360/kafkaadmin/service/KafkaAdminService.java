package cl.duoc.pedidos360.kafkaadmin.service;

import cl.duoc.pedidos360.kafkaadmin.config.KafkaAdminConfig;
import cl.duoc.pedidos360.kafkaadmin.config.KafkaAdminProperties;
import cl.duoc.pedidos360.kafkaadmin.dto.Requests.CreateTopicRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Requests.PublishMessageRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Requests.ResetOffsetsRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Requests.UpdateConfigsRequest;
import cl.duoc.pedidos360.kafkaadmin.dto.Views.*;
import cl.duoc.pedidos360.kafkaadmin.exception.KafkaAdminException;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.GroupState;
import org.apache.kafka.common.KafkaFuture;
import org.apache.kafka.common.Node;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.TopicPartitionInfo;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.errors.*;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * Operaciones de administración sobre el clúster Kafka con el {@link Admin} (AdminClient) de Kafka:
 * clúster y brokers, tópicos (crear, describir, configurar, ampliar particiones, eliminar), mensajes
 * (publicar y leer para pruebas) y consumer groups (miembros, offsets, lag, reinicio de offsets).
 * <p>
 * Los errores de Kafka se traducen a estados HTTP (ver {@link #await}): así la API responde 400/404/409/503
 * con un mensaje claro en vez de un 500.
 */
@Service
public class KafkaAdminService {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminService.class);
    private static final Set<String> CLEANUP_POLICIES = Set.of("delete", "compact", "compact,delete", "delete,compact");

    private final Admin admin;
    private final KafkaAdmin kafkaAdmin;
    private final KafkaTemplate<String, String> template;
    private final KafkaAdminProperties props;

    public KafkaAdminService(Admin admin, KafkaAdmin kafkaAdmin, KafkaTemplate<String, String> template,
                             KafkaAdminProperties props) {
        this.admin = admin;
        this.kafkaAdmin = kafkaAdmin;
        this.template = template;
        this.props = props;
    }

    // ------------------------------------------------------------------ Clúster

    public ClusterView cluster() {
        DescribeClusterResult result = admin.describeCluster();
        Node controller = await(result.controller(), "describir el clúster");
        Collection<Node> nodes = await(result.nodes(), "describir el clúster");
        List<BrokerView> brokers = nodes.stream()
                .sorted(Comparator.comparingInt(Node::id))
                .map(n -> new BrokerView(n.id(), n.host(), n.port(), n.rack(),
                        controller != null && controller.id() == n.id()))
                .toList();
        return new ClusterView(await(result.clusterId(), "describir el clúster"),
                controller == null ? null : controller.id(), brokers);
    }

    // ------------------------------------------------------------------ Tópicos

    public List<TopicSummary> listTopics(boolean includeInternal) {
        Set<String> names = await(admin.listTopics(new ListTopicsOptions().listInternal(includeInternal)).names(),
                "listar tópicos");
        if (names.isEmpty()) {
            return List.of();
        }
        Map<String, TopicDescription> descriptions = await(admin.describeTopics(names).allTopicNames(),
                "describir tópicos");
        return descriptions.values().stream()
                .sorted(Comparator.comparing(TopicDescription::name))
                .map(this::summary)
                .toList();
    }

    public TopicDetail getTopic(String name, boolean includeDefaults) {
        TopicDescription description = describe(name);
        List<TopicPartition> partitions = description.partitions().stream()
                .map(p -> new TopicPartition(name, p.partition())).toList();
        Map<TopicPartition, Long> start = offsets(partitions, OffsetSpec.earliest());
        Map<TopicPartition, Long> end = offsets(partitions, OffsetSpec.latest());

        List<PartitionView> views = description.partitions().stream().map(p -> {
            TopicPartition tp = new TopicPartition(name, p.partition());
            long s = start.getOrDefault(tp, 0L);
            long e = end.getOrDefault(tp, 0L);
            return new PartitionView(p.partition(), p.leader() == null ? null : p.leader().id(), ids(p.replicas()),
                    ids(p.isr()), s, e, Math.max(0, e - s));
        }).toList();

        return new TopicDetail(name, description.isInternal(), props.isSystemTopic(name),
                replicationFactor(description), views.stream().mapToLong(PartitionView::messages).sum(), views,
                configs(name, includeDefaults));
    }

    public TopicDetail createTopic(CreateTopicRequest request) {
        if (request.partitions() > props.maxPartitions()) {
            throw KafkaAdminException.badRequest("partitions no puede superar " + props.maxPartitions());
        }
        int brokers = cluster().brokers().size();
        if (request.replicationFactor() > brokers) {
            throw KafkaAdminException.badRequest("replicationFactor (" + request.replicationFactor()
                    + ") no puede superar el número de brokers disponibles (" + brokers + ")");
        }
        Map<String, String> configs = validateConfigs(request.configs());
        NewTopic topic = KafkaAdminConfig.toNewTopic(new KafkaAdminProperties.TopicSpec(request.name(),
                request.partitions(), request.replicationFactor(), configs));
        await(admin.createTopics(List.of(topic)).all(), "crear el tópico " + request.name());
        log.info("[KAFKA-ADMIN] Tópico creado {} ({} particiones, RF {}, {})", request.name(), request.partitions(),
                request.replicationFactor(), configs);
        return getTopic(request.name(), false);
    }

    /** Modifica la configuración en forma incremental: solo cambia lo indicado, el resto se conserva. */
    public TopicDetail updateConfigs(String name, UpdateConfigsRequest request) {
        describe(name); // 404 si no existe
        Map<String, String> set = validateConfigs(request.set());
        List<String> delete = request.delete() == null ? List.of() : request.delete();
        delete.forEach(this::validateConfigName);
        if (set.isEmpty() && delete.isEmpty()) {
            throw KafkaAdminException.badRequest("Indica al menos una configuración en 'set' o en 'delete'");
        }
        List<AlterConfigOp> ops = new ArrayList<>();
        set.forEach((k, v) -> ops.add(new AlterConfigOp(new ConfigEntry(k, v), AlterConfigOp.OpType.SET)));
        delete.forEach(k -> ops.add(new AlterConfigOp(new ConfigEntry(k, null), AlterConfigOp.OpType.DELETE)));
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
        await(admin.incrementalAlterConfigs(Map.of(resource, ops)).all(), "modificar la configuración de " + name);
        log.info("[KAFKA-ADMIN] Configuración de {} modificada: set={} delete={}", name, set, delete);
        return getTopic(name, false);
    }

    /** Aumenta las particiones. Ojo: cambia la partición que corresponde a cada key (el orden por key se reinicia). */
    public TopicDetail increasePartitions(String name, int count) {
        int current = describe(name).partitions().size();
        if (count <= current) {
            throw KafkaAdminException.badRequest("Kafka solo permite aumentar particiones: " + name + " ya tiene "
                    + current + " y se pidieron " + count);
        }
        if (count > props.maxPartitions()) {
            throw KafkaAdminException.badRequest("count no puede superar " + props.maxPartitions());
        }
        await(admin.createPartitions(Map.of(name, NewPartitions.increaseTo(count))).all(),
                "aumentar las particiones de " + name);
        log.info("[KAFKA-ADMIN] {}: particiones {} -> {}", name, current, count);
        return getTopic(name, false);
    }

    public void deleteTopic(String name) {
        if (props.isSystemTopic(name) || name.startsWith("__")) {
            throw KafkaAdminException.conflict("El tópico " + name + " es del sistema y no se puede eliminar");
        }
        describe(name);
        await(admin.deleteTopics(List.of(name)).all(), "eliminar el tópico " + name);
        log.info("[KAFKA-ADMIN] Tópico eliminado {}", name);
    }

    // ------------------------------------------------------------------ Mensajes

    /** Publica un mensaje de prueba (texto o JSON tal cual). Útil para demostrar el manejo de errores (DLT). */
    public PublishResult publish(String topic, PublishMessageRequest request) {
        TopicDescription description = describe(topic);
        if (request.partition() != null && request.partition() >= description.partitions().size()) {
            throw KafkaAdminException.badRequest("El tópico " + topic + " tiene " + description.partitions().size()
                    + " particiones (0 a " + (description.partitions().size() - 1) + ")");
        }
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, request.partition(), request.key(),
                request.value());
        if (request.headers() != null) {
            request.headers().forEach((k, v) -> record.headers().add(k, v == null ? null
                    : v.getBytes(StandardCharsets.UTF_8)));
        }
        try {
            RecordMetadata meta = template.send(record).get(props.operationTimeout().toMillis(), TimeUnit.MILLISECONDS)
                    .getRecordMetadata();
            log.info("[KAFKA-ADMIN] Mensaje de prueba -> {}-{}@{}", meta.topic(), meta.partition(), meta.offset());
            return new PublishResult(meta.topic(), meta.partition(), meta.offset(),
                    Instant.ofEpochMilli(meta.timestamp()));
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable("publicar en " + topic, ex);
        } catch (ExecutionException | java.util.concurrent.TimeoutException | RuntimeException ex) {
            throw unavailable("publicar en " + topic, ex);
        }
    }

    /**
     * Lee los últimos mensajes de un tópico (o de una partición) sin pertenecer a ningún grupo: no mueve los
     * offsets de nadie. Sirve para inspeccionar, por ejemplo, qué llegó a un Dead Letter Topic.
     */
    public List<MessageView> peek(String topic, Integer partition, int limit) {
        int max = Math.min(Math.max(limit, 1), props.maxPeekMessages());
        TopicDescription description = describe(topic);
        List<TopicPartition> partitions = description.partitions().stream()
                .map(p -> new TopicPartition(topic, p.partition()))
                .filter(tp -> partition == null || tp.partition() == partition)
                .toList();
        if (partitions.isEmpty()) {
            throw KafkaAdminException.badRequest("La partición " + partition + " no existe en " + topic);
        }
        Map<String, Object> config = new HashMap<>(kafkaAdmin.getConfigurationProperties());
        config.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        config.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        config.put(ConsumerConfig.CLIENT_ID_CONFIG, "ms-pedidos360-kafka-admin-peek");
        List<MessageView> messages = new ArrayList<>();
        try (KafkaConsumer<String, String> consumer = new KafkaConsumer<>(config, new StringDeserializer(),
                new StringDeserializer())) {
            consumer.assign(partitions);
            Map<TopicPartition, Long> end = consumer.endOffsets(partitions);
            Map<TopicPartition, Long> begin = consumer.beginningOffsets(partitions);
            Map<TopicPartition, Long> remaining = new HashMap<>();
            for (TopicPartition tp : partitions) {
                long from = Math.max(begin.get(tp), end.get(tp) - max);
                consumer.seek(tp, from);
                if (end.get(tp) > from) {
                    remaining.put(tp, end.get(tp));
                }
            }
            long deadline = System.currentTimeMillis() + 5000;
            while (!remaining.isEmpty() && System.currentTimeMillis() < deadline) {
                for (ConsumerRecord<String, String> r : consumer.poll(Duration.ofMillis(300))) {
                    messages.add(toView(r));
                    TopicPartition tp = new TopicPartition(r.topic(), r.partition());
                    if (r.offset() + 1 >= remaining.getOrDefault(tp, Long.MAX_VALUE)) {
                        remaining.remove(tp);
                    }
                }
            }
        } catch (org.apache.kafka.common.KafkaException ex) {
            throw unavailable("leer " + topic, ex);
        }
        return messages.stream()
                .sorted(Comparator.comparing(MessageView::timestamp).reversed())
                .limit(max)
                .toList();
    }

    // ------------------------------------------------------------------ Consumer groups

    public List<GroupSummary> listGroups() {
        Collection<GroupListing> groups = await(admin.listGroups(ListGroupsOptions.forConsumerGroups()).all(),
                "listar consumer groups");
        return groups.stream()
                .sorted(Comparator.comparing(GroupListing::groupId))
                .map(g -> new GroupSummary(g.groupId(), g.groupState().map(Enum::name).orElse("UNKNOWN"),
                        g.type().map(Enum::name).orElse(null), g.protocol()))
                .toList();
    }

    /**
     * Estado del grupo: miembros y particiones asignadas, offset confirmado y lag por partición. Es la misma
     * información que muestra Kafka UI o {@code kafka-consumer-groups --describe}.
     */
    public GroupDetail getGroup(String groupId) {
        ConsumerGroupDescription description = describeGroup(groupId);
        Map<TopicPartition, OffsetAndMetadata> committed = await(
                admin.listConsumerGroupOffsets(groupId).partitionsToOffsetAndMetadata(), "leer offsets de " + groupId);

        Map<TopicPartition, String> owner = new HashMap<>();
        List<MemberView> members = description.members().stream().map(m -> {
            List<String> assigned = m.assignment().topicPartitions().stream()
                    .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                    .map(tp -> {
                        owner.put(tp, m.clientId() + "@" + m.host());
                        return tp.topic() + "-" + tp.partition();
                    }).toList();
            return new MemberView(m.consumerId(), m.clientId(), m.host(), assigned);
        }).sorted(Comparator.comparing(MemberView::clientId)).toList();

        Set<TopicPartition> partitions = new HashSet<>(committed.keySet());
        partitions.addAll(owner.keySet());
        Map<TopicPartition, Long> end = offsets(partitions, OffsetSpec.latest());

        List<PartitionLag> lags = partitions.stream()
                .sorted(Comparator.comparing(TopicPartition::topic).thenComparingInt(TopicPartition::partition))
                .map(tp -> {
                    OffsetAndMetadata c = committed.get(tp);
                    Long committedOffset = c == null ? null : c.offset();
                    long endOffset = end.getOrDefault(tp, 0L);
                    Long lag = committedOffset == null ? null : Math.max(0, endOffset - committedOffset);
                    return new PartitionLag(tp.topic(), tp.partition(), committedOffset, endOffset, lag, owner.get(tp));
                }).toList();
        long totalLag = lags.stream().map(PartitionLag::lag).filter(Objects::nonNull).mapToLong(Long::longValue).sum();

        return new GroupDetail(groupId, description.groupState().name(), description.partitionAssignor(),
                description.coordinator() == null ? null : description.coordinator().id(), members, lags, totalLag);
    }

    /**
     * Mueve los offsets del grupo en un tópico: EARLIEST reprocesa todo lo retenido, TIMESTAMP reprocesa desde
     * una fecha y LATEST salta lo pendiente. Kafka exige que el grupo no tenga consumidores activos.
     */
    public ResetResult resetOffsets(String groupId, ResetOffsetsRequest request) {
        ConsumerGroupDescription description = describeGroupIfExists(groupId);
        if (description != null && !description.members().isEmpty()) {
            throw KafkaAdminException.conflict("El grupo " + groupId + " tiene " + description.members().size()
                    + " consumidores activos (estado " + description.groupState()
                    + "): detén los consumidores antes de mover sus offsets");
        }
        TopicDescription topic = describe(request.topic());
        List<TopicPartition> partitions = topic.partitions().stream()
                .map(p -> new TopicPartition(request.topic(), p.partition())).toList();
        Map<TopicPartition, Long> target = switch (request.to()) {
            case EARLIEST -> offsets(partitions, OffsetSpec.earliest());
            case LATEST -> offsets(partitions, OffsetSpec.latest());
            case TIMESTAMP -> {
                if (request.timestamp() == null) {
                    throw KafkaAdminException.badRequest("Con to=TIMESTAMP el campo 'timestamp' es obligatorio");
                }
                Map<TopicPartition, Long> byTime =
                        offsets(partitions, OffsetSpec.forTimestamp(request.timestamp().toEpochMilli()));
                Map<TopicPartition, Long> latest = offsets(partitions, OffsetSpec.latest());
                // Sin mensajes posteriores a la fecha, Kafka responde -1: se usa el final de la partición.
                yield partitions.stream().collect(Collectors.toMap(Function.identity(),
                        tp -> byTime.getOrDefault(tp, -1L) < 0 ? latest.get(tp) : byTime.get(tp)));
            }
        };
        Map<TopicPartition, OffsetAndMetadata> newOffsets = target.entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue())));
        await(admin.alterConsumerGroupOffsets(groupId, newOffsets).all(), "mover los offsets de " + groupId);
        log.info("[KAFKA-ADMIN] Offsets de {} en {} -> {} {}", groupId, request.topic(), request.to(), target);
        Map<Integer, Long> byPartition = new TreeMap<>();
        target.forEach((tp, offset) -> byPartition.put(tp.partition(), offset));
        return new ResetResult(groupId, request.topic(), byPartition);
    }

    public void deleteGroup(String groupId) {
        describeGroup(groupId);
        await(admin.deleteConsumerGroups(List.of(groupId)).all(), "eliminar el grupo " + groupId);
        log.info("[KAFKA-ADMIN] Consumer group eliminado {}", groupId);
    }

    // ------------------------------------------------------------------ Apoyo

    private TopicDescription describe(String name) {
        try {
            return await(admin.describeTopics(List.of(name)).allTopicNames(), "describir el tópico " + name).get(name);
        } catch (KafkaAdminException ex) {
            if (ex.status() == HttpStatus.NOT_FOUND) {
                throw KafkaAdminException.notFound("El tópico " + name + " no existe");
            }
            throw ex;
        }
    }

    private ConsumerGroupDescription describeGroup(String groupId) {
        ConsumerGroupDescription description = describeGroupIfExists(groupId);
        if (description == null) {
            throw KafkaAdminException.notFound("El consumer group " + groupId + " no existe");
        }
        return description;
    }

    /** Kafka describe un grupo inexistente como DEAD sin miembros: aquí se trata como "no existe". */
    private ConsumerGroupDescription describeGroupIfExists(String groupId) {
        try {
            ConsumerGroupDescription d = await(admin.describeConsumerGroups(List.of(groupId)).all(),
                    "describir el grupo " + groupId).get(groupId);
            return d == null || d.groupState() == GroupState.DEAD ? null : d;
        } catch (KafkaAdminException ex) {
            if (ex.status() == HttpStatus.NOT_FOUND) {
                return null;
            }
            throw ex;
        }
    }

    private Map<TopicPartition, Long> offsets(Collection<TopicPartition> partitions, OffsetSpec spec) {
        if (partitions.isEmpty()) {
            return Map.of();
        }
        Map<TopicPartition, OffsetSpec> request = partitions.stream()
                .collect(Collectors.toMap(Function.identity(), tp -> spec));
        return await(admin.listOffsets(request).all(), "leer offsets").entrySet().stream()
                .collect(Collectors.toMap(Map.Entry::getKey, e -> e.getValue().offset()));
    }

    private Map<String, ConfigView> configs(String topic, boolean includeDefaults) {
        ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, topic);
        Config config = await(admin.describeConfigs(List.of(resource)).all(), "leer la configuración de " + topic)
                .get(resource);
        Map<String, ConfigView> result = new TreeMap<>();
        for (ConfigEntry e : config.entries()) {
            boolean isDefault = e.isDefault() || e.source() == ConfigEntry.ConfigSource.DEFAULT_CONFIG;
            boolean relevant = props.allowedConfigs().contains(e.name());
            if (includeDefaults || !isDefault || relevant) {
                result.put(e.name(), new ConfigView(e.isSensitive() ? "******" : e.value(), e.source().name(),
                        isDefault, e.isReadOnly()));
            }
        }
        return result;
    }

    private Map<String, String> validateConfigs(Map<String, String> configs) {
        if (configs == null || configs.isEmpty()) {
            return Map.of();
        }
        Map<String, String> clean = new TreeMap<>();
        configs.forEach((k, v) -> {
            validateConfigName(k);
            if (v == null || v.isBlank()) {
                throw KafkaAdminException.badRequest("La configuración " + k + " no puede quedar vacía");
            }
            String value = v.trim();
            if ("cleanup.policy".equals(k) && !CLEANUP_POLICIES.contains(value)) {
                throw KafkaAdminException.badRequest("cleanup.policy debe ser delete, compact o compact,delete");
            }
            clean.put(k, value);
        });
        return clean;
    }

    private void validateConfigName(String name) {
        if (!props.allowedConfigs().contains(name)) {
            throw KafkaAdminException.badRequest("La configuración '" + name + "' no está permitida. Permitidas: "
                    + new TreeSet<>(props.allowedConfigs()));
        }
    }

    private TopicSummary summary(TopicDescription d) {
        int underReplicated = (int) d.partitions().stream().filter(p -> p.isr().size() < p.replicas().size()).count();
        return new TopicSummary(d.name(), d.isInternal(), props.isSystemTopic(d.name()), d.partitions().size(),
                replicationFactor(d), underReplicated);
    }

    private static int replicationFactor(TopicDescription d) {
        return d.partitions().isEmpty() ? 0 : d.partitions().getFirst().replicas().size();
    }

    private static List<Integer> ids(List<Node> nodes) {
        return nodes.stream().map(Node::id).toList();
    }

    private static MessageView toView(ConsumerRecord<String, String> r) {
        Map<String, String> headers = new LinkedHashMap<>();
        r.headers().forEach(h -> headers.put(h.key(), h.value() == null ? null
                : new String(h.value(), StandardCharsets.UTF_8)));
        return new MessageView(r.partition(), r.offset(), Instant.ofEpochMilli(r.timestamp()), r.key(), r.value(),
                headers);
    }

    /**
     * Espera el resultado de una operación del AdminClient y traduce los errores de Kafka a estados HTTP.
     */
    private <T> T await(KafkaFuture<T> future, String operation) {
        try {
            return future.get(props.operationTimeout().toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException ex) {
            Thread.currentThread().interrupt();
            throw unavailable(operation, ex);
        } catch (java.util.concurrent.TimeoutException ex) {
            throw unavailable(operation, ex);
        } catch (ExecutionException ex) {
            Throwable cause = ex.getCause() == null ? ex : ex.getCause();
            HttpStatus status = switch (cause) {
                case UnknownTopicOrPartitionException e -> HttpStatus.NOT_FOUND;
                case GroupIdNotFoundException e -> HttpStatus.NOT_FOUND;
                case TopicExistsException e -> HttpStatus.CONFLICT;
                case GroupNotEmptyException e -> HttpStatus.CONFLICT;
                case InvalidTopicException e -> HttpStatus.BAD_REQUEST;
                case InvalidPartitionsException e -> HttpStatus.BAD_REQUEST;
                case InvalidReplicationFactorException e -> HttpStatus.BAD_REQUEST;
                case InvalidConfigurationException e -> HttpStatus.BAD_REQUEST;
                case InvalidRequestException e -> HttpStatus.BAD_REQUEST;
                case PolicyViolationException e -> HttpStatus.BAD_REQUEST;
                case org.apache.kafka.common.errors.TimeoutException e -> HttpStatus.SERVICE_UNAVAILABLE;
                default -> HttpStatus.INTERNAL_SERVER_ERROR;
            };
            if (status == HttpStatus.INTERNAL_SERVER_ERROR) {
                log.error("[KAFKA-ADMIN] Error inesperado al {}: {}", operation, cause.toString());
            }
            throw new KafkaAdminException(status, "No se pudo " + operation + ": " + cause.getMessage(), cause);
        }
    }

    private static KafkaAdminException unavailable(String operation, Throwable cause) {
        return new KafkaAdminException(HttpStatus.SERVICE_UNAVAILABLE,
                "Kafka no respondió al " + operation + " (¿brokers caídos?): " + cause.getMessage(), cause);
    }
}
