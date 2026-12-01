package cl.duoc.pedidos360.kafkaadmin.dto;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Respuestas de la API de administración. */
public final class Views {

    private Views() {
    }

    public record BrokerView(int id, String host, int port, String rack, boolean controller) {
    }

    public record ClusterView(String clusterId, Integer controllerId, List<BrokerView> brokers) {
    }

    /**
     * Resumen de un tópico.
     *
     * @param underReplicatedPartitions particiones con menos réplicas en sincronía (ISR) que réplicas asignadas:
     *                                  si es mayor que 0, algún broker está caído o atrasado
     * @param system                    tópico del sistema (no se puede eliminar por la API)
     */
    public record TopicSummary(String name, boolean internal, boolean system, int partitions, int replicationFactor,
                               int underReplicatedPartitions) {
    }

    /**
     * Partición de un tópico: líder, réplicas y réplicas en sincronía (ISR), y offsets inicial y final.
     * {@code messages} = endOffset - startOffset (aproximado en tópicos compactados).
     */
    public record PartitionView(int partition, Integer leader, List<Integer> replicas, List<Integer> isr,
                                long startOffset, long endOffset, long messages) {
    }

    public record ConfigView(String value, String source, boolean isDefault, boolean readOnly) {
    }

    public record TopicDetail(String name, boolean internal, boolean system, int replicationFactor,
                              long totalMessages, List<PartitionView> partitions, Map<String, ConfigView> configs) {
    }

    public record PublishResult(String topic, int partition, long offset, Instant timestamp) {
    }

    public record MessageView(int partition, long offset, Instant timestamp, String key, String value,
                              Map<String, String> headers) {
    }

    public record GroupSummary(String groupId, String state, String type, String protocol) {
    }

    /** Miembro activo del grupo: qué consumidor (clientId/host) tiene asignada cada partición. */
    public record MemberView(String memberId, String clientId, String host, List<String> assignedPartitions) {
    }

    /**
     * Avance del grupo en una partición. {@code lag} = endOffset - committedOffset: eventos publicados que el
     * grupo todavía no procesa. Un lag que crece de forma sostenida indica consumidores lentos o caídos.
     */
    public record PartitionLag(String topic, int partition, Long committedOffset, long endOffset, Long lag,
                               String consumer) {
    }

    public record GroupDetail(String groupId, String state, String assignor, Integer coordinator,
                              List<MemberView> members, List<PartitionLag> offsets, long totalLag) {
    }

    public record ResetResult(String groupId, String topic, Map<Integer, Long> newOffsets) {
    }
}
