package cl.duoc.pedidos360.kafkaadmin.dto;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.Pattern;
import jakarta.validation.constraints.Size;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/** Cuerpos de las solicitudes de la API de administración (validados con Bean Validation). */
public final class Requests {

    /** Nombres legales en Kafka: letras, números, punto, guion y guion bajo (máx. 249). */
    public static final String TOPIC_REGEX = "^[a-zA-Z0-9._-]{1,249}$";
    public static final String TOPIC_MESSAGE = "debe tener entre 1 y 249 caracteres: letras, números, '.', '-' o '_'";
    public static final String GROUP_REGEX = "^[a-zA-Z0-9._-]{1,200}$";
    public static final String GROUP_MESSAGE = "debe tener entre 1 y 200 caracteres: letras, números, '.', '-' o '_'";

    private Requests() {
    }

    /**
     * Tópico nuevo. Ejemplo:
     * {@code {"name":"demo.eventos","partitions":3,"replicationFactor":3,"configs":{"retention.ms":"3600000"}}}
     */
    public record CreateTopicRequest(
            @NotBlank @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String name,
            @NotNull @Min(1) Integer partitions,
            @NotNull @Min(1) @Max(3) Short replicationFactor,
            Map<String, String> configs) {
    }

    /** Cambios de configuración: {@code set} fija valores y {@code delete} vuelve al valor por defecto del broker. */
    public record UpdateConfigsRequest(Map<String, String> set, List<String> delete) {
    }

    /** Nuevo total de particiones (Kafka solo permite aumentarlas). */
    public record IncreasePartitionsRequest(@NotNull @Min(1) Integer count) {
    }

    /**
     * Mensaje de prueba. {@code value} se envía tal cual (texto o JSON); {@code null} publica un tombstone.
     */
    public record PublishMessageRequest(
            @Size(max = 200) String key,
            @Size(max = 100_000) String value,
            Map<String, String> headers,
            @Min(0) Integer partition) {
    }

    /** Dónde dejar los offsets del grupo en un tópico. */
    public enum ResetTarget { EARLIEST, LATEST, TIMESTAMP }

    /** Reinicio de offsets: permite reprocesar eventos (EARLIEST o desde una fecha) o saltarlos (LATEST). */
    public record ResetOffsetsRequest(
            @NotBlank @Pattern(regexp = TOPIC_REGEX, message = TOPIC_MESSAGE) String topic,
            @NotNull ResetTarget to,
            Instant timestamp) {
    }
}
