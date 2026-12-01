package cl.duoc.pedidos360.kafkaadmin.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Configuración del administrador (prefijo {@code pedidos360.kafka-admin} en application.yml).
 *
 * @param operationTimeout tiempo máximo de cada operación contra el clúster (después responde 503)
 * @param topics           tópicos del sistema: se crean/ajustan al arrancar y no se pueden eliminar por la API
 * @param allowedConfigs   configuraciones de tópico que la API acepta (lista blanca)
 * @param maxPartitions    límite de particiones por tópico que acepta la API
 * @param maxPeekMessages  máximo de mensajes que devuelve la lectura de un tópico
 */
@Validated
@ConfigurationProperties(prefix = "pedidos360.kafka-admin")
public record KafkaAdminProperties(
        @NotNull Duration operationTimeout,
        @Valid List<TopicSpec> topics,
        @NotNull Set<String> allowedConfigs,
        @Min(1) int maxPartitions,
        @Min(1) @Max(500) int maxPeekMessages) {

    public KafkaAdminProperties {
        topics = topics == null ? List.of() : List.copyOf(topics);
    }

    public record TopicSpec(@NotBlank String name, @Min(1) int partitions, @Min(1) short replicationFactor,
                            Map<String, String> configs) {

        public TopicSpec {
            configs = configs == null ? Map.of() : Map.copyOf(configs);
        }
    }

    public boolean isSystemTopic(String name) {
        return topics.stream().anyMatch(t -> t.name().equals(name));
    }
}
