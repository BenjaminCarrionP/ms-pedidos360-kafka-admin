package cl.duoc.pedidos360.kafkaadmin.config;

import cl.duoc.pedidos360.kafkaadmin.config.KafkaAdminProperties.TopicSpec;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaAdmin;

/**
 * Infraestructura Kafka declarada en código. Los tópicos de {@code pedidos360.kafka-admin.topics} se registran
 * como {@link NewTopic}: al arrancar, {@link KafkaAdmin} crea los que faltan y (con
 * {@code spring.kafka.admin.modify-topic-configs=true}) devuelve a los existentes la configuración versionada.
 * Levantar el sistema en otro ambiente deja los mismos tópicos, con las mismas particiones, réplicas y políticas.
 */
@Configuration
@EnableConfigurationProperties(KafkaAdminProperties.class)
public class KafkaAdminConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaAdminConfig.class);

    @Bean
    KafkaAdmin.NewTopics systemTopics(KafkaAdminProperties props) {
        NewTopic[] topics = props.topics().stream().map(KafkaAdminConfig::toNewTopic).toArray(NewTopic[]::new);
        for (TopicSpec t : props.topics()) {
            log.info("[KAFKA-ADMIN] Tópico del sistema {}: {} particiones, RF {}, {}", t.name(), t.partitions(),
                    t.replicationFactor(), t.configs());
        }
        return new KafkaAdmin.NewTopics(topics);
    }

    /** Cliente de administración de Kafka (AdminClient) con la misma configuración que KafkaAdmin. */
    @Bean(destroyMethod = "close")
    Admin kafkaAdminClient(KafkaAdmin kafkaAdmin) {
        return Admin.create(kafkaAdmin.getConfigurationProperties());
    }

    public static NewTopic toNewTopic(TopicSpec spec) {
        return TopicBuilder.name(spec.name())
                .partitions(spec.partitions())
                .replicas(spec.replicationFactor())
                .configs(spec.configs())
                .build();
    }
}
