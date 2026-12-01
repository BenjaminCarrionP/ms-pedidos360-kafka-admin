package cl.duoc.pedidos360.kafkaadmin.config;

import org.apache.kafka.clients.admin.Admin;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.stereotype.Component;

import java.util.Set;
import java.util.concurrent.TimeUnit;

/**
 * Garantiza que los tópicos del sistema existan aunque kafka-admin arranque antes que el clúster (o con menos
 * brokers de los necesarios para el factor de replicación 3). {@link KafkaAdmin} intenta crearlos una vez al
 * arrancar; si quedó alguno pendiente, aquí se reintenta cada 10 s en segundo plano hasta lograrlo.
 */
@Component
public class TopicsInitializer {

    private static final Logger log = LoggerFactory.getLogger(TopicsInitializer.class);
    private static final long RETRY_MS = 10_000;

    private final KafkaAdmin kafkaAdmin;
    private final Admin admin;
    private final KafkaAdminProperties props;

    public TopicsInitializer(KafkaAdmin kafkaAdmin, Admin admin, KafkaAdminProperties props) {
        this.kafkaAdmin = kafkaAdmin;
        this.admin = admin;
        this.props = props;
    }

    @EventListener(ApplicationReadyEvent.class)
    public void ensureTopics() {
        Thread worker = new Thread(() -> {
            while (!Thread.currentThread().isInterrupted()) {
                if (allTopicsExist()) {
                    log.info("[KAFKA-ADMIN] Tópicos del sistema disponibles: {}", names());
                    return;
                }
                log.warn("[KAFKA-ADMIN] Faltan tópicos del sistema (¿clúster incompleto?): reintentando la creación");
                kafkaAdmin.initialize();
                try {
                    Thread.sleep(RETRY_MS);
                } catch (InterruptedException ex) {
                    Thread.currentThread().interrupt();
                }
            }
        }, "kafka-admin-topics");
        worker.setDaemon(true);
        worker.start();
    }

    private boolean allTopicsExist() {
        try {
            Set<String> existing = admin.listTopics().names().get(10, TimeUnit.SECONDS);
            return existing.containsAll(names());
        } catch (Exception ex) {
            if (ex instanceof InterruptedException) {
                Thread.currentThread().interrupt();
            }
            return false;
        }
    }

    private Set<String> names() {
        return props.topics().stream().map(KafkaAdminProperties.TopicSpec::name)
                .collect(java.util.stream.Collectors.toCollection(java.util.TreeSet::new));
    }
}
