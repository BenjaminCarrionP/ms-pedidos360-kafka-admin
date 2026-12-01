package cl.duoc.pedidos360.kafkaadmin;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.MethodOrderer;
import org.junit.jupiter.api.Order;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.TestMethodOrder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.http.MediaType;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.test.EmbeddedKafkaBroker;
import org.springframework.kafka.test.context.EmbeddedKafka;
import org.springframework.kafka.test.utils.KafkaTestUtils;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.ResultActions;

import java.time.Duration;
import java.util.List;
import java.util.Map;

import static org.hamcrest.Matchers.*;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.*;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * API de administración contra un Kafka embebido de 1 broker (perfil "embedded": tópicos con RF 1). El factor
 * de replicación 3 y min.insync.replicas=2 se verifican contra el clúster de 3 brokers de docker compose.
 */
@SpringBootTest(properties = "spring.kafka.bootstrap-servers=${spring.embedded.kafka.brokers}")
@EmbeddedKafka
@ActiveProfiles("embedded")
@AutoConfigureMockMvc
// En Windows, eliminar un tópico deja el directorio de logs del broker embebido "offline" (archivos bloqueados)
// y los tópicos creados después fallan; por eso la prueba que elimina un tópico corre al final.
@TestMethodOrder(MethodOrderer.OrderAnnotation.class)
class KafkaAdminApiTests {

    @Autowired
    MockMvc mvc;

    @Autowired
    EmbeddedKafkaBroker broker;

    private ResultActions crearTopico(String json) throws Exception {
        return mvc.perform(post("/api/kafka/topics").contentType(MediaType.APPLICATION_JSON).content(json));
    }

    // ------------------------------------------------------------------ Infraestructura declarada en código

    @Test
    void alArrancarCreaLosTopicosDelSistemaConTresParticiones() throws Exception {
        mvc.perform(get("/api/kafka/topics")).andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.name=='pedidos360.pedidos.eventos')].partitions", contains(3)))
                .andExpect(jsonPath("$[?(@.name=='pedidos360.pedidos.eventos')].replicationFactor", contains(1)))
                .andExpect(jsonPath("$[?(@.name=='pedidos360.inventario.stock')].partitions", contains(3)))
                .andExpect(jsonPath("$[?(@.name=='pedidos360.inventario.stock')].system", contains(true)))
                .andExpect(jsonPath("$[?(@.name=='pedidos360.pedidos.eventos.DLT')]", hasSize(1)))
                .andExpect(jsonPath("$[?(@.name=='pedidos360.inventario.stock.DLT')]", hasSize(1)));
    }

    @Test
    void cadaTopicoTieneLaPoliticaDeLimpiezaDeSuFlujo() throws Exception {
        mvc.perform(get("/api/kafka/topics/pedidos360.inventario.stock")).andExpect(status().isOk())
                .andExpect(jsonPath("$.configs['cleanup.policy'].value", is("compact")))
                .andExpect(jsonPath("$.configs['min.insync.replicas'].value", is("1")))
                .andExpect(jsonPath("$.partitions", hasSize(3)))
                .andExpect(jsonPath("$.partitions[0].replicas", hasSize(1)))
                .andExpect(jsonPath("$.partitions[0].isr", hasSize(1)));
        mvc.perform(get("/api/kafka/topics/pedidos360.pedidos.eventos")).andExpect(status().isOk())
                .andExpect(jsonPath("$.configs['cleanup.policy'].value", is("delete")))
                .andExpect(jsonPath("$.configs['retention.ms'].value", is("604800000")));
    }

    @Test
    void elClusterInformaSusBrokers() throws Exception {
        mvc.perform(get("/api/kafka/cluster")).andExpect(status().isOk())
                .andExpect(jsonPath("$.brokers", hasSize(1)))
                .andExpect(jsonPath("$.clusterId", notNullValue()));
    }

    // ------------------------------------------------------------------ Ciclo de vida de un tópico

    @Test
    @Order(Integer.MAX_VALUE)
    void crearModificarAmpliarYEliminarUnTopico() throws Exception {
        crearTopico("""
                {"name":"demo.ciclo","partitions":2,"replicationFactor":1,"configs":{"retention.ms":"3600000"}}
                """).andExpect(status().isCreated())
                .andExpect(jsonPath("$.partitions", hasSize(2)))
                .andExpect(jsonPath("$.replicationFactor", is(1)))
                .andExpect(jsonPath("$.configs['retention.ms'].value", is("3600000")));

        crearTopico("{\"name\":\"demo.ciclo\",\"partitions\":1,\"replicationFactor\":1}")
                .andExpect(status().isConflict());

        mvc.perform(patch("/api/kafka/topics/demo.ciclo/configs").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"set\":{\"cleanup.policy\":\"compact\",\"retention.ms\":\"7200000\"}}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.configs['cleanup.policy'].value", is("compact")))
                .andExpect(jsonPath("$.configs['retention.ms'].value", is("7200000")));

        mvc.perform(patch("/api/kafka/topics/demo.ciclo/configs").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"delete\":[\"retention.ms\"]}"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.configs['retention.ms'].isDefault", is(true)));

        mvc.perform(post("/api/kafka/topics/demo.ciclo/partitions").contentType(MediaType.APPLICATION_JSON)
                .content("{\"count\":4}")).andExpect(status().isOk()).andExpect(jsonPath("$.partitions", hasSize(4)));
        mvc.perform(post("/api/kafka/topics/demo.ciclo/partitions").contentType(MediaType.APPLICATION_JSON)
                .content("{\"count\":2}")).andExpect(status().isBadRequest());

        mvc.perform(delete("/api/kafka/topics/demo.ciclo")).andExpect(status().isNoContent());
        mvc.perform(get("/api/kafka/topics/demo.ciclo")).andExpect(status().isNotFound())
                .andExpect(jsonPath("$.message", containsString("no existe")));
    }

    @Test
    void validaNombreReplicasYConfiguraciones() throws Exception {
        crearTopico("{\"name\":\"nombre con espacios\",\"partitions\":1,\"replicationFactor\":1}")
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.errors.name", notNullValue()));
        crearTopico("{\"name\":\"demo.rf\",\"partitions\":1,\"replicationFactor\":4}")
                .andExpect(status().isBadRequest());
        crearTopico("{\"name\":\"demo.cfg\",\"partitions\":1,\"replicationFactor\":1,\"configs\":{\"unclean.leader.election.enable\":\"true\"}}")
                .andExpect(status().isBadRequest()).andExpect(jsonPath("$.message", containsString("no está permitida")));
        crearTopico("{\"name\":\"demo.cfg\",\"partitions\":1,\"replicationFactor\":1,\"configs\":{\"cleanup.policy\":\"borrar\"}}")
                .andExpect(status().isBadRequest());
        crearTopico("{\"name\":\"demo.cfg\",\"partitions\":1,\"replicationFactor\":1,\"configs\":{\"retention.ms\":\"abc\"}}")
                .andExpect(status().isBadRequest());
    }

    @Test
    void losTopicosDelSistemaNoSePuedenEliminar() throws Exception {
        mvc.perform(delete("/api/kafka/topics/pedidos360.pedidos.eventos")).andExpect(status().isConflict());
        mvc.perform(delete("/api/kafka/topics/__consumer_offsets")).andExpect(status().isConflict());
    }

    // ------------------------------------------------------------------ Mensajes

    @Test
    void publicarYLeerMensajesDePrueba() throws Exception {
        crearTopico("{\"name\":\"demo.mensajes\",\"partitions\":3,\"replicationFactor\":1}").andExpect(status().isCreated());

        mvc.perform(post("/api/kafka/topics/demo.mensajes/messages").contentType(MediaType.APPLICATION_JSON)
                        .content("{\"key\":\"42\",\"value\":\"{\\\"hola\\\":1}\",\"headers\":{\"origen\":\"prueba\"}}"))
                .andExpect(status().isCreated())
                .andExpect(jsonPath("$.topic", is("demo.mensajes")))
                .andExpect(jsonPath("$.offset", is(0)));

        mvc.perform(get("/api/kafka/topics/demo.mensajes/messages")).andExpect(status().isOk())
                .andExpect(jsonPath("$", hasSize(1)))
                .andExpect(jsonPath("$[0].key", is("42")))
                .andExpect(jsonPath("$[0].value", is("{\"hola\":1}")))
                .andExpect(jsonPath("$[0].headers.origen", is("prueba")));

        mvc.perform(post("/api/kafka/topics/demo.mensajes/messages").contentType(MediaType.APPLICATION_JSON)
                .content("{\"value\":\"x\",\"partition\":7}")).andExpect(status().isBadRequest());
        mvc.perform(post("/api/kafka/topics/no.existe/messages").contentType(MediaType.APPLICATION_JSON)
                .content("{\"value\":\"x\"}")).andExpect(status().isNotFound());
    }

    // ------------------------------------------------------------------ Consumer groups

    @Test
    void elGrupoMuestraOffsetsYLagYSePuedeReprocesar() throws Exception {
        crearTopico("{\"name\":\"demo.lag\",\"partitions\":3,\"replicationFactor\":1}").andExpect(status().isCreated());
        Map<String, Object> producerProps = KafkaTestUtils.producerProps(broker);
        try (Producer<String, String> producer = new DefaultKafkaProducerFactory<>(producerProps,
                new StringSerializer(), new StringSerializer()).createProducer()) {
            for (int i = 0; i < 10; i++) {
                producer.send(new ProducerRecord<>("demo.lag", "k" + i, "v" + i));
            }
            producer.flush();
        }
        // Un consumidor del grupo lee 10 mensajes y confirma; luego se publican 5 más que quedan pendientes (lag 5).
        Map<String, Object> consumerProps = KafkaTestUtils.consumerProps(broker, "grupo-demo", false);
        consumerProps.put("auto.offset.reset", "earliest");
        try (Consumer<String, String> consumer = new DefaultKafkaConsumerFactory<>(consumerProps,
                new StringDeserializer(), new StringDeserializer()).createConsumer()) {
            consumer.subscribe(List.of("demo.lag"));
            int read = 0;
            long deadline = System.currentTimeMillis() + 15_000;
            while (read < 10 && System.currentTimeMillis() < deadline) {
                read += consumer.poll(Duration.ofMillis(500)).count();
            }
            consumer.commitSync();
        }
        try (Producer<String, String> producer = new DefaultKafkaProducerFactory<>(producerProps,
                new StringSerializer(), new StringSerializer()).createProducer()) {
            for (int i = 0; i < 5; i++) {
                producer.send(new ProducerRecord<>("demo.lag", "n" + i, "nuevo" + i));
            }
            producer.flush();
        }

        mvc.perform(get("/api/kafka/consumer-groups")).andExpect(status().isOk())
                .andExpect(jsonPath("$[?(@.groupId=='grupo-demo')]", hasSize(1)));
        mvc.perform(get("/api/kafka/consumer-groups/grupo-demo")).andExpect(status().isOk())
                .andExpect(jsonPath("$.offsets", hasSize(3)))
                .andExpect(jsonPath("$.totalLag", is(5)))
                .andExpect(jsonPath("$.members", hasSize(0)));

        mvc.perform(post("/api/kafka/consumer-groups/grupo-demo/reset-offsets").contentType(MediaType.APPLICATION_JSON)
                .content("{\"topic\":\"demo.lag\",\"to\":\"EARLIEST\"}")).andExpect(status().isOk());
        mvc.perform(get("/api/kafka/consumer-groups/grupo-demo")).andExpect(status().isOk())
                .andExpect(jsonPath("$.totalLag", is(15)));

        mvc.perform(post("/api/kafka/consumer-groups/grupo-demo/reset-offsets").contentType(MediaType.APPLICATION_JSON)
                .content("{\"topic\":\"demo.lag\",\"to\":\"TIMESTAMP\"}")).andExpect(status().isBadRequest());

        mvc.perform(delete("/api/kafka/consumer-groups/grupo-demo")).andExpect(status().isNoContent());
        mvc.perform(get("/api/kafka/consumer-groups/grupo-demo")).andExpect(status().isNotFound());
    }
}
