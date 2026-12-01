# ms-pedidos360-kafka-admin

Microservicio **administrador de Kafka** de Pedidos360 (DSY1107 · Desarrollo Cloud Native I): API REST para crear,
modificar y eliminar tópicos y su configuración, inspeccionar y publicar mensajes, y supervisar los consumer groups
(miembros, offsets, lag) y reiniciar sus offsets. Usa el `AdminClient` de Kafka. Vive en la red interna: el API
Gateway llega a él a través del BFF, que exige el rol **ADMINISTRADOR**.

## Infraestructura como código

Al arrancar crea los tópicos del sistema (`pedidos360.kafka-admin.topics` en `application.yml`) y, si ya existen,
les devuelve la configuración versionada (`spring.kafka.admin.modify-topic-configs=true`). Si el clúster no está
completo, `TopicsInitializer` reintenta cada 10 s hasta lograrlo.

| Tópico | Particiones | RF | Política | Por qué |
|---|---|---|---|---|
| `pedidos360.pedidos.eventos` | 3 | 3 | `delete`, 7 días | Hechos del ciclo de vida del pedido (key = orderId). Se pueden reprocesar durante una semana. |
| `pedidos360.inventario.stock` | 3 | 3 | `compact` | Estado del inventario por producto (key = productId). La compactación conserva el último evento de cada producto: el tópico es la foto actual del stock. `min.compaction.lag.ms=1h` para que los consumidores alcancen a leer cada cambio. |
| `*.DLT` | 3 | 3 | `delete`, 14 días | Eventos que un consumidor no pudo procesar. Misma cantidad de particiones que el origen. |

Todos con `min.insync.replicas=2`: con `acks=all` en los productores, una escritura se confirma cuando 2 de las 3
réplicas la tienen. Si cae un broker no se pierden datos ni se detiene la escritura.

## API

| Método | Ruta | Descripción | Respuesta |
|---|---|---|---|
| GET | `/api/kafka/cluster` | Brokers y controlador | 200 |
| GET | `/api/kafka/topics?internal=false` | Tópicos con particiones, RF y particiones sub-replicadas | 200 |
| GET | `/api/kafka/topics/{name}?defaults=false` | Particiones (líder, réplicas, ISR, offsets) y configuración | 200 / 404 |
| POST | `/api/kafka/topics` | Crea `{name, partitions, replicationFactor, configs}` | 201 / 400 / 409 |
| PATCH | `/api/kafka/topics/{name}/configs` | Modifica `{"set":{...},"delete":[...]}` (incremental) | 200 / 400 / 404 |
| POST | `/api/kafka/topics/{name}/partitions` | Aumenta particiones `{"count":n}` (Kafka no permite reducirlas) | 200 / 400 |
| DELETE | `/api/kafka/topics/{name}` | Elimina (los del sistema y los internos `__*` están protegidos) | 204 / 404 / 409 |
| GET | `/api/kafka/topics/{name}/messages?limit=&partition=` | Últimos mensajes con headers, sin grupo (no mueve offsets de nadie) | 200 |
| POST | `/api/kafka/topics/{name}/messages` | Publica un mensaje de prueba `{key, value, headers, partition}` | 201 |
| GET | `/api/kafka/consumer-groups` | Grupos y estado | 200 |
| GET | `/api/kafka/consumer-groups/{id}` | Miembros y particiones asignadas, offset confirmado, fin del log y **lag** por partición | 200 / 404 |
| POST | `/api/kafka/consumer-groups/{id}/reset-offsets` | `{"topic","to":"EARLIEST|LATEST|TIMESTAMP","timestamp"}`: reprocesar o saltar eventos | 200 / 400 / 409 |
| DELETE | `/api/kafka/consumer-groups/{id}` | Elimina el grupo (sin consumidores activos) | 204 / 404 / 409 |

Validaciones: nombres legales de Kafka, RF entre 1 y la cantidad de brokers, solo configuraciones de una lista
blanca (`allowed-configs`), `cleanup.policy` válido. Los errores de Kafka se traducen a 400/404/409/503 con un
mensaje en JSON.

## Ejecutar en local

```bash
docker compose -f ../ms-pedidos360-bff/deploy/local/docker-compose.kafka.yml up -d   # 3 ZK + 3 brokers + Kafka UI
./mvnw spring-boot:run          # puerto 8085, KAFKA_BOOTSTRAP_SERVERS=localhost:9092,localhost:9093,localhost:9094
```

## Pruebas

`./mvnw test`: 8 pruebas contra un Kafka embebido (perfil `embedded`, 1 broker y RF 1). Cubren los tópicos del
sistema creados al arrancar con su política, el ciclo completo de un tópico (crear, 409 por duplicado, modificar
configuración, ampliar particiones, 400 al reducirlas, eliminar), las validaciones, la protección de los tópicos
del sistema, publicar y leer mensajes, y el lag de un consumer group (y su reinicio a EARLIEST). El factor 3 se
verifica contra el clúster de docker compose.
