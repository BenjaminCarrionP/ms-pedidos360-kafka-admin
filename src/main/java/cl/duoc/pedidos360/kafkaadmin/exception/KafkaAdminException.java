package cl.duoc.pedidos360.kafkaadmin.exception;

import org.springframework.http.HttpStatus;

/**
 * Error de una operación de administración, con el estado HTTP que le corresponde:
 * 400 (solicitud inválida), 404 (no existe), 409 (conflicto con el estado del clúster), 503 (Kafka no responde).
 */
public class KafkaAdminException extends RuntimeException {

    private final HttpStatus status;

    public KafkaAdminException(HttpStatus status, String message) {
        super(message);
        this.status = status;
    }

    public KafkaAdminException(HttpStatus status, String message, Throwable cause) {
        super(message, cause);
        this.status = status;
    }

    public HttpStatus status() {
        return status;
    }

    public static KafkaAdminException badRequest(String message) {
        return new KafkaAdminException(HttpStatus.BAD_REQUEST, message);
    }

    public static KafkaAdminException notFound(String message) {
        return new KafkaAdminException(HttpStatus.NOT_FOUND, message);
    }

    public static KafkaAdminException conflict(String message) {
        return new KafkaAdminException(HttpStatus.CONFLICT, message);
    }
}
