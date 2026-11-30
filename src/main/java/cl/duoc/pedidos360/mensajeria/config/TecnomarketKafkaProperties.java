package cl.duoc.pedidos360.mensajeria.config;

import jakarta.validation.Valid;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

/**
 * Nombres y parámetros de Kafka leídos desde el bloque
 * {@code tecnomarket.kafka} del
 * application.yml (los mismos tópicos que declara Tecnomarket-kafka-admin).
 * <p>
 * Igual que con RabbitMQ, ningún nombre de tópico ni de consumer group queda
 * escrito a mano en
 * el código. Si falta un valor, la aplicación no arranca (@Validated).
 */
@Validated
@ConfigurationProperties(prefix = "tecnomarket.kafka")
public record TecnomarketKafkaProperties(
        @Valid @NotNull Topics topics,
        @Valid @NotNull ConsumerGroups consumerGroups,
        @Valid @NotNull Dlt dlt,
        @Valid @NotNull Reintentos reintentos,
        @Valid @NotNull Analitica analitica) {

    /** Los dos tópicos que este servicio consume (no publica en ninguno). */
    public record Topics(@NotBlank String pedidos, @NotBlank String inventario) {
    }

    /** analitica: grupo propio de mensajería, distinto de "pedidos-estado". */
    public record ConsumerGroups(@NotBlank String analitica) {
    }

    /** Dead Letter Topic: nombre del tópico + sufijo (".DLT"). */
    public record Dlt(@NotBlank String sufijo) {
    }

    /** Reintentos ante errores técnicos antes de enviar el mensaje al DLT. */
    public record Reintentos(@Min(0) long maximo, @Min(0) long esperaMs) {
    }

    /** umbralStockBajo: stock restante desde el cual se genera una alerta. */
    public record Analitica(@Min(0) int umbralStockBajo) {
    }
}