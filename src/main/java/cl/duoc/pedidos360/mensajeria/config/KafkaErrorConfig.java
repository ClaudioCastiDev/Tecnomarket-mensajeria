package cl.duoc.pedidos360.mensajeria.config;

import cl.duoc.pedidos360.mensajeria.analitica.consumer.EventoInvalidoException;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.StringSerializer;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;
import tools.jackson.core.JacksonException;

import java.util.Map;

/**
 * Manejo de errores de los consumidores Kafka de analítica (el mismo enfoque
 * que pedidos).
 *
 * <ul>
 * <li>JSON malformado o evento sin datos obligatorios
 * ({@link EventoInvalidoException}): error de
 * datos, va directo al DLT sin reintentar, porque repetir no lo corrige.</li>
 * <li>Cualquier otro error: técnico, se reintenta
 * {@code tecnomarket.kafka.reintentos.maximo}
 * veces separadas por {@code espera-ms}; si sigue fallando, va al DLT.</li>
 * </ul>
 * El DLT es {@code <tópico>.DLT} en la MISMA partición del mensaje original, y
 * el mensaje se
 * republica como texto, tal cual llegó, para investigarlo en Kafka UI.
 * <p>
 * Este servicio no publica eventos: el único productor Kafka que tiene es el de
 * este DLT.
 */
@Configuration
@EnableConfigurationProperties(TecnomarketKafkaProperties.class)
public class KafkaErrorConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaErrorConfig.class);

    @Bean
    DefaultErrorHandler kafkaErrorHandler(@Value("${spring.kafka.bootstrap-servers}") String bootstrapServers,
            TecnomarketKafkaProperties props) {

        // Productor propio del DLT: publica el valor original como texto.
        var producerFactory = new DefaultKafkaProducerFactory<String, String>(Map.of(
                ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers,
                ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class,
                ProducerConfig.ACKS_CONFIG, "all"));
        var dltTemplate = new KafkaTemplate<String, String>(producerFactory);

        var aDlt = new DeadLetterPublishingRecoverer(dltTemplate,
                (record, error) -> new TopicPartition(record.topic() + props.dlt().sufijo(), record.partition()));

        DefaultErrorHandler errorHandler = new DefaultErrorHandler(
                (record, error) -> {
                    log.error("Evento enviado al DLT: topico={} particion={} offset={} key={} causa={}",
                            record.topic(), record.partition(), record.offset(), record.key(), causa(error));
                    aDlt.accept(record, error);
                },
                new FixedBackOff(props.reintentos().esperaMs(), props.reintentos().maximo()));

        errorHandler.setRetryListeners((record, error, intento) -> log.warn(
                "Error procesando evento, intento {}: topico={} particion={} offset={} causa={}",
                intento, record.topic(), record.partition(), record.offset(), causa(error)));

        // Datos inválidos: no se corrigen repitiendo el mismo procesamiento.
        errorHandler.addNotRetryableExceptions(EventoInvalidoException.class, JacksonException.class);
        return errorHandler;
    }

    /**
     * El listener lanza la excepción envuelta en ListenerExecutionFailedException:
     * se muestra la real.
     */
    private static String causa(Exception error) {
        Throwable raiz = error.getCause() != null ? error.getCause() : error;
        return raiz.getClass().getSimpleName() + ": " + raiz.getMessage();
    }
}