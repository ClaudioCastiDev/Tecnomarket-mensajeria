package cl.duoc.pedidos360.mensajeria.analitica.consumer;

import cl.duoc.pedidos360.mensajeria.analitica.service.AnaliticaService;
import cl.duoc.pedidos360.mensajeria.event.InventarioEvento;
import cl.duoc.pedidos360.mensajeria.event.PedidoEvento;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import tools.jackson.core.JacksonException;
import tools.jackson.databind.json.JsonMapper;

/**
 * Consumidores Kafka de analítica: leen los dos tópicos del sistema y alimentan
 * los
 * contadores de {@link AnaliticaService}.
 *
 * <h2>Consumer group "mensajeria-analitica"</h2>
 * Pedidos lee el tópico de inventario con su grupo "pedidos-estado". Este
 * servicio lo lee con
 * OTRO grupo, así que recibe todos los eventos por su cuenta, con sus propios
 * offsets: lo que
 * consume uno no se le quita al otro (en RabbitMQ, en cambio, cada mensaje de
 * una cola lo
 * recibe un solo consumidor). Si mensajería se cae, su lag sube y al volver se
 * pone al día sin
 * afectar a pedidos.
 *
 * <h2>Confirmación y errores</h2>
 * El offset se confirma después de procesar cada mensaje (ack-mode record). Si
 * un método lanza
 * una excepción, decide el error handler de {@code KafkaErrorConfig}: un evento
 * inválido va
 * directo al DLT y cualquier otro error se reintenta antes de ir al DLT.
 * <p>
 * Esta clase solo traduce Kafka a negocio: los cálculos viven en
 * {@link AnaliticaService}.
 */
@Component
public class AnaliticaEventListener {

    private static final Logger log = LoggerFactory.getLogger(AnaliticaEventListener.class);

    private final AnaliticaService analiticaService;
    private final JsonMapper jsonMapper;

    public AnaliticaEventListener(AnaliticaService analiticaService, JsonMapper jsonMapper) {
        this.analiticaService = analiticaService;
        this.jsonMapper = jsonMapper;
    }

    @KafkaListener(id = "analitica-pedidos", topics = "${tecnomarket.kafka.topics.pedidos}", groupId = "${tecnomarket.kafka.consumer-groups.analitica}")
    public void onPedido(ConsumerRecord<String, String> record) {
        log.info("Evento de pedido recibido: particion={} offset={} key={}",
                record.partition(), record.offset(), record.key());

        PedidoEvento evento = leer(record.value(), PedidoEvento.class);
        exigirEventoId(evento.eventoId());
        if (evento.tipo() == null) {
            throw new EventoInvalidoException("falta tipo");
        }
        analiticaService.registrarPedido(evento);
    }

    @KafkaListener(id = "analitica-inventario", topics = "${tecnomarket.kafka.topics.inventario}", groupId = "${tecnomarket.kafka.consumer-groups.analitica}")
    public void onInventario(ConsumerRecord<String, String> record) {
        log.info("Evento de inventario recibido: particion={} offset={} key={}",
                record.partition(), record.offset(), record.key());

        InventarioEvento evento = leer(record.value(), InventarioEvento.class);
        exigirEventoId(evento.eventoId());
        if (evento.tipo() == null) {
            throw new EventoInvalidoException("falta tipo");
        }
        if (evento.producto() == null || evento.producto().isBlank()) {
            throw new EventoInvalidoException("falta producto");
        }
        analiticaService.registrarInventario(evento);
    }

    /**
     * Convierte el JSON al DTO; si no se puede, el evento es inválido (va al DLT).
     */
    private <T> T leer(String json, Class<T> tipo) {
        if (json == null || json.isBlank()) {
            throw new EventoInvalidoException("mensaje vacío");
        }
        try {
            return jsonMapper.readValue(json, tipo);
        } catch (JacksonException e) {
            throw new EventoInvalidoException("el cuerpo no es un " + tipo.getSimpleName() + " en JSON");
        }
    }

    /**
     * Sin eventoId no se pueden descartar duplicados, así que el evento no se
     * acepta.
     */
    private static void exigirEventoId(String eventoId) {
        if (eventoId == null || eventoId.isBlank()) {
            throw new EventoInvalidoException("falta eventoId");
        }
    }
}