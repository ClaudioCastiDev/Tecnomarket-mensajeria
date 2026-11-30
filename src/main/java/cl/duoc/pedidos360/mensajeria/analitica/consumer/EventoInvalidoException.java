package cl.duoc.pedidos360.mensajeria.analitica.consumer;

/**
 * El evento recibido de Kafka no se puede leer o le faltan datos obligatorios.
 * Es un error de
 * DATOS: reintentar no lo corrige, así que KafkaErrorConfig lo envía directo al
 * DLT.
 */
public class EventoInvalidoException extends RuntimeException {

    public EventoInvalidoException(String motivo) {
        super("Evento inválido: " + motivo);
    }
}