package cl.duoc.pedidos360.mensajeria.event;

import java.time.LocalDateTime;

/**
 * Evento del ciclo de vida de un pedido que publica Tecnomarket-backend
 * (pedidos) en Kafka.
 * Es una copia del contrato definido allá: si cambian los campos en pedidos,
 * hay que cambiarlos
 * aquí. Key del mensaje: pedidoId.
 */
public record PedidoEvento(
        String eventoId,
        Tipo tipo,
        Long pedidoId,
        String producto,
        Integer cantidad,
        String clienteSub,
        String estado,
        String motivo,
        LocalDateTime fecha) {

    public enum Tipo {
        PEDIDO_CREADO,
        PEDIDO_CONFIRMADO,
        PEDIDO_RECHAZADO
    }
}