package cl.duoc.pedidos360.mensajeria.event;

import java.time.LocalDateTime;

/**
 * Evento que publica Tecnomarket-productos en Kafka con el resultado de
 * procesar un pedido.
 * Es una copia del contrato definido allá: si cambian los campos en productos,
 * hay que
 * cambiarlos aquí. Key del mensaje: nombre del producto en minúsculas.
 * <p>
 * Analítica usa: producto, cantidad y stockRestante (ventas y alerta de stock
 * bajo) y motivo
 * (por qué se rechazan los pedidos).
 */
public record InventarioEvento(
        String eventoId,
        Tipo tipo,
        Long pedidoId,
        String producto,
        Integer cantidad,
        Integer stockRestante,
        String motivo,
        String detalle,
        LocalDateTime fecha) {

    public enum Tipo {
        STOCK_DESCONTADO,
        STOCK_RECHAZADO
    }
}