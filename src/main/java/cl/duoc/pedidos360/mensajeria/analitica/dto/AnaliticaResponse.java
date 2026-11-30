package cl.duoc.pedidos360.mensajeria.analitica.dto;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

/**
 * Resumen de analítica que entrega GET /api/analitica. Se arma con los eventos
 * que llegan por
 * Kafka, así que cambia en tiempo real a medida que se crean y procesan
 * pedidos.
 */
public record AnaliticaResponse(Pedidos pedidos, Inventario inventario, Eventos eventos) {

    /** Contadores del tópico de pedidos. */
    public record Pedidos(long creados, long confirmados, long rechazados) {
    }

    /**
     * Datos del tópico de inventario; los nombres de producto van en minúsculas
     * (igual que la key).
     */
    public record Inventario(
            Map<String, Long> unidadesVendidasPorProducto,
            Map<String, Long> rechazosPorMotivo,
            Map<String, Integer> stockRestantePorProducto,
            List<String> productosConStockBajo,
            int umbralStockBajo) {
    }

    /**
     * Cuántos eventos se procesaron, cuántos llegaron repetidos y cuándo llegó el
     * último.
     */
    public record Eventos(long procesados, long duplicadosDescartados, LocalDateTime ultimoEvento) {
    }
}