package cl.duoc.pedidos360.mensajeria.analitica;

import cl.duoc.pedidos360.mensajeria.analitica.dto.AnaliticaResponse;
import cl.duoc.pedidos360.mensajeria.analitica.service.AnaliticaService;
import cl.duoc.pedidos360.mensajeria.config.TecnomarketKafkaProperties;
import cl.duoc.pedidos360.mensajeria.event.InventarioEvento;
import cl.duoc.pedidos360.mensajeria.event.PedidoEvento;
import org.junit.jupiter.api.Test;

import java.time.LocalDateTime;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Prueba los contadores sin Spring ni Kafka: se le entregan eventos armados a
 * mano.
 */
class AnaliticaServiceTest {

    private static final int UMBRAL = 5;

    private final AnaliticaService service = new AnaliticaService(props());

    static TecnomarketKafkaProperties props() {
        return new TecnomarketKafkaProperties(
                new TecnomarketKafkaProperties.Topics("tecnomarket.pedidos.eventos", "tecnomarket.inventario.eventos"),
                new TecnomarketKafkaProperties.ConsumerGroups("mensajeria-analitica"),
                new TecnomarketKafkaProperties.Dlt(".DLT"),
                new TecnomarketKafkaProperties.Reintentos(2, 0),
                new TecnomarketKafkaProperties.Analitica(UMBRAL));
    }

    private static PedidoEvento pedido(String eventoId, PedidoEvento.Tipo tipo) {
        return new PedidoEvento(eventoId, tipo, 1L, "Notebook", 1, "sub", "PENDIENTE", null, LocalDateTime.now());
    }

    private static InventarioEvento descontado(String eventoId, String producto, int cantidad, int stockRestante) {
        return new InventarioEvento(eventoId, InventarioEvento.Tipo.STOCK_DESCONTADO, 1L, producto, cantidad,
                stockRestante, null, null, LocalDateTime.now());
    }

    private static InventarioEvento rechazado(String eventoId, String motivo) {
        return new InventarioEvento(eventoId, InventarioEvento.Tipo.STOCK_RECHAZADO, 1L, "Monitor", 500, null,
                motivo, "detalle", LocalDateTime.now());
    }

    @Test
    void cuentaLosPedidosPorTipo() {
        service.registrarPedido(pedido("e1", PedidoEvento.Tipo.PEDIDO_CREADO));
        service.registrarPedido(pedido("e2", PedidoEvento.Tipo.PEDIDO_CREADO));
        service.registrarPedido(pedido("e3", PedidoEvento.Tipo.PEDIDO_CONFIRMADO));
        service.registrarPedido(pedido("e4", PedidoEvento.Tipo.PEDIDO_RECHAZADO));

        AnaliticaResponse.Pedidos pedidos = service.resumen().pedidos();
        assertThat(pedidos.creados()).isEqualTo(2);
        assertThat(pedidos.confirmados()).isEqualTo(1);
        assertThat(pedidos.rechazados()).isEqualTo(1);
    }

    @Test
    void eventoDuplicado_seDescartaYNoSeCuentaDosVeces() {
        assertThat(service.registrarPedido(pedido("e1", PedidoEvento.Tipo.PEDIDO_CREADO))).isTrue();
        assertThat(service.registrarPedido(pedido("e1", PedidoEvento.Tipo.PEDIDO_CREADO))).isFalse();

        AnaliticaResponse resumen = service.resumen();
        assertThat(resumen.pedidos().creados()).isEqualTo(1);
        assertThat(resumen.eventos().procesados()).isEqualTo(1);
        assertThat(resumen.eventos().duplicadosDescartados()).isEqualTo(1);
    }

    @Test
    void stockDescontado_sumaUnidadesYGuardaElUltimoStock() {
        service.registrarInventario(descontado("e1", "Mouse inalámbrico", 2, 40));
        service.registrarInventario(descontado("e2", " mouse inalámbrico ", 3, 37));

        AnaliticaResponse.Inventario inventario = service.resumen().inventario();
        assertThat(inventario.unidadesVendidasPorProducto()).containsEntry("mouse inalámbrico", 5L);
        assertThat(inventario.stockRestantePorProducto()).containsEntry("mouse inalámbrico", 37);
        assertThat(inventario.productosConStockBajo()).isEmpty();
    }

    @Test
    void stockEnElUmbral_apareceComoStockBajo() {
        service.registrarInventario(descontado("e1", "Teclado", 1, UMBRAL));
        service.registrarInventario(descontado("e2", "Notebook", 1, 20));

        assertThat(service.resumen().inventario().productosConStockBajo()).containsExactly("teclado");
    }

    @Test
    void stockRechazado_seCuentaPorMotivo() {
        service.registrarInventario(rechazado("e1", "STOCK_INSUFICIENTE"));
        service.registrarInventario(rechazado("e2", "STOCK_INSUFICIENTE"));
        service.registrarInventario(rechazado("e3", "PRODUCTO_NO_ENCONTRADO"));
        service.registrarInventario(rechazado("e4", null));

        assertThat(service.resumen().inventario().rechazosPorMotivo())
                .containsEntry("STOCK_INSUFICIENTE", 2L)
                .containsEntry("PRODUCTO_NO_ENCONTRADO", 1L)
                .containsEntry("SIN_MOTIVO", 1L);
    }
}