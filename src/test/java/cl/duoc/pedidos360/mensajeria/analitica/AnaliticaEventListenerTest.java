package cl.duoc.pedidos360.mensajeria.analitica;

import cl.duoc.pedidos360.mensajeria.analitica.consumer.AnaliticaEventListener;
import cl.duoc.pedidos360.mensajeria.analitica.consumer.EventoInvalidoException;
import cl.duoc.pedidos360.mensajeria.analitica.service.AnaliticaService;
import cl.duoc.pedidos360.mensajeria.event.InventarioEvento;
import cl.duoc.pedidos360.mensajeria.event.PedidoEvento;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import tools.jackson.databind.json.JsonMapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/**
 * Prueba los consumidores Kafka sin un broker real: se les entrega un
 * ConsumerRecord armado a
 * mano y el servicio es un mock. Un evento inválido debe lanzar
 * EventoInvalidoException (el
 * error handler lo envía al DLT sin reintentar) y no llegar al servicio.
 */
class AnaliticaEventListenerTest {

    private static final String JSON_PEDIDO = """
            {"eventoId":"ev-1","tipo":"PEDIDO_CREADO","pedidoId":7,"producto":"Notebook","cantidad":2,
             "clienteSub":"sub","estado":"PENDIENTE","motivo":null,"fecha":"2026-11-30T19:00:00"}""";
    private static final String JSON_INVENTARIO = """
            {"eventoId":"ev-2","tipo":"STOCK_DESCONTADO","pedidoId":7,"producto":"Notebook","cantidad":2,
             "stockRestante":8,"motivo":null,"detalle":null,"fecha":"2026-11-30T19:00:01"}""";

    private final AnaliticaService service = mock(AnaliticaService.class);
    private final AnaliticaEventListener listener = new AnaliticaEventListener(service, JsonMapper.builder().build());

    private static ConsumerRecord<String, String> registro(String topico, String json) {
        return new ConsumerRecord<>(topico, 0, 10L, "key", json);
    }

    private static ConsumerRecord<String, String> pedido(String json) {
        return registro("tecnomarket.pedidos.eventos", json);
    }

    private static ConsumerRecord<String, String> inventario(String json) {
        return registro("tecnomarket.inventario.eventos", json);
    }

    @Test
    void eventoDePedidoValido_seEntregaAlServicio() {
        listener.onPedido(pedido(JSON_PEDIDO));

        ArgumentCaptor<PedidoEvento> evento = ArgumentCaptor.forClass(PedidoEvento.class);
        verify(service).registrarPedido(evento.capture());
        assertThat(evento.getValue().tipo()).isEqualTo(PedidoEvento.Tipo.PEDIDO_CREADO);
        assertThat(evento.getValue().pedidoId()).isEqualTo(7L);
    }

    @Test
    void eventoDeInventarioValido_seEntregaAlServicio() {
        listener.onInventario(inventario(JSON_INVENTARIO));

        ArgumentCaptor<InventarioEvento> evento = ArgumentCaptor.forClass(InventarioEvento.class);
        verify(service).registrarInventario(evento.capture());
        assertThat(evento.getValue().tipo()).isEqualTo(InventarioEvento.Tipo.STOCK_DESCONTADO);
        assertThat(evento.getValue().stockRestante()).isEqualTo(8);
    }

    @Test
    void jsonMalformado_esEventoInvalidoYNoLlegaAlServicio() {
        assertThatThrownBy(() -> listener.onInventario(inventario("esto no es json")))
                .isInstanceOf(EventoInvalidoException.class);
        assertThatThrownBy(() -> listener.onPedido(pedido("esto no es json")))
                .isInstanceOf(EventoInvalidoException.class);
        verify(service, never()).registrarInventario(any());
        verify(service, never()).registrarPedido(any());
    }

    @Test
    void mensajeVacio_esEventoInvalido() {
        assertThatThrownBy(() -> listener.onPedido(pedido("")))
                .isInstanceOf(EventoInvalidoException.class);
    }

    @Test
    void eventoSinEventoId_esEventoInvalido() {
        assertThatThrownBy(() -> listener.onPedido(pedido(JSON_PEDIDO.replace("\"eventoId\":\"ev-1\",", ""))))
                .isInstanceOf(EventoInvalidoException.class)
                .hasMessageContaining("eventoId");
        verify(service, never()).registrarPedido(any());
    }

    @Test
    void tipoDesconocido_esEventoInvalido() {
        assertThatThrownBy(() -> listener.onPedido(pedido(JSON_PEDIDO.replace("PEDIDO_CREADO", "OTRO"))))
                .isInstanceOf(EventoInvalidoException.class);
    }

    @Test
    void eventoDeInventarioSinProducto_esEventoInvalido() {
        assertThatThrownBy(
                () -> listener.onInventario(inventario(JSON_INVENTARIO.replace("\"producto\":\"Notebook\",", ""))))
                .isInstanceOf(EventoInvalidoException.class)
                .hasMessageContaining("producto");
        verify(service, never()).registrarInventario(any());
    }

    @Test
    void errorTecnicoDelServicio_sePropagaParaQueSeReintente() {
        when(service.registrarPedido(any())).thenThrow(new IllegalStateException("falla inesperada"));

        assertThatThrownBy(() -> listener.onPedido(pedido(JSON_PEDIDO)))
                .isInstanceOf(IllegalStateException.class);
    }
}