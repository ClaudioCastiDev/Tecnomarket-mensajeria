package cl.duoc.pedidos360.mensajeria.analitica.service;

import cl.duoc.pedidos360.mensajeria.analitica.dto.AnaliticaResponse;
import cl.duoc.pedidos360.mensajeria.config.TecnomarketKafkaProperties;
import cl.duoc.pedidos360.mensajeria.event.InventarioEvento;
import cl.duoc.pedidos360.mensajeria.event.PedidoEvento;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Service;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Analítica de ventas en tiempo real, calculada con los eventos de Kafka.
 *
 * <h2>Por qué en memoria</h2>
 * Mensajería no tiene base de datos, y la analítica es información derivada:
 * los datos
 * oficiales de pedidos y stock siguen en sus propios servicios. Limitación
 * conocida: si
 * mensajería se reinicia, los contadores parten en 0 y solo cuentan los eventos
 * nuevos.
 *
 * <h2>Concurrencia</h2>
 * Los listeners usan concurrency=3 (varios hilos a la vez), por eso se usan
 * AtomicLong y
 * ConcurrentHashMap en vez de long y HashMap.
 *
 * <h2>Duplicados</h2>
 * Kafka entrega "al menos una vez": si el servicio cae después de procesar un
 * evento y antes
 * de confirmar el offset, ese evento vuelve a llegar. Cada evento trae un
 * eventoId único, así
 * que uno ya visto se descarta y no se cuenta dos veces.
 *
 * <h2>Reacción en tiempo real</h2>
 * Cuando productos informa que a un producto le queda un stock igual o menor al
 * umbral
 * configurado, se registra una alerta de stock bajo en el log y en el resumen.
 */
@Service
public class AnaliticaService {

    private static final Logger log = LoggerFactory.getLogger(AnaliticaService.class);
    private static final String SIN_MOTIVO = "SIN_MOTIVO";

    private final int umbralStockBajo;

    private final Set<String> eventosProcesados = ConcurrentHashMap.newKeySet();
    private final AtomicLong duplicados = new AtomicLong();
    private volatile LocalDateTime ultimoEvento;

    private final AtomicLong pedidosCreados = new AtomicLong();
    private final AtomicLong pedidosConfirmados = new AtomicLong();
    private final AtomicLong pedidosRechazados = new AtomicLong();

    private final Map<String, AtomicLong> unidadesVendidas = new ConcurrentHashMap<>();
    private final Map<String, AtomicLong> rechazosPorMotivo = new ConcurrentHashMap<>();
    private final Map<String, Integer> stockRestante = new ConcurrentHashMap<>();

    public AnaliticaService(TecnomarketKafkaProperties props) {
        this.umbralStockBajo = props.analitica().umbralStockBajo();
    }

    /**
     * Cuenta un evento del tópico de pedidos. Devuelve false si era un duplicado.
     */
    public boolean registrarPedido(PedidoEvento evento) {
        if (esDuplicado(evento.eventoId())) {
            return false;
        }
        switch (evento.tipo()) {
            case PEDIDO_CREADO -> pedidosCreados.incrementAndGet();
            case PEDIDO_CONFIRMADO -> pedidosConfirmados.incrementAndGet();
            case PEDIDO_RECHAZADO -> pedidosRechazados.incrementAndGet();
        }
        log.info("Analítica: {} pedidoId={} producto='{}'", evento.tipo(), evento.pedidoId(), evento.producto());
        return true;
    }

    /**
     * Cuenta un evento del tópico de inventario. Devuelve false si era un
     * duplicado.
     */
    public boolean registrarInventario(InventarioEvento evento) {
        if (esDuplicado(evento.eventoId())) {
            return false;
        }
        String producto = normalizar(evento.producto());
        switch (evento.tipo()) {
            case STOCK_DESCONTADO -> {
                int cantidad = evento.cantidad() != null ? evento.cantidad() : 0;
                unidadesVendidas.computeIfAbsent(producto, k -> new AtomicLong()).addAndGet(cantidad);
                if (evento.stockRestante() != null) {
                    // Los eventos de un mismo producto llegan en orden (misma key = misma
                    // partición), así que el último valor guardado es el stock actual.
                    stockRestante.put(producto, evento.stockRestante());
                    if (evento.stockRestante() <= umbralStockBajo) {
                        log.warn("ALERTA stock bajo: producto='{}' stockRestante={} (umbral {})",
                                producto, evento.stockRestante(), umbralStockBajo);
                    }
                }
            }
            case STOCK_RECHAZADO -> {
                String motivo = evento.motivo() != null ? evento.motivo() : SIN_MOTIVO;
                rechazosPorMotivo.computeIfAbsent(motivo, k -> new AtomicLong()).incrementAndGet();
            }
        }
        log.info("Analítica: {} pedidoId={} producto='{}'", evento.tipo(), evento.pedidoId(), producto);
        return true;
    }

    /**
     * Foto del estado actual de los contadores (copias ordenadas, no los mapas
     * internos).
     */
    public AnaliticaResponse resumen() {
        List<String> stockBajo = stockRestante.entrySet().stream()
                .filter(e -> e.getValue() <= umbralStockBajo)
                .map(Map.Entry::getKey)
                .sorted()
                .toList();

        return new AnaliticaResponse(
                new AnaliticaResponse.Pedidos(pedidosCreados.get(), pedidosConfirmados.get(), pedidosRechazados.get()),
                new AnaliticaResponse.Inventario(copia(unidadesVendidas), copia(rechazosPorMotivo),
                        new TreeMap<>(stockRestante), stockBajo, umbralStockBajo),
                new AnaliticaResponse.Eventos(eventosProcesados.size(), duplicados.get(), ultimoEvento));
    }

    private boolean esDuplicado(String eventoId) {
        if (!eventosProcesados.add(eventoId)) {
            duplicados.incrementAndGet();
            log.info("Evento duplicado descartado: eventoId={}", eventoId);
            return true;
        }
        ultimoEvento = LocalDateTime.now();
        return false;
    }

    /**
     * Mismo criterio que la key del tópico de inventario: sin espacios extremos y
     * en minúsculas.
     */
    private static String normalizar(String producto) {
        return producto.trim().toLowerCase();
    }

    private static Map<String, Long> copia(Map<String, AtomicLong> mapa) {
        Map<String, Long> resultado = new TreeMap<>();
        mapa.forEach((clave, valor) -> resultado.put(clave, valor.get()));
        return resultado;
    }
}