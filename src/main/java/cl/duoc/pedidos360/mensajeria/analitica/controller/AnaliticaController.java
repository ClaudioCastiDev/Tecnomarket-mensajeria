package cl.duoc.pedidos360.mensajeria.analitica.controller;

import cl.duoc.pedidos360.mensajeria.analitica.dto.AnaliticaResponse;
import cl.duoc.pedidos360.mensajeria.analitica.service.AnaliticaService;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

/**
 * Analítica de ventas en tiempo real (solo grupo admin, igual que el resto de
 * /api/**).
 *
 * GET /api/analitica resumen calculado con los eventos de Kafka 200
 */
@RestController
@RequestMapping("/api/analitica")
public class AnaliticaController {

    private final AnaliticaService service;

    public AnaliticaController(AnaliticaService service) {
        this.service = service;
    }

    @GetMapping
    public AnaliticaResponse resumen() {
        return service.resumen();
    }
}