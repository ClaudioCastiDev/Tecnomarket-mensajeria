package cl.duoc.pedidos360.mensajeria.analitica;

import cl.duoc.pedidos360.mensajeria.analitica.dto.AnaliticaResponse;
import cl.duoc.pedidos360.mensajeria.analitica.service.AnaliticaService;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.webmvc.test.autoconfigure.AutoConfigureMockMvc;
import org.springframework.security.core.authority.SimpleGrantedAuthority;
import org.springframework.test.context.TestPropertySource;
import org.springframework.test.context.bean.override.mockito.MockitoBean;
import org.springframework.test.web.servlet.MockMvc;

import java.time.LocalDateTime;
import java.util.List;
import java.util.Map;

import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.security.test.web.servlet.request.SecurityMockMvcRequestPostProcessors.jwt;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

/**
 * GET /api/analitica: 401 sin token, 403 sin rol admin y 200 con el resumen.
 */
@SpringBootTest
@AutoConfigureMockMvc
@TestPropertySource(properties = {
        "spring.rabbitmq.listener.simple.auto-startup=false",
        "management.health.rabbit.enabled=false" })
class AnaliticaControllerTest {

    @Autowired
    private MockMvc mvc;

    @MockitoBean
    private AnaliticaService service;

    @Test
    void sinToken_devuelve401() throws Exception {
        mvc.perform(get("/api/analitica"))
                .andExpect(status().isUnauthorized());
        verifyNoInteractions(service);
    }

    @Test
    void clienteSinRolAdmin_devuelve403() throws Exception {
        mvc.perform(get("/api/analitica").with(jwt().authorities(new SimpleGrantedAuthority("ROLE_CLIENTE"))))
                .andExpect(status().isForbidden());
        verifyNoInteractions(service);
    }

    @Test
    void admin_recibeElResumen() throws Exception {
        when(service.resumen()).thenReturn(new AnaliticaResponse(
                new AnaliticaResponse.Pedidos(3, 1, 2),
                new AnaliticaResponse.Inventario(Map.of("mouse inalámbrico", 2L), Map.of("STOCK_INSUFICIENTE", 1L),
                        Map.of("mouse inalámbrico", 38), List.of(), 5),
                new AnaliticaResponse.Eventos(6, 0, LocalDateTime.of(2026, 11, 30, 19, 0))));

        mvc.perform(get("/api/analitica").with(jwt().authorities(new SimpleGrantedAuthority("ROLE_ADMIN"))))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.pedidos.creados").value(3))
                .andExpect(jsonPath("$.pedidos.rechazados").value(2))
                .andExpect(jsonPath("$.inventario.rechazosPorMotivo.STOCK_INSUFICIENTE").value(1))
                .andExpect(jsonPath("$.eventos.procesados").value(6));
    }
}