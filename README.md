# TecnoMarket · Microservicio de mensajería

Microservicio de mensajería de **TecnoMarket**, una tienda en línea de productos tecnológicos construida con arquitectura de microservicios en AWS. Tiene dos responsabilidades: **consumir los eventos de pedidos** para generar el ticket y la notificación, y **administrar la topología de RabbitMQ** (colas, exchanges y bindings) mediante una API REST protegida.

Proyecto académico · Desarrollo Cloud Native I (Duoc UC).

## Repositorios del proyecto

| Componente | Repositorio |
| --- | --- |
| Pedidos | [Tecnomarket-backend](https://github.com/ClaudioCastiDev/Tecnomarket-backend) |
| Productos y stock | [Tecnomarket-productos](https://github.com/ClaudioCastiDev/Tecnomarket-productos) |
| **Mensajería y administración de RabbitMQ** (este repositorio) | [Tecnomarket-mensajeria](https://github.com/ClaudioCastiDev/Tecnomarket-mensajeria) |
| Frontend (Angular) | [Tecnomarket-frontend](https://github.com/ClaudioCastiDev/Tecnomarket-frontend) |

## Qué hace este servicio

1. **Consumidor de `q.ticket`:** genera el ticket de un pedido.
2. **Consumidor de `q.notificaciones`:** genera la notificación a partir de los eventos de pedidos y productos.
3. **API de administración de RabbitMQ:** crea y elimina colas, exchanges y bindings. Solo accesible para el grupo `admin`.

No requiere base de datos propia.

## Topología de mensajería

```mermaid
flowchart LR
    PED["Pedidos"] -- "pedido.stock" --> EXD["tecnomarket.pedidos.direct"]
    PED -- "pedido.ticket" --> EXD
    PED -- "pedido.#" --> EXT["tecnomarket.eventos.topic"]
    EXD --> QS["q.stock"]
    EXD --> QT["q.ticket"]
    EXT --> QN["q.notificaciones"]
    QS --> PROD["Productos: descuenta stock"]
    QT --> MSG["Mensajería: genera ticket"]
    QN --> MSG2["Mensajería: notificación"]
    QS -. "rechazo" .-> DLX["tecnomarket.dlx"]
    QT -. "rechazo" .-> DLX
    QN -. "rechazo" .-> DLX
    DLX --> DLQ["Una DLQ por cola (*.dlq)"]
```

| Exchange | Tipo | Routing key | Cola | Consumidor |
| --- | --- | --- | --- | --- |
| `tecnomarket.pedidos.direct` | direct | `pedido.stock` | `q.stock` | Productos: descuenta el stock |
| `tecnomarket.pedidos.direct` | direct | `pedido.ticket` | `q.ticket` | Mensajería: genera el ticket |
| `tecnomarket.eventos.topic` | topic | `pedido.#`, `producto.#` | `q.notificaciones` | Mensajería: notificación |
| `tecnomarket.dlx` | direct | Nombre de la DLQ | Una DLQ por cola (`*.dlq`) | Revisión manual |

- El exchange **direct** entrega cada mensaje a una única cola según su routing key, lo que corresponde a tareas dirigidas (stock y ticket).
- El exchange **topic** distribuye por patrón, de modo que un nuevo servicio puede suscribirse a `pedido.#` sin modificar el código de pedidos.
- Cada cola principal declara su *dead letter exchange*, por lo que un mensaje rechazado termina en su DLQ.

Los nombres de exchanges, colas, DLQ y routing keys se definen solo en el bloque `tecnomarket.rabbit` del `application.yml` (con los mismos valores en los tres servicios) y se leen mediante clases de propiedades tipadas. Las colas, exchanges y bindings se declaran como beans en `RabbitTopologyConfig`.

## Consumidores

Los consumidores usan `@RabbitListener` con **confirmación manual (ACK manual)** y `prefetch` 1. Los mensajes que no se pueden procesar terminan en la DLQ de su cola y quedan registrados en los logs.

La política detallada de confirmación y reintentos (errores de negocio vs. técnicos, idempotencia y descuento atómico) está documentada en el repositorio de [productos](https://github.com/ClaudioCastiDev/Tecnomarket-productos).

## API de administración

Toda la lógica reside en `RabbitAdminService`; el controlador solo atiende HTTP. Los datos de entrada se validan con DTOs, y la **topología base del sistema está protegida contra eliminación**.

| Método | Ruta | Respuestas |
| --- | --- | --- |
| `POST` | `/api/queues` | 201 creada, 400 datos inválidos |
| `GET` | `/api/queues/{name}` | 200 encontrada, 404 no existe |
| `DELETE` | `/api/queues/{name}` | 204 eliminada, 404 no existe, 409 topología base |
| `POST` | `/api/exchanges` | 201 creado, 400 datos inválidos |
| `DELETE` | `/api/exchanges/{name}` | 204 eliminado, 409 topología base |
| `POST` / `DELETE` | `/api/bindings` | 201 creado, 204 eliminado, 409 topología base |

## Seguridad

El servicio es un *resource server* OAuth 2.0 (Spring Security) que valida los tokens emitidos por Amazon Cognito. Como los access tokens de Cognito no incluyen el claim `aud`, se implementó un validador propio que verifica `client_id`, además del emisor, la firma (claves JWKS del user pool) y la vigencia.

Todas las rutas `/api/**` de este servicio requieren pertenecer al grupo **`admin`** (rol `ADMIN`).

- Sin token, o con token alterado o vencido → **401**.
- Usuario autenticado sin el grupo `admin` → **403**.

## Stack

Java 17 · Spring Boot 4.1 · Spring Security (OAuth 2.0 Resource Server) · Spring AMQP · Maven

## Ejecución local

Requisitos: Java 17, un broker RabbitMQ y un user pool de Amazon Cognito para validar los tokens.

Las credenciales de RabbitMQ se leen de variables de entorno (ver `src/main/resources/application.yml`).

```bash
./mvnw spring-boot:run
```

## Pruebas

```bash
./mvnw test
```

39 pruebas con JUnit 5 y Mockito. Cubren la lógica de `RabbitAdminService`, la validación de entradas, las reglas de seguridad y el comportamiento de los consumidores.

Resultado conjunto de los cuatro repositorios: 98 pruebas automatizadas, 0 fallos.

Pruebas funcionales verificadas sobre el sistema desplegado:

| Prueba | Resultado |
| --- | --- |
| Crear una cola desde el administrador | 201 |
| Eliminar una cola de la topología base | 409 |
| Usuario sin grupo `admin` usa el administrador | 403 |
| Llamada sin token | 401 |

## Despliegue

- Se ejecuta en una instancia **Amazon EC2** como servicio de `systemd` (reinicio automático), junto a los servicios de pedidos y productos.
- RabbitMQ funciona como **clúster de dos nodos** (`rabbit1` y `rabbit2`) con Docker Compose en la misma instancia. El puerto AMQP (5672) no se expone a internet.
- Las rutas de administración se publican en **AWS API Gateway** (HTTP API) mediante 7 rutas hacia este servicio.

> El proyecto corre en AWS Academy Learner Lab, entorno que detiene los recursos al finalizar cada sesión, por lo que no hay una URL pública permanente. El clúster de RabbitMQ tarda alrededor de un minuto en estar disponible tras un reinicio.

## Limitaciones conocidas y mejoras propuestas

| Limitación | Mejora propuesta |
| --- | --- |
| El autorizador JWT del API Gateway no estaba asociado a las 7 rutas del administrador; la respuesta 401 sin token provenía del propio servicio, no del gateway. La seguridad se mantiene porque el servicio valida el token. | Asociar el autorizador a esas rutas, volver a implementar la etapa y verificar que el gateway responda `Unauthorized`. |
| Las colas son clásicas y residen en un solo nodo del clúster. | Migrar a *quorum queues*, replicadas entre nodos. |
| El ticket se genera aunque el descuento de stock falle. | Patrón Saga con evento de compensación. |
| Credenciales en archivos de entorno de la instancia. | AWS Secrets Manager o Parameter Store. |

## Autores

Claudio Castillo · [GitHub](https://github.com/ClaudioCastiDev) · [LinkedIn](https://www.linkedin.com/in/claudiocastillo-)
Santiago Lopez
