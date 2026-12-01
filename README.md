# TecnoMarket · Microservicio de mensajería

Microservicio de mensajería de **TecnoMarket**, una tienda en línea de productos tecnológicos construida con arquitectura de microservicios en AWS. Tiene tres responsabilidades: **consumir los eventos de pedidos** de RabbitMQ para generar el ticket y la notificación, **administrar la topología de RabbitMQ** (colas, exchanges y bindings) mediante una API REST protegida, y calcular **analítica de ventas en tiempo real** con los eventos de Kafka.

Proyecto académico · Desarrollo Cloud Native I (Duoc UC).

## Repositorios del proyecto

| Componente | Repositorio |
| --- | --- |
| Pedidos | [Tecnomarket-backend](https://github.com/ClaudioCastiDev/Tecnomarket-backend) |
| Productos y stock | [Tecnomarket-productos](https://github.com/ClaudioCastiDev/Tecnomarket-productos) |
| **Mensajería y administración de RabbitMQ** (este repositorio) | [Tecnomarket-mensajeria](https://github.com/ClaudioCastiDev/Tecnomarket-mensajeria) |
| Frontend (Angular) | [Tecnomarket-frontend](https://github.com/ClaudioCastiDev/Tecnomarket-frontend) |
| Clúster Kafka y administración de tópicos | [Tecnomarket-kafka-admin](https://github.com/ClaudioCastiDev/Tecnomarket-kafka-admin) |

## Qué hace este servicio

1. **Consumidor de `q.ticket`:** genera el ticket de un pedido.
2. **Consumidor de `q.notificaciones`:** genera la notificación a partir de los eventos de pedidos y productos.
3. **API de administración de RabbitMQ:** crea y elimina colas, exchanges y bindings. Solo accesible para el grupo `admin`.
4. **Analítica con Kafka:** consume los tópicos de pedidos e inventario con su propio consumer group y expone el resumen en `GET /api/analitica`.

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

Los consumidores usan `@RabbitListener` con **confirmación manual (ACK manual)** y `prefetch` 10. Los mensajes que no se pueden procesar terminan en la DLQ de su cola y quedan registrados en los logs.

La política detallada de confirmación y reintentos (errores de negocio vs. técnicos, idempotencia y descuento atómico) está documentada en el repositorio de [productos](https://github.com/ClaudioCastiDev/Tecnomarket-productos).

## Analítica con Kafka

```mermaid
flowchart LR
    PED["Pedidos"] -- "PedidoEvento (key pedidoId)" --> TP["tecnomarket.pedidos.eventos"]
    PROD["Productos"] -- "InventarioEvento (key producto)" --> TI["tecnomarket.inventario.eventos"]
    TI -- "grupo pedidos-estado" --> PED
    TP -- "grupo mensajeria-analitica" --> AN["Mensajería: AnaliticaService"]
    TI -- "grupo mensajeria-analitica" --> AN
    AN --> API["GET /api/analitica"]
    TP -. "evento inválido" .-> DLT["*.DLT"]
    TI -. "evento inválido" .-> DLT
```

- **Consumer group propio (`mensajeria-analitica`):** pedidos lee el tópico de inventario con el grupo `pedidos-estado`; mensajería lo lee con otro grupo, así que recibe todos los eventos con sus propios offsets, sin quitárselos a pedidos. Es la diferencia con una cola de RabbitMQ, donde cada mensaje lo recibe un solo consumidor.
- **Paralelismo:** `concurrency: 3` en cada tópico, un consumidor por partición (6 en total). Los contadores usan `AtomicLong` y `ConcurrentHashMap` porque varios hilos los actualizan a la vez.
- **Lo que calcula:** pedidos creados, confirmados y rechazados; unidades vendidas y stock restante por producto; rechazos por motivo (`STOCK_INSUFICIENTE`, `PRODUCTO_NO_ENCONTRADO`, `PRODUCTO_AMBIGUO`).
- **Reacción en tiempo real:** si el stock restante de un producto queda en el umbral (`tecnomarket.kafka.analitica.umbral-stock-bajo`, 5 por defecto) o menos, se registra una **alerta de stock bajo** en el log y el producto aparece en `productosConStockBajo`.
- **Duplicados:** Kafka entrega "al menos una vez". Cada evento trae un `eventoId` único, y uno ya procesado se descarta sin volver a contarse.
- **Errores:** el mensaje se recibe como texto y se convierte en el listener. Un JSON malformado o sin datos obligatorios va directo a `<tópico>.DLT` (misma partición, sin reintentos); un error técnico se reintenta 2 veces con 1 s de espera y luego va al DLT.
- **Configuración:** tópicos, grupo, DLT, reintentos y umbral se definen solo en el bloque `tecnomarket.kafka` del `application.yml` y se leen con `TecnomarketKafkaProperties`. Los tópicos los crea [Tecnomarket-kafka-admin](https://github.com/ClaudioCastiDev/Tecnomarket-kafka-admin); este servicio no publica eventos.

| Método | Ruta | Respuestas |
| --- | --- | --- |
| `GET` | `/api/analitica` | 200 resumen, 401 sin token, 403 sin grupo `admin` |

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

En API Gateway, las 8 rutas de este servicio (las 7 del administrador de RabbitMQ y `/api/analitica`) tienen el autorizador JWT de Cognito: una llamada sin token se rechaza en el gateway, antes de llegar al servicio.

## Stack

Java 17 · Spring Boot 4.1 · Spring Security (OAuth 2.0 Resource Server) · Spring AMQP · Spring Kafka · Maven

## Ejecución local

Requisitos: Java 17, un broker RabbitMQ, el clúster Kafka de [Tecnomarket-kafka-admin](https://github.com/ClaudioCastiDev/Tecnomarket-kafka-admin) y un user pool de Amazon Cognito para validar los tokens.

Las credenciales de RabbitMQ y la dirección de Kafka (`KAFKA_BOOTSTRAP_SERVERS`, por defecto `localhost:9092,localhost:9093,localhost:9094`) se leen de variables de entorno (ver `src/main/resources/application.yml`).

```bash
./mvnw spring-boot:run
```

## Pruebas

```bash
./mvnw test
```

55 pruebas con JUnit 5 y Mockito. Cubren la lógica de `RabbitAdminService`, la validación de entradas, las reglas de seguridad, el comportamiento de los consumidores de RabbitMQ y los consumidores y contadores de analítica Kafka. Las pruebas no necesitan un Kafka real: los listeners no se inician (`src/test/resources/application.properties`).

Resultado conjunto de los cinco repositorios: 195 pruebas automatizadas, 0 fallos.

Pruebas funcionales verificadas sobre el sistema desplegado:

| Prueba | Resultado |
| --- | --- |
| Crear una cola desde el administrador | 201 |
| Eliminar una cola de la topología base | 409 |
| Usuario sin grupo `admin` usa el administrador | 403 |
| Llamada sin token al gateway (`/api/queues/...`, `/api/analitica`) | 401 (rechazada por API Gateway) |
| Analítica después de pedidos confirmados y rechazados | 200, contadores actualizados en tiempo real |

## Despliegue

| Componente | Dónde corre |
| --- | --- |
| Pedidos (8081), productos (8082), mensajería (8083) y administración de Kafka (8084) | Instancia **Amazon EC2** (t3.large), como servicios de `systemd` con reinicio automático |
| Bases de datos de pedidos y productos | **Amazon RDS (MySQL)** |
| RabbitMQ (2 nodos en clúster: `rabbit1` y `rabbit2`) | **Docker Compose** en la misma EC2; el puerto AMQP (5672) no se expone a internet |
| Kafka (3 ZooKeeper + 3 brokers) y Kafka UI | **Docker Compose** en la misma EC2; puertos publicados solo en `127.0.0.1` (Kafka UI se abre con túnel SSH) |
| API Manager | **AWS API Gateway** (HTTP API, stage `test`): 17 rutas, todas con el autorizador JWT de Cognito, y CORS limitado a los orígenes del frontend |
| Frontend | **AWS Amplify Hosting** |
| Identidad (IDaaS) | **Amazon Cognito** |

> El proyecto corre en AWS Academy Learner Lab, entorno que detiene los recursos al finalizar cada sesión, por lo que no hay una URL pública permanente. El clúster de RabbitMQ tarda alrededor de un minuto en estar disponible tras un reinicio.

## Limitaciones conocidas y mejoras propuestas

| Limitación | Mejora propuesta |
| --- | --- |
| Las colas son clásicas y residen en un solo nodo del clúster. | Migrar a *quorum queues*, replicadas entre nodos. |
| El ticket se genera aunque el descuento de stock falle. | Patrón Saga con evento de compensación. |
| La analítica vive en memoria: al reiniciar el servicio los contadores parten en 0. | Guardarla en una base de datos, o leer el tópico desde el inicio en cada arranque. |
| Los puertos de los servicios están abiertos en el Security Group para que API Gateway llegue a la EC2 (cada servicio igual valida el JWT). | VPC Link de API Gateway hacia un balanceador privado, sin puertos públicos. |
| Credenciales en archivos de entorno de la instancia. | AWS Secrets Manager o Parameter Store. |

## Autores

Claudio Castillo · [GitHub](https://github.com/ClaudioCastiDev) · [LinkedIn](https://www.linkedin.com/in/claudiocastillo-)
Santiago Lopez