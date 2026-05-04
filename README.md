# 🛒 Kafka Shop — Taller Patrones Arquitectónicos Avanzados

Sistema de **5 microservicios** comunicados mediante **Apache Kafka (Confluent)** con **consistencia eventual**, **idempotencia** y **2 bases de datos compartidas**.

---

## 🏗️ Arquitectura

```
                       ┌─────────────────────────────────────────┐
                       │            NOTIFICATION SERVICE          │
                       │   Escucha TODOS los tópicos → Email      │
                       └──────┬──────────┬───────────────┬───────┘
                              │          │               │
           topic: orders      │          │ topic:        │ topic:
                              │          │ payments      │ shipments
    ┌─────────────┐     ┌─────▼──────┐  │  ┌──────────▼──┐  ┌──────────────┐
    │   CLIENT    │────▶│  ORDERING  │  │  │  INVENTORY  │  │   SHIPPING   │
    │  (Postman)  │     │  :3001     │  │  │   :3003     │  │    :3004     │
    └─────────────┘     └─────┬──────┘  │  └──────┬──────┘  └──────┬───────┘
                              │         │         │                 │
                     OrderCreated       │  StockReserved    ShipmentCreated
                              │         │         │                 │
                       topic:orders   ┌─▼──────┐  └──topic:shipments┘
                                      │BILLING │
                                      │ :3002  │
                                      └────────┘
                                    PaymentProcessed
                                      │
                                   topic:payments

    ╔══════════════════╗        ╔══════════════════╗
    ║  DB COMERCIAL    ║        ║  DB LOGÍSTICA    ║
    ║  (PostgreSQL)    ║        ║  (PostgreSQL)    ║
    ║  :5432           ║        ║  :5433           ║
    ║                  ║        ║                  ║
    ║  ● customers     ║        ║  ● products      ║
    ║  ● orders        ║        ║  ● inventory     ║
    ║  ● order_items   ║        ║  ● shipments     ║
    ║  ● payments      ║        ║  ● reservations  ║
    ║                  ║        ║                  ║
    ║  Compartida por: ║        ║  Compartida por: ║
    ║  Ordering+Billing║        ║  Inventory+Ship. ║
    ╚══════════════════╝        ╚══════════════════╝
```

---

## 📋 Flujo de eventos

| Paso | Servicio | Acción | Evento publicado | Tópico |
|------|----------|--------|-----------------|--------|
| 1 | **Ordering** | Recibe HTTP POST, persiste orden | `OrderCreated` | `orders` |
| 2 | **Billing** | Consume `OrderCreated`, procesa pago | `PaymentProcessed` / `PaymentFailed` | `payments` |
| 3 | **Inventory** | Consume `PaymentProcessed`, reserva stock | `StockReserved` / `StockInsufficient` | `shipments` |
| 4 | **Shipping** | Consume `StockReserved`, crea envío | `ShipmentCreated` / `ShipmentFailed` | `shipments` |
| 5 | **Notification** | Consume TODOS los eventos | — (envía email) | — |

---

## 🚀 Levantar el sistema

### Pre-requisitos
- Docker Desktop instalado y corriendo
- Puerto 9092, 3001-3005, 5432, 5433 disponibles

### 1. Configurar email (para recibir notificaciones)

Edita el archivo `.env`:

```env
SMTP_USER=tu-email@gmail.com
SMTP_PASS=tu-app-password-de-16-chars
```

> **Cómo obtener App Password de Gmail:**
> 1. Ve a https://myaccount.google.com/security
> 2. Activa verificación en 2 pasos
> 3. Ve a "Contraseñas de aplicación"
> 4. Genera una para "Correo > Otro"
> 5. Copia los 16 caracteres

### 2. Levantar todo

```bash
docker-compose up --build -d
```

### 3. Verificar que todo esté corriendo

```bash
docker-compose ps
```

Deberías ver todos los servicios en estado `Up`.

---

## 🛍️ IDs de Productos (para usar en Postman)

| ID del Producto | Nombre | Precio (COP) | Stock |
|-----------------|--------|-------------|-------|
| `b1c2d3e4-0001-0001-0001-000000000001` | Laptop Pro 15" | $2,500,000 | 50 |
| `b1c2d3e4-0002-0002-0002-000000000002` | Mouse Inalámbrico | $85,000 | 200 |
| `b1c2d3e4-0003-0003-0003-000000000003` | Teclado Mecánico RGB | $320,000 | 100 |
| `b1c2d3e4-0004-0004-0004-000000000004` | Monitor 27" 4K | $1,800,000 | 30 |
| `b1c2d3e4-0005-0005-0005-000000000005` | Auriculares Bluetooth ANC | $450,000 | 75 |

## 👥 IDs de Clientes (parametrizados)

| ID del Cliente | Nombre | Email |
|----------------|--------|-------|
| `a1b2c3d4-0001-0001-0001-000000000001` | Daniel Saavedra Fonseca | danielsafo@unisabana.edu.co |
| `a1b2c3d4-0002-0002-0002-000000000002` | Daniel Saavedra | daniel.saavedra.fon@gmail.com |
| `a1b2c3d4-0003-0003-0003-000000000003` | María González | maria.gonzalez@example.com |
| `a1b2c3d4-0004-0004-0004-000000000004` | Carlos Rodríguez | carlos.rodriguez@example.com |

---

## 📬 Crear una orden con Postman

### Endpoint
```
POST http://localhost:3001/orders
Content-Type: application/json
```

### Body de ejemplo
```json
{
  "customerId": "a1b2c3d4-0001-0001-0001-000000000001",
  "items": [
    {
      "productId": "b1c2d3e4-0001-0001-0001-000000000001",
      "quantity": 1,
      "unitPrice": 2500000
    }
  ]
}
```

### Importar colección Postman
Importa el archivo `KafkaShop.postman_collection.json` en Postman.

---

## 🔍 Endpoints disponibles

| Servicio | Puerto | Endpoint | Descripción |
|----------|--------|----------|-------------|
| Ordering | 3001 | `POST /orders` | Crear orden |
| Ordering | 3001 | `GET /orders/:id` | Consultar orden |
| Ordering | 3001 | `GET /customers` | Listar clientes |
| Billing | 3002 | `GET /payments/:orderId` | Consultar pago |
| Inventory | 3003 | `GET /products` | Ver productos+stock |
| Shipping | 3004 | `GET /shipments/:orderId` | Consultar envío |
| Kafka UI | 8090 | (browser) | Consola visual Kafka |

---

## 🔄 Idempotencia

Cada servicio implementa idempotencia con una columna `idempotency_key`:
- **Billing**: `payment-{orderId}` — evita procesar el mismo pago dos veces
- **Inventory**: busca `inventory_reservations.order_id` — evita doble reserva
- **Shipping**: `shipment-{orderId}` — evita crear dos envíos para la misma orden

---

## 📊 Consistencia Eventual

El sistema garantiza consistencia eventual entre las dos bases de datos a través de Kafka:
- La **DB Comercial** se actualiza síncronamente por Ordering y Billing
- La **DB Logística** se actualiza cuando Inventory y Shipping consumen los eventos
- Si un servicio falla, Kafka retiene los mensajes hasta que se procesen correctamente (consumer groups + offset management)

---

## 📝 Logs por microservicio

Cada servicio imprime un log estructurado al consumir del tópico:

```
[ORDERING]   📤 Published OrderCreated      | orderId=abc-123 | total=$2500000
[BILLING]    📥 Received from topic [orders] | eventType=OrderCreated | orderId=abc-123
[BILLING]    📤 Published PaymentProcessed   | orderId=abc-123 | status=APPROVED
[INVENTORY]  📥 Received from topic [payments] | eventType=PaymentProcessed | orderId=abc-123
[INVENTORY]  📤 Published StockReserved     | orderId=abc-123 | reserved=true
[SHIPPING]   📥 Received from topic [shipments] | eventType=StockReserved | orderId=abc-123
[SHIPPING]   📤 Published ShipmentCreated   | orderId=abc-123 | tracking=SHP-XXXXXXXXXX
[NOTIFICATION] 📥 Received from topic [orders] | eventType=OrderCreated
[NOTIFICATION] 📧 Email sent to danielsafo@unisabana.edu.co
```

---

## 🛠️ Comandos útiles

```bash
# Ver logs de un servicio
docker-compose logs -f ordering
docker-compose logs -f notification

# Ver logs de todos
docker-compose logs -f

# Detener todo
docker-compose down

# Detener y borrar volúmenes (resetear DBs)
docker-compose down -v

# Reiniciar un servicio
docker-compose restart billing
```

---

## 🔑 Stack tecnológico

| Componente | Tecnología |
|-----------|-----------|
| Mensajería | Apache Kafka (Confluent 7.5) |
| Base de datos | PostgreSQL 15 |
| Microservicios | Node.js 20 + Express |
| Contenerización | Docker + Docker Compose |
| Email | Nodemailer + Gmail SMTP |
| Monitoreo Kafka | Kafka UI (provectuslabs) |
