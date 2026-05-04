// ═══════════════════════════════════════════════════
//  INVENTORY SERVICE
//  - Consumes  PaymentProcessed  ← topic: payments
//  - Validates & reserves stock (idempotent)
//  - Publishes StockReserved / StockInsufficient → topic: shipments
// ═══════════════════════════════════════════════════
const express  = require('express');
const morgan   = require('morgan');
const { createKafkaClient } = require('../shared/kafka');
const { createDbPool }      = require('../shared/db');
const { TOPICS, EVENT_TYPES, buildEvent } = require('../shared/events');

const app  = express();
const PORT = process.env.PORT || 3003;
app.use(express.json());
app.use(morgan('dev'));

const pool     = createDbPool();
const kafka    = createKafkaClient('inventory-service');
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'inventory-group' });

app.get('/health', (req, res) => res.json({ status: 'UP', service: 'inventory' }));

app.get('/products', async (req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT p.id, p.name, p.sku, p.price, i.stock_quantity, i.reserved,
              (i.stock_quantity - i.reserved) AS available
       FROM products p JOIN inventory i ON p.id = i.product_id
       ORDER BY p.name`
    );
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

async function startConsumer() {
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: TOPICS.PAYMENTS, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());

      console.log(`[INVENTORY] 📥 Received from topic [${topic}] | eventType=${event.eventType} | orderId=${event.orderId}`);

      if (event.eventType !== EVENT_TYPES.PAYMENT_PROCESSED) return;

      const { order, customer, items, payment } = event.payload;
      const idempotencyKey = `reserve-${order.id}`;

      // ── IDEMPOTENCY CHECK ─────────────────────
      const existing = await pool.query(
        'SELECT id FROM inventory_reservations WHERE order_id = $1',
        [order.id]
      );
      if (existing.rows.length > 0) {
        console.log(`[INVENTORY] ⚠️  Duplicate — stock already reserved for orderId=${order.id}`);
        return;
      }

      const client = await pool.connect();
      let allReserved = true;
      const insufficientProducts = [];

      try {
        await client.query('BEGIN');

        for (const item of items) {
          // Lock row for update
          const inv = await client.query(
            `SELECT * FROM inventory WHERE product_id = $1 FOR UPDATE`,
            [item.productId]
          );

          if (!inv.rows.length) {
            allReserved = false;
            insufficientProducts.push({ productId: item.productId, reason: 'Not found' });
            continue;
          }

          const available = inv.rows[0].stock_quantity - inv.rows[0].reserved;
          if (available < item.quantity) {
            allReserved = false;
            insufficientProducts.push({
              productId: item.productId,
              requested: item.quantity,
              available,
            });
            continue;
          }

          // Reserve stock
          await client.query(
            `UPDATE inventory SET reserved = reserved + $1, updated_at = NOW()
             WHERE product_id = $2`,
            [item.quantity, item.productId]
          );
        }

        if (allReserved) {
          // Record reservation for idempotency
          for (const item of items) {
            await client.query(
              `INSERT INTO inventory_reservations (order_id, product_id, quantity)
               VALUES ($1, $2, $3)`,
              [order.id, item.productId, item.quantity]
            );
          }
        }

        await client.query('COMMIT');

        const eventType = allReserved ? EVENT_TYPES.STOCK_RESERVED : EVENT_TYPES.STOCK_INSUFFICIENT;
        const outEvent  = buildEvent(eventType, {
          order, customer, items, payment,
          ...(allReserved ? {} : { insufficientProducts }),
        }, order.id);

        await producer.send({
          topic: TOPICS.SHIPMENTS,
          messages: [{ key: order.id, value: JSON.stringify(outEvent) }],
        });

        console.log(`[INVENTORY] 📤 Published ${eventType} | orderId=${order.id} | reserved=${allReserved}`);
      } catch (err) {
        await client.query('ROLLBACK');
        console.error('[INVENTORY] ❌ Error reserving stock:', err.message);
      } finally {
        client.release();
      }
    },
  });
}

startConsumer().then(() => {
  console.log('[INVENTORY] ✅ Kafka consumer started — listening on topic: payments');
  app.listen(PORT, () => console.log(`[INVENTORY] 🚀 HTTP server on port ${PORT}`));
}).catch(console.error);
