// ═══════════════════════════════════════════════════
//  SHIPPING SERVICE
//  - Consumes StockReserved ← topic: shipments
//  - Creates shipment record (idempotent)
//  - Publishes ShipmentCreated / ShipmentFailed → topic: shipments
// ═══════════════════════════════════════════════════
const express  = require('express');
const morgan   = require('morgan');
const { createKafkaClient } = require('../shared/kafka');
const { createDbPool }      = require('../shared/db');
const { TOPICS, EVENT_TYPES, buildEvent } = require('../shared/events');

const app  = express();
const PORT = process.env.PORT || 3004;
app.use(express.json());
app.use(morgan('dev'));

const pool     = createDbPool();
const kafka    = createKafkaClient('shipping-service');
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'shipping-group' });

app.get('/health', (req, res) => res.json({ status: 'UP', service: 'shipping' }));

app.get('/shipments/:orderId', async (req, res) => {
  try {
    const { rows } = await pool.query('SELECT * FROM shipments WHERE order_id = $1', [req.params.orderId]);
    if (!rows.length) return res.status(404).json({ error: 'Shipment not found' });
    res.json(rows[0]);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

function generateTrackingCode() {
  const chars = 'ABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789';
  let code = 'SHP-';
  for (let i = 0; i < 10; i++) code += chars[Math.floor(Math.random() * chars.length)];
  return code;
}

async function startConsumer() {
  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: TOPICS.SHIPMENTS, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());

      console.log(`[SHIPPING] Received from topic [${topic}] | eventType=${event.eventType} | orderId=${event.orderId}`);

      if (event.eventType !== EVENT_TYPES.STOCK_RESERVED) return;

      const { order, customer, items, payment } = event.payload;
      const idempotencyKey = `shipment-${order.id}`;

      // ── IDEMPOTENCY CHECK ─────────────────────
      const existing = await pool.query(
        'SELECT * FROM shipments WHERE idempotency_key = $1',
        [idempotencyKey]
      );
      if (existing.rows.length > 0) {
        console.log(`[SHIPPING] Duplicate — shipment already created for orderId=${order.id}`);
        return;
      }

      const client = await pool.connect();
      try {
        await client.query('BEGIN');

        const trackingCode = generateTrackingCode();
        const shipRes = await client.query(
          `INSERT INTO shipments (order_id, status, tracking_code, carrier, estimated_days, shipped_at, idempotency_key)
           VALUES ($1, 'PROCESSING', $2, 'DHL', 5, NOW(), $3) RETURNING *`,
          [order.id, trackingCode, idempotencyKey]
        );

        await client.query('COMMIT');

        const outEvent = buildEvent(EVENT_TYPES.SHIPMENT_CREATED, {
          shipment: shipRes.rows[0],
          order,
          customer,
          items,
          payment,
        }, order.id);

        await producer.send({
          topic: TOPICS.SHIPMENTS,
          messages: [{ key: order.id, value: JSON.stringify(outEvent) }],
        });

        console.log(`[SHIPPING] 📤 Published ShipmentCreated | orderId=${order.id} | tracking=${trackingCode}`);
      } catch (err) {
        await client.query('ROLLBACK');
        console.error('[SHIPPING] Error creating shipment:', err.message);

        const failEvent = buildEvent(EVENT_TYPES.SHIPMENT_FAILED, { order, customer, error: err.message }, order.id);
        await producer.send({
          topic: TOPICS.SHIPMENTS,
          messages: [{ key: order.id, value: JSON.stringify(failEvent) }],
        });
      } finally {
        client.release();
      }
    },
  });
}

startConsumer().then(() => {
  console.log('[SHIPPING] Kafka consumer started — listening on topic: shipments');
  app.listen(PORT, () => console.log(`[SHIPPING] HTTP server on port ${PORT}`));
}).catch(console.error);
