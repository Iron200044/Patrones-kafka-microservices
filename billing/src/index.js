// ═══════════════════════════════════════════════════
//  BILLING SERVICE
//  - Consumes  OrderCreated  ← topic: orders
//  - Persists  payment record (idempotent)
//  - Publishes PaymentProcessed/PaymentFailed → topic: payments
// ═══════════════════════════════════════════════════
const express  = require('express');
const morgan   = require('morgan');
const { createKafkaClient } = require('../shared/kafka');
const { createDbPool }      = require('../shared/db');
const { TOPICS, EVENT_TYPES, buildEvent } = require('../shared/events');

const app  = express();
const PORT = process.env.PORT || 3002;
app.use(express.json());
app.use(morgan('dev'));

const pool     = createDbPool();
const kafka    = createKafkaClient('billing-service');
const producer = kafka.producer();
const consumer = kafka.consumer({ groupId: 'billing-group' });

// ── Health ────────────────────────────────────────
app.get('/health', (req, res) => res.json({ status: 'UP', service: 'billing' }));

// ── GET /payments/:orderId ────────────────────────
app.get('/payments/:orderId', async (req, res) => {
  try {
    const { rows } = await pool.query('SELECT * FROM payments WHERE order_id = $1', [req.params.orderId]);
    if (!rows.length) return res.status(404).json({ error: 'Payment not found' });
    res.json(rows[0]);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── Process payment (simulated — 95% success rate) ─
async function processPayment(order, customer) {
  // Simulate payment gateway — 95% approval
  const approved = Math.random() < 0.95;
  return { approved, method: 'CREDIT_CARD' };
}

// ── Kafka Consumer ────────────────────────────────
async function startConsumer() {
  await consumer.connect();
  await producer.connect();

  await consumer.subscribe({ topic: TOPICS.ORDERS, fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const raw = message.value.toString();
      const event = JSON.parse(raw);

      console.log(`[BILLING] 📥 Received from topic [${topic}] | eventType=${event.eventType} | orderId=${event.orderId}`);

      // Only handle OrderCreated
      if (event.eventType !== EVENT_TYPES.ORDER_CREATED) return;

      const { order, customer } = event.payload;
      const idempotencyKey = `payment-${order.id}`;

      // ── IDEMPOTENCY CHECK ─────────────────────
      const existing = await pool.query(
        'SELECT * FROM payments WHERE idempotency_key = $1',
        [idempotencyKey]
      );
      if (existing.rows.length > 0) {
        console.log(`[BILLING] ⚠️  Duplicate event — payment already processed for orderId=${order.id}`);
        return;
      }

      // ── Process payment ───────────────────────
      const result = await processPayment(order, customer);

      const client = await pool.connect();
      try {
        await client.query('BEGIN');

        const payStatus = result.approved ? 'APPROVED' : 'REJECTED';

        // Persist payment
        const payRes = await client.query(
          `INSERT INTO payments (order_id, status, amount, payment_method, processed_at, idempotency_key)
           VALUES ($1, $2, $3, $4, NOW(), $5) RETURNING *`,
          [order.id, payStatus, order.total_amount, result.method, idempotencyKey]
        );

        // Update order status
        await client.query(
          `UPDATE orders SET status = $1, updated_at = NOW() WHERE id = $2`,
          [result.approved ? 'PAYMENT_APPROVED' : 'PAYMENT_FAILED', order.id]
        );

        await client.query('COMMIT');

        // Publish result event
        const eventType = result.approved ? EVENT_TYPES.PAYMENT_PROCESSED : EVENT_TYPES.PAYMENT_FAILED;
        const outEvent  = buildEvent(eventType, {
          payment: payRes.rows[0],
          order,
          customer,
          items: event.payload.items,
        }, order.id);

        await producer.send({
          topic: TOPICS.PAYMENTS,
          messages: [{ key: order.id, value: JSON.stringify(outEvent) }],
        });

        console.log(`[BILLING] 📤 Published ${eventType} | orderId=${order.id} | status=${payStatus} | amount=${order.total_amount}`);
      } catch (err) {
        await client.query('ROLLBACK');
        console.error('[BILLING] ❌ Error processing payment:', err.message);
      } finally {
        client.release();
      }
    },
  });
}

startConsumer().then(() => {
  console.log('[BILLING] ✅ Kafka consumer started — listening on topic: orders');
  app.listen(PORT, () => console.log(`[BILLING] 🚀 HTTP server on port ${PORT}`));
}).catch(console.error);
