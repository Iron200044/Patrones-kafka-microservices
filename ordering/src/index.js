// ═══════════════════════════════════════════════════
//  ORDERING SERVICE
//  - Persists orders in DB Comercial
//  - Publishes OrderCreated → topic: orders
// ═══════════════════════════════════════════════════
const express  = require('express');
const morgan   = require('morgan');
const { createKafkaClient } = require('../shared/kafka');
const { createDbPool }      = require('../shared/db');
const { TOPICS, EVENT_TYPES, buildEvent } = require('../shared/events');

const app  = express();
const PORT = process.env.PORT || 3001;

app.use(express.json());
app.use(morgan('dev'));

// ── DB & Kafka setup ─────────────────────────────
const pool = createDbPool();
const kafka = createKafkaClient('ordering-service');
const producer = kafka.producer();

async function init() {
  await producer.connect();
  console.log('[ORDERING] Kafka producer connected');
}

// ── Health ────────────────────────────────────────
app.get('/health', (req, res) => res.json({ status: 'UP', service: 'ordering' }));

// ── GET /customers — helper to know available customers
app.get('/customers', async (req, res) => {
  try {
    const { rows } = await pool.query('SELECT id, name, email FROM customers ORDER BY name');
    res.json(rows);
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── POST /orders ──────────────────────────────────
// Body: { customerId, items: [{ productId, quantity, unitPrice }] }
app.post('/orders', async (req, res) => {
  const { customerId, items } = req.body;

  // ── Validate ──────────────────────────────────
  if (!customerId || !Array.isArray(items) || items.length === 0) {
    return res.status(400).json({ error: 'customerId and items[] are required' });
  }

  // ── Calculate total ───────────────────────────
  const totalAmount = items.reduce((sum, i) => sum + (i.quantity * i.unitPrice), 0);

  const client = await pool.connect();
  try {
    await client.query('BEGIN');

    // ── 1. Persist order ──────────────────────────
    const orderRes = await client.query(
      `INSERT INTO orders (customer_id, status, total_amount)
       VALUES ($1, 'PENDING', $2) RETURNING *`,
      [customerId, totalAmount]
    );
    const order = orderRes.rows[0];

    // ── 2. Persist items ──────────────────────────
    for (const item of items) {
      await client.query(
        `INSERT INTO order_items (order_id, product_id, quantity, unit_price)
         VALUES ($1, $2, $3, $4)`,
        [order.id, item.productId, item.quantity, item.unitPrice]
      );
    }

    await client.query('COMMIT');

    // ── 3. Get customer info ──────────────────────
    const custRes = await pool.query('SELECT * FROM customers WHERE id = $1', [customerId]);
    const customer = custRes.rows[0];

    // ── 4. Publish OrderCreated ───────────────────
    const event = buildEvent(
      EVENT_TYPES.ORDER_CREATED,
      { order, items, customer },
      order.id
    );

    await producer.send({
      topic: TOPICS.ORDERS,
      messages: [{
        key:   order.id,
        value: JSON.stringify(event),
      }],
    });

    console.log(`[ORDERING] 📤 Published ${EVENT_TYPES.ORDER_CREATED} | orderId=${order.id} | total=$${totalAmount}`);

    res.status(201).json({ message: 'Order created', order, items });
  } catch (err) {
    await client.query('ROLLBACK');
    console.error('[ORDERING] Error creating order:', err.message);
    res.status(500).json({ error: err.message });
  } finally {
    client.release();
  }
});

// ── GET /orders/:id ───────────────────────────────
app.get('/orders/:id', async (req, res) => {
  try {
    const { rows } = await pool.query(
      `SELECT o.*, c.name as customer_name, c.email as customer_email
       FROM orders o JOIN customers c ON o.customer_id = c.id
       WHERE o.id = $1`,
      [req.params.id]
    );
    if (!rows.length) return res.status(404).json({ error: 'Order not found' });

    const items = await pool.query('SELECT * FROM order_items WHERE order_id = $1', [req.params.id]);
    res.json({ ...rows[0], items: items.rows });
  } catch (err) {
    res.status(500).json({ error: err.message });
  }
});

// ── Start ─────────────────────────────────────────
init().then(() => {
  app.listen(PORT, () => {
    console.log(`[ORDERING] Listening on port ${PORT}`);
    console.log(`[ORDERING] Available product IDs (from DB Logística seed):`);
    console.log(`  b1c2d3e4-0001-0001-0001-000000000001 → Laptop Pro 15"`);
    console.log(`  b1c2d3e4-0002-0002-0002-000000000002 → Mouse Inalámbrico`);
    console.log(`  b1c2d3e4-0003-0003-0003-000000000003 → Teclado Mecánico`);
    console.log(`  b1c2d3e4-0004-0004-0004-000000000004 → Monitor 27" 4K`);
    console.log(`  b1c2d3e4-0005-0005-0005-000000000005 → Auriculares Bluetooth`);
  });
}).catch(console.error);
