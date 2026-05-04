-- ══════════════════════════════════════════════
--  DB COMERCIAL — Ordering + Billing
-- ══════════════════════════════════════════════

CREATE TABLE IF NOT EXISTS customers (
  id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name         VARCHAR(100) NOT NULL,
  email        VARCHAR(150) UNIQUE NOT NULL,
  phone        VARCHAR(20),
  address      TEXT,
  created_at   TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS orders (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  customer_id     UUID NOT NULL REFERENCES customers(id),
  status          VARCHAR(30) NOT NULL DEFAULT 'PENDING',
  total_amount    NUMERIC(12,2) NOT NULL,
  created_at      TIMESTAMP DEFAULT NOW(),
  updated_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS order_items (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id    UUID NOT NULL REFERENCES orders(id),
  product_id  UUID NOT NULL,
  quantity    INT NOT NULL,
  unit_price  NUMERIC(12,2) NOT NULL
);

CREATE TABLE IF NOT EXISTS payments (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id        UUID NOT NULL UNIQUE REFERENCES orders(id),
  status          VARCHAR(30) NOT NULL DEFAULT 'PENDING',
  amount          NUMERIC(12,2) NOT NULL,
  payment_method  VARCHAR(50) DEFAULT 'CREDIT_CARD',
  processed_at    TIMESTAMP,
  idempotency_key VARCHAR(100) UNIQUE
);

-- ── SEED: Customers ──────────────────────────
INSERT INTO customers (id, name, email, phone, address) VALUES
  ('a1b2c3d4-0001-0001-0001-000000000001', 'Daniel Saavedra Fonseca', 'danielsafo@unisabana.edu.co', '+57 300 111 2233', 'Calle 123 #45-67, Bogotá'),
  ('a1b2c3d4-0002-0002-0002-000000000002', 'Daniel Saavedra', 'daniel.saavedra.fon@gmail.com', '+57 310 222 3344', 'Carrera 15 #80-20, Bogotá'),
  ('a1b2c3d4-0003-0003-0003-000000000003', 'María González', 'maria.gonzalez@example.com', '+57 320 333 4455', 'Av. El Dorado #100-50, Bogotá'),
  ('a1b2c3d4-0004-0004-0004-000000000004', 'Carlos Rodríguez', 'carlos.rodriguez@example.com', '+57 315 444 5566', 'Calle 72 #10-34, Medellín'),
  ('a1b2c3d4-0005-0005-0005-000000000099', 'Samuel Acero', 'sacerogarcia@gmail.com', '+57 300 000 0000', 'Bogota')
ON CONFLICT (email) DO NOTHING;

-- ── Index for idempotency ─────────────────────
CREATE INDEX IF NOT EXISTS idx_payments_order_id ON payments(order_id);
CREATE INDEX IF NOT EXISTS idx_orders_customer_id ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
