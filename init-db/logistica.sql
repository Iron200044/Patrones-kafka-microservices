-- ══════════════════════════════════════════════
--  DB LOGÍSTICA — Inventory + Shipping
-- ══════════════════════════════════════════════

CREATE TABLE IF NOT EXISTS products (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  name        VARCHAR(150) NOT NULL,
  description TEXT,
  price       NUMERIC(12,2) NOT NULL,
  sku         VARCHAR(50) UNIQUE NOT NULL,
  created_at  TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inventory (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  product_id      UUID NOT NULL UNIQUE REFERENCES products(id),
  stock_quantity  INT NOT NULL DEFAULT 0,
  reserved        INT NOT NULL DEFAULT 0,
  updated_at      TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS shipments (
  id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id        UUID NOT NULL UNIQUE,
  status          VARCHAR(30) NOT NULL DEFAULT 'PENDING',
  tracking_code   VARCHAR(50) UNIQUE,
  carrier         VARCHAR(50) DEFAULT 'DHL',
  estimated_days  INT DEFAULT 5,
  shipped_at      TIMESTAMP,
  idempotency_key VARCHAR(100) UNIQUE
);

CREATE TABLE IF NOT EXISTS inventory_reservations (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  order_id    UUID NOT NULL UNIQUE,
  product_id  UUID NOT NULL,
  quantity    INT NOT NULL,
  reserved_at TIMESTAMP DEFAULT NOW()
);

-- ── SEED: Products ───────────────────────────
INSERT INTO products (id, name, description, price, sku) VALUES
  ('b1c2d3e4-0001-0001-0001-000000000001', 'Laptop Pro 15"',      'Laptop de alto rendimiento 16GB RAM 512GB SSD', 2500000.00, 'LAP-PRO-15'),
  ('b1c2d3e4-0002-0002-0002-000000000002', 'Mouse Inalámbrico',   'Mouse ergonómico con batería recargable',        85000.00,  'MOU-WIR-01'),
  ('b1c2d3e4-0003-0003-0003-000000000003', 'Teclado Mecánico',    'Teclado mecánico RGB switches Cherry MX',        320000.00, 'KEY-MEC-RGB'),
  ('b1c2d3e4-0004-0004-0004-000000000004', 'Monitor 27" 4K',      'Monitor UHD con panel IPS 144Hz',                1800000.00,'MON-27-4K'),
  ('b1c2d3e4-0005-0005-0005-000000000005', 'Auriculares Bluetooth','Auriculares over-ear con cancelación de ruido', 450000.00, 'AUD-BT-ANC')
ON CONFLICT (sku) DO NOTHING;

-- ── SEED: Inventory ──────────────────────────
INSERT INTO inventory (product_id, stock_quantity, reserved) VALUES
  ('b1c2d3e4-0001-0001-0001-000000000001', 50,  0),
  ('b1c2d3e4-0002-0002-0002-000000000002', 200, 0),
  ('b1c2d3e4-0003-0003-0003-000000000003', 100, 0),
  ('b1c2d3e4-0004-0004-0004-000000000004', 30,  0),
  ('b1c2d3e4-0005-0005-0005-000000000005', 75,  0)
ON CONFLICT (product_id) DO NOTHING;

-- ── Indexes ───────────────────────────────────
CREATE INDEX IF NOT EXISTS idx_shipments_order_id   ON shipments(order_id);
CREATE INDEX IF NOT EXISTS idx_shipments_status     ON shipments(status);
CREATE INDEX IF NOT EXISTS idx_inventory_product_id ON inventory(product_id);
