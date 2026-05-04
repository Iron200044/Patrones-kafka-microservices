// ═══════════════════════════════════════════════════
//  KAFKA TOPICS & EVENT SCHEMAS  (shared constants)
// ═══════════════════════════════════════════════════

const TOPICS = {
  ORDERS:    'orders',
  PAYMENTS:  'payments',
  SHIPMENTS: 'shipments',
};

const EVENT_TYPES = {
  // Topic: orders
  ORDER_CREATED:           'OrderCreated',
  ORDER_CANCELLED:         'OrderCancelled',

  // Topic: payments
  PAYMENT_PROCESSED:       'PaymentProcessed',
  PAYMENT_FAILED:          'PaymentFailed',

  // Topic: shipments
  STOCK_RESERVED:          'StockReserved',
  STOCK_INSUFFICIENT:      'StockInsufficient',
  SHIPMENT_CREATED:        'ShipmentCreated',
  SHIPMENT_FAILED:         'ShipmentFailed',
};

/**
 * Build a standard event envelope.
 * @param {string} type       - EVENT_TYPES constant
 * @param {object} payload    - event-specific data
 * @param {string} [orderId]  - correlation ID
 */
function buildEvent(type, payload, orderId = null) {
  return {
    eventId:   require('crypto').randomUUID(),
    eventType: type,
    orderId,
    timestamp: new Date().toISOString(),
    payload,
  };
}

module.exports = { TOPICS, EVENT_TYPES, buildEvent };
