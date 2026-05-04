// ═══════════════════════════════════════════════════
//  NOTIFICATION SERVICE
//  - Consumes ALL topics: orders, payments, shipments
//  - Sends HTML email to customer on every event
// ═══════════════════════════════════════════════════
const express    = require('express');
const morgan     = require('morgan');
const nodemailer = require('nodemailer');
const { createKafkaClient } = require('../shared/kafka');
const { TOPICS, EVENT_TYPES } = require('../shared/events');

const app  = express();
const PORT = process.env.PORT || 3005;
app.use(express.json());
app.use(morgan('dev'));

const kafka    = createKafkaClient('notification-service');
const consumer = kafka.consumer({ groupId: 'notification-group' });

// ── Email transporter ─────────────────────────────
const transporter = nodemailer.createTransport({
  host:   process.env.SMTP_HOST || 'smtp.gmail.com',
  port:   parseInt(process.env.SMTP_PORT || '587'),
  secure: false,
  auth: {
    user: process.env.SMTP_USER,
    pass: process.env.SMTP_PASS,
  },
});

app.get('/health', (req, res) => res.json({ status: 'UP', service: 'notification' }));

// ── Email templates ───────────────────────────────
function buildEmailContent(eventType, payload) {
  const { order, customer, payment, shipment, items = [] } = payload;

  const itemsHtml = items.map(i =>
    `<tr>
       <td style="padding:8px;border-bottom:1px solid #eee">${i.productId}</td>
       <td style="padding:8px;border-bottom:1px solid #eee;text-align:center">${i.quantity}</td>
       <td style="padding:8px;border-bottom:1px solid #eee;text-align:right">$${Number(i.unitPrice).toLocaleString('es-CO')}</td>
     </tr>`
  ).join('');

  const templates = {
    [EVENT_TYPES.ORDER_CREATED]: {
      subject: `Pedido #${order?.id?.substring(0,8)} recibido`,
      body: `
        <h2 style="color:#2563eb">¡Tu pedido fue recibido!</h2>
        <p>Hola <strong>${customer?.name}</strong>, confirmamos tu pedido.</p>
        <table style="width:100%;border-collapse:collapse">
          <thead><tr style="background:#f3f4f6">
            <th style="padding:8px;text-align:left">Producto</th>
            <th style="padding:8px">Cantidad</th>
            <th style="padding:8px;text-align:right">Precio</th>
          </tr></thead>
          <tbody>${itemsHtml}</tbody>
        </table>
        <p style="font-size:18px;margin-top:16px"><strong>Total: $${Number(order?.total_amount).toLocaleString('es-CO')} COP</strong></p>
        <p style="color:#6b7280">Estado: PENDIENTE DE PAGO</p>`,
    },
    [EVENT_TYPES.PAYMENT_PROCESSED]: {
      subject: `💳 Pago aprobado para pedido #${order?.id?.substring(0,8)}`,
      body: `
        <h2 style="color:#16a34a">¡Pago aprobado!</h2>
        <p>Hola <strong>${customer?.name}</strong>, tu pago fue procesado exitosamente.</p>
        <ul style="background:#f0fdf4;padding:16px;border-radius:8px">
          <li>Pedido: <strong>#${order?.id}</strong></li>
          <li>Monto: <strong>$${Number(payment?.amount).toLocaleString('es-CO')} COP</strong></li>
          <li>Método: <strong>${payment?.payment_method}</strong></li>
          <li>Estado: <strong style="color:#16a34a">APROBADO</strong></li>
        </ul>
        <p>Estamos verificando el inventario. Te notificaremos pronto.</p>`,
    },
    [EVENT_TYPES.PAYMENT_FAILED]: {
      subject: `Pago rechazado — pedido #${order?.id?.substring(0,8)}`,
      body: `
        <h2 style="color:#dc2626">Pago no aprobado</h2>
        <p>Hola <strong>${customer?.name}</strong>, lamentablemente tu pago fue rechazado.</p>
        <p>Por favor verifica los datos de tu tarjeta e intenta nuevamente.</p>`,
    },
    [EVENT_TYPES.STOCK_RESERVED]: {
      subject: `Stock reservado — pedido #${order?.id?.substring(0,8)}`,
      body: `
        <h2 style="color:#7c3aed">Inventario confirmado</h2>
        <p>Hola <strong>${customer?.name}</strong>, el inventario de tu pedido fue reservado.</p>
        <p>Estamos preparando tu envío. ¡Casi listo!</p>`,
    },
    [EVENT_TYPES.STOCK_INSUFFICIENT]: {
      subject: `Stock insuficiente — pedido #${order?.id?.substring(0,8)}`,
      body: `
        <h2 style="color:#d97706">Problema con el inventario</h2>
        <p>Hola <strong>${customer?.name}</strong>, uno o más productos de tu pedido no están disponibles en la cantidad solicitada.</p>
        <p>Nuestro equipo se contactará contigo para resolver la situación.</p>`,
    },
    [EVENT_TYPES.SHIPMENT_CREATED]: {
      subject: `¡Tu pedido está en camino! Tracking: ${shipment?.tracking_code}`,
      body: `
        <h2 style="color:#0891b2">¡Tu pedido fue despachado!</h2>
        <p>Hola <strong>${customer?.name}</strong>, tu pedido ya está en camino.</p>
        <div style="background:#f0f9ff;padding:16px;border-radius:8px;margin:16px 0">
          <p style="font-size:20px;text-align:center;letter-spacing:4px;font-weight:bold">
            ${shipment?.tracking_code}
          </p>
          <p style="text-align:center;color:#6b7280">Número de seguimiento</p>
        </div>
        <ul>
          <li>Transportadora: <strong>${shipment?.carrier}</strong></li>
          <li>Tiempo estimado: <strong>${shipment?.estimated_days} días hábiles</strong></li>
        </ul>`,
    },
  };

  return templates[eventType] || {
    subject: `Actualización de tu pedido`,
    body: `<p>Evento: ${eventType}</p><pre>${JSON.stringify(payload, null, 2)}</pre>`,
  };
}

async function sendEmail(to, subject, htmlBody) {
  const html = `
    <!DOCTYPE html>
    <html>
    <head><meta charset="utf-8"></head>
    <body style="font-family:Arial,sans-serif;max-width:600px;margin:0 auto;padding:20px;color:#1f2937">
      <div style="background:linear-gradient(135deg,#1e40af,#7c3aed);padding:20px;border-radius:12px 12px 0 0;text-align:center">
        <h1 style="color:white;margin:0;font-size:24px">🛒 Kafka Shop</h1>
      </div>
      <div style="background:white;border:1px solid #e5e7eb;border-top:none;padding:24px;border-radius:0 0 12px 12px">
        ${htmlBody}
        <hr style="border:none;border-top:1px solid #e5e7eb;margin:24px 0">
        <p style="color:#9ca3af;font-size:12px;text-align:center">
          Este mensaje fue generado automáticamente por el sistema de microservicios Kafka.<br>
          Por favor no respondas a este correo.
        </p>
      </div>
    </body>
    </html>`;

  try {
    const info = await transporter.sendMail({
      from:    `"Kafka Shop" <${process.env.SMTP_FROM || process.env.SMTP_USER}>`,
      to,
      subject,
      html,
    });
    console.log(`[NOTIFICATION] Email sent to ${to} | subject="${subject}" | msgId=${info.messageId}`);
    return true;
  } catch (err) {
    console.error(`[NOTIFICATION] Failed to send email to ${to}:`, err.message);
    return false;
  }
}

// ── Kafka Consumer ────────────────────────────────
async function startConsumer() {
  await consumer.connect();

  // Subscribe to ALL topics
  await consumer.subscribe({ topics: [TOPICS.ORDERS, TOPICS.PAYMENTS, TOPICS.SHIPMENTS], fromBeginning: false });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const event = JSON.parse(message.value.toString());

      console.log(`[NOTIFICATION] Received from topic [${topic}] | eventType=${event.eventType} | orderId=${event.orderId}`);

      const { eventType, payload } = event;
      const customer = payload?.customer;

      if (!customer?.email) {
        console.log(`[NOTIFICATION] No customer email in event — skipping`);
        return;
      }

      const { subject, body } = buildEmailContent(eventType, payload);
      await sendEmail(customer.email, subject, body);
    },
  });
}

startConsumer().then(() => {
  console.log('[NOTIFICATION] Kafka consumer started — listening on topics: orders, payments, shipments');
  app.listen(PORT, () => console.log(`[NOTIFICATION] HTTP server on port ${PORT}`));
}).catch(console.error);
