const { Kafka, logLevel } = require('kafkajs');

/**
 * Create a KafkaJS client pre-configured from env vars.
 * @param {string} clientId
 */
function createKafkaClient(clientId) {
  const brokers = (process.env.KAFKA_BROKERS || 'localhost:9092').split(',');
  return new Kafka({
    clientId,
    brokers,
    logLevel: logLevel.WARN,
    retry: { initialRetryTime: 300, retries: 10 },
  });
}

module.exports = { createKafkaClient };
