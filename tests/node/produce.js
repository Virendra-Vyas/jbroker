// Usage: node produce.js HOST:PORT TOPIC COUNT
// Sends COUNT messages with kafkajs, half uncompressed (acks=-1) and half gzip (acks=1).
const { Kafka, logLevel, CompressionTypes } = require('kafkajs');

const [bootstrap, topic, countArg] = process.argv.slice(2);
const count = parseInt(countArg, 10);

(async () => {
  const kafka = new Kafka({ clientId: 'jbroker-node-test', brokers: [bootstrap], logLevel: logLevel.ERROR });
  const producer = kafka.producer({ allowAutoTopicCreation: true });
  await producer.connect();
  const messages = Array.from({ length: count }, (_, i) => ({ key: `k${i % 5}`, value: `js-${i}` }));
  const half = Math.floor(count / 2);
  await producer.send({ topic, messages: messages.slice(0, half), acks: -1 });
  await producer.send({ topic, messages: messages.slice(half), acks: 1, compression: CompressionTypes.GZIP });
  await producer.disconnect();
})().catch((e) => { console.error(e); process.exit(1); });
