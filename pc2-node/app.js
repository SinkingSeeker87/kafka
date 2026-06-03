/*
 * PC2 (Node.js)
 * -------------
 * - CONSUME de SU PROPIO broker el mensaje que PC1 le envió.
 * - REENVÍA exactamente el mismo mensaje (conservando el timestamp original)
 *   al broker de PC3.
 *
 * Anillo:  PC1 -> PC2 -> PC3 -> PC1
 */
require("dotenv").config();
const { Kafka, Partitioners } = require("kafkajs");

const MY_IP = process.env.MY_IP || "localhost"; // IP real de ESTA computadora (PC2)
const NEXT_BROKER = process.env.NEXT_BROKER || "localhost:9092"; // broker de PC3
const SELF_BROKER = `${MY_IP}:9092`; // mi propio broker (aquí me escribe PC1)
const TOPIC = "phone-message";

const self = new Kafka({ clientId: "pc2-in", brokers: [SELF_BROKER] });
const next = new Kafka({ clientId: "pc2-out", brokers: [NEXT_BROKER] });

// Crea el topic en MI broker si todavía no existe (evita el error
// UNKNOWN_TOPIC_OR_PARTITION cuando el consumidor arranca antes que llegue
// el primer mensaje).
async function asegurarTopic() {
  const admin = self.admin();
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic: TOPIC, numPartitions: 1, replicationFactor: 1 }],
  });
  await admin.disconnect();
}

async function run() {
  await asegurarTopic();

  const consumer = self.consumer({ groupId: "pc2" });
  const producer = next.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
  });

  await consumer.connect();
  await producer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });

  console.log(`[PC2] Escuchando ${SELF_BROKER} (topic '${TOPIC}')...`);

  await consumer.run({
    eachMessage: async ({ message }) => {
      const data = JSON.parse(message.value.toString());
      console.log(`[PC2] Recibido ${data.id} de PC1. Reenviando a PC3 (${NEXT_BROKER})`);
      await producer.send({
        topic: TOPIC,
        messages: [{ value: JSON.stringify(data) }],
      });
    },
  });
}

run().catch((e) => {
  console.error(e);
  process.exit(1);
});
