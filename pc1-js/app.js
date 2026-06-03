/*
 * PC1 (Node.js)
 * -------------
 * - PRODUCE el mensaje inicial (con timestamp) hacia el broker de PC2.
 * - CONSUME de SU PROPIO broker el mensaje que PC4 le devuelve.
 * - Al recibirlo calcula la diferencia de tiempo (round-trip completo).
 *
 * Anillo:  PC1 -> PC2 -> PC3 -> PC4 -> PC1
 */
require("dotenv").config();
const { Kafka, Partitioners } = require("kafkajs");

const MY_IP      = process.env.MY_IP      || "localhost";       // IP de ESTA computadora (PC1)
const NEXT_BROKER = process.env.NEXT_BROKER || "localhost:9092"; // broker de PC2
const SELF_BROKER = `${MY_IP}:9092`;                            // mi propio broker
const TOPIC = "phone-message";

const self = new Kafka({ clientId: "pc1-in",  brokers: [SELF_BROKER] });
const next = new Kafka({ clientId: "pc1-out", brokers: [NEXT_BROKER] });

async function asegurarTopic() {
  const admin = self.admin();
  await admin.connect();
  await admin.createTopics({
    topics: [{ topic: TOPIC, numPartitions: 1, replicationFactor: 1 }],
  });
  await admin.disconnect();
}

async function escucharRegreso() {
  const consumer = self.consumer({ groupId: "pc1" });
  await consumer.connect();
  await consumer.subscribe({ topic: TOPIC, fromBeginning: false });

  console.log(`[PC1] Escuchando el regreso en ${SELF_BROKER} (topic '${TOPIC}')...`);

  await consumer.run({
    eachMessage: async ({ message }) => {
      const d = JSON.parse(message.value.toString());
      const enviado = d.timestamp;
      const ahora   = Date.now();
      const diff    = ahora - enviado;
      console.log("-".repeat(55));
      console.log(`[PC1] Regresó el mensaje ${d.id}`);
      console.log(`      Timestamp enviado : ${enviado} ms`);
      console.log(`      Timestamp actual  : ${ahora} ms`);
      console.log(`      Diferencia        : ${diff} ms  (${(diff / 1000).toFixed(3)} s)`);
      console.log("-".repeat(55));
    },
  });
}

async function enviar() {
  const producer = next.producer({
    createPartitioner: Partitioners.DefaultPartitioner,
  });
  await producer.connect();

  const enviarMensaje = async () => {
    const id = Math.random().toString(36).slice(2, 10);
    const msg = { id, timestamp: Date.now() };
    await producer.send({ topic: TOPIC, messages: [{ value: JSON.stringify(msg) }] });
    console.log(`[PC1] -> Enviado ${msg.id} a PC2 (${NEXT_BROKER})  ts=${msg.timestamp}`);
    setTimeout(enviarMensaje, 5000);
  };

  await enviarMensaje();
}

async function run() {
  await asegurarTopic();
  escucharRegreso().catch((e) => { console.error(e); process.exit(1); });
  await enviar();
}

run().catch((e) => { console.error(e); process.exit(1); });
