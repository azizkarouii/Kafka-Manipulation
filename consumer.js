require("dotenv").config();
const express = require("express");
const { Kafka } = require("kafkajs");
const { getDb, insertMessage, getMessages, getMessageById } = require("./db");

const kafka = new Kafka({
  clientId: "tp9-consumer",
  brokers: [process.env.KAFKA_BROKER || "localhost:9092"]
});

const consumer = kafka.consumer({ groupId: process.env.KAFKA_GROUP_ID || "test-group" });
const topic = process.env.KAFKA_TOPIC || "test-topic";
const port = process.env.SERVER_PORT || 3000;
const app = express();

app.use(express.json());

app.get("/health", (req, res) => {
  res.json({ status: "ok" });
});

app.get("/messages", async (req, res) => {
  const messages = await getMessages();
  res.json(messages);
});

app.get("/messages/:id", async (req, res) => {
  const message = await getMessageById(req.params.id);
  if (!message) {
    return res.status(404).json({ message: "Message non trouvé" });
  }
  res.json(message);
});

const startConsumer = async () => {
  await getDb();
  await consumer.connect();
  await consumer.subscribe({ topic, fromBeginning: true });

  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const rawValue = message.value?.toString() || "{}";
      let payload;

      try {
        payload = JSON.parse(rawValue);
      } catch {
        payload = { raw: rawValue };
      }

      await insertMessage({
        topic,
        partition,
        offset: message.offset,
        key: message.key?.toString() || null,
        payload
      });

      console.log("Message reçu:", {
        topic,
        partition,
        offset: message.offset,
        key: message.key?.toString() || null,
        payload
      });
    }
  });
};

const startServer = async () => {
  await startConsumer();
  app.listen(port, () => {
    console.log(`API disponible sur http://localhost:${port}`);
  });
};

startServer().catch((error) => {
  console.error(error);
  process.exit(1);
});
