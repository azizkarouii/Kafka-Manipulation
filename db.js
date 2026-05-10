const { createRxDatabase } = require("rxdb");
const { getRxStorageMemory } = require("rxdb/plugins/storage-memory");
const { v4: uuidv4 } = require("uuid");

const kafkaMessagesSchema = {
  title: "kafka_messages schema",
  version: 0,
  description: "Messages consommés depuis Kafka",
  type: "object",
  primaryKey: "id",
  properties: {
    id: { type: "string", maxLength: 36 },
    topic: { type: "string" },
    partition: { type: "number" },
    offset: { type: "string" },
    key: { type: ["string", "null"] },
    payload: { type: "object" },
    createdAt: { type: "string" }
  },
  required: ["id", "topic", "partition", "offset", "key", "payload", "createdAt"]
};

let dbPromise;

async function getDb() {
  if (!dbPromise) {
    dbPromise = (async () => {
      const db = await createRxDatabase({
        name: "kafka-rxdb",
        storage: getRxStorageMemory(),
        multiInstance: false,
        eventReduce: true
      });

      await db.addCollections({
        kafka_messages: {
          schema: kafkaMessagesSchema
        }
      });

      return db;
    })();
  }

  return dbPromise;
}

async function insertMessage({ topic, partition, offset, key, payload }) {
  const db = await getDb();
  const doc = {
    id: uuidv4(),
    topic,
    partition,
    offset: String(offset),
    key: key ?? null,
    payload,
    createdAt: new Date().toISOString()
  };

  await db.kafka_messages.insert(doc);
  return doc;
}

async function getMessages() {
  const db = await getDb();
  const docs = await db.kafka_messages.find().exec();
  return docs.map((doc) => doc.toJSON());
}

async function getMessageById(id) {
  const db = await getDb();
  const doc = await db.kafka_messages.findOne(id).exec();
  return doc ? doc.toJSON() : null;
}

module.exports = {
  getDb,
  insertMessage,
  getMessages,
  getMessageById
};