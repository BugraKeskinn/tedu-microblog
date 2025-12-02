const express = require("express");
const { Kafka } = require("kafkajs");

const app = express();
app.use(express.json());

// Docker içi: "kafka:29092"
// Hosttan: "localhost:9092"
const brokersEnv = process.env.KAFKA_BROKERS || process.env.KAFKA_BROKER || "localhost:9092";
const brokers = brokersEnv.split(",").map(s => s.trim()).filter(Boolean);

const kafka = new Kafka({
  clientId: "microblog-api",
  brokers,
});

const producer = kafka.producer();

app.get("/health", (req, res) => res.json({ ok: true }));

app.post("/posts", async (req, res) => {
  const { userId = "anon", content } = req.body || {};

  if (!content || typeof content !== "string") {
    return res.status(400).json({ error: "content is required (string)" });
  }

  const event = {
    type: "post.created",
    data: {
      id: Date.now().toString(),
      userId,
      content,
      createdAt: new Date().toISOString(),
    },
  };

  await producer.send({
    topic: "post.created",
    messages: [{ key: event.data.id, value: JSON.stringify(event) }],
  });

  res.status(202).json({ queued: true, event });
});

async function start() {
  await producer.connect();
  app.listen(3000, () => console.log("API running: http://localhost:3000"));
}

start().catch((err) => {
  console.error("Startup error:", err);
  process.exit(1);
});
