const { Kafka } = require("kafkajs");
const { Sequelize, DataTypes } = require("sequelize");

// Compose ile geleceği için PG* env okuyoruz
const DB_HOST = process.env.PGHOST || "localhost";
const DB_PORT = Number(process.env.PGPORT || 5432);
const DB_USER = process.env.PGUSER || "tedu";
const DB_PASSWORD = process.env.PGPASSWORD || "tedu";
const DB_NAME = process.env.PGDATABASE || "microblog";

const brokersEnv = process.env.KAFKA_BROKERS || process.env.KAFKA_BROKER || "localhost:9092";
const brokers = brokersEnv.split(",").map(s => s.trim()).filter(Boolean);

const sequelize = new Sequelize(DB_NAME, DB_USER, DB_PASSWORD, {
  host: DB_HOST,
  port: DB_PORT,
  dialect: "postgres",
  logging: false,
});

const Post = sequelize.define(
  "Post",
  {
    id: { type: DataTypes.STRING, primaryKey: true },
    userId: { type: DataTypes.STRING, allowNull: false },
    content: { type: DataTypes.TEXT, allowNull: false },
    createdAt: { type: DataTypes.DATE, allowNull: false },
  },
  {
    tableName: "posts",
    updatedAt: false,
  }
);

const kafka = new Kafka({
  clientId: "microblog-worker",
  brokers,
});

const consumer = kafka.consumer({ groupId: "post-writers" });

async function start() {
  await sequelize.authenticate();
  await sequelize.sync();
  console.log("DB connected & synced");

  await consumer.connect();
  await consumer.subscribe({ topic: "post.created", fromBeginning: true });
  console.log("Kafka consumer subscribed to post.created");

  await consumer.run({
    eachMessage: async ({ message }) => {
      try {
        const event = JSON.parse(message.value.toString());
        if (event.type !== "post.created") return;

        const { id, userId, content, createdAt } = event.data;

        await Post.create({
          id,
          userId,
          content,
          createdAt: new Date(createdAt),
        });

        console.log("Saved post:", id);
      } catch (err) {
        console.error("Message handling error:", err.message);
      }
    },
  });
}

start().catch((err) => {
  console.error("Worker startup error:", err);
  process.exit(1);
});
