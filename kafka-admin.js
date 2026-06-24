import { fileURLToPath } from "node:url";
import { kafkaClient } from "./kafka-client.js";

export async function ensureKafkaTopics() {
  const admin = kafkaClient.admin();
  await admin.connect();

  await admin.createTopics({
    topics: [{ topic: "location-updates", numPartitions: 3 }],
    waitForLeaders: true,
  });

  await admin.disconnect();
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  console.log("Kafka Admin Connecting...");
  await ensureKafkaTopics();
  console.log("Kafka Admin Connecting Success....");
}
