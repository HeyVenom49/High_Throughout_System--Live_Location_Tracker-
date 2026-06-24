import { kafkaClient } from "./kafka-client.js";
import { ensureKafkaTopics } from "./kafka-admin.js";

async function init() {
  await ensureKafkaTopics();

  const kafkaConsumer = kafkaClient.consumer({
    groupId: `database-processor`,
  });
  await kafkaConsumer.connect();
  kafkaConsumer.subscribe({
    topics: ["location-updates"],
    fromBeginning: true,
  });

  kafkaConsumer.run({
    eachMessage: async ({ topic, partition, message, heartbeat }) => {
      const data = JSON.parse(message.value.toString());
      console.log(`INSERT INTO DB LOCATION`, { data });
      await heartbeat();
    },
  });
}

init();
