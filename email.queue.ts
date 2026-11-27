import { createNodeRedisClient, Queue } from "bullmq";
import { createClient } from "redis";

const rawClient = createClient({
  url: "redis://localhost:6379/1",
});

export const connection = createNodeRedisClient(rawClient);
export const emailQueue = new Queue("email-queue", { connection });
