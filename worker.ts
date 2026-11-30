import { createClient } from "redis";
import { createNodeRedisClient, Job, QueueEvents, Worker } from "bullmq";
import nodemailer from "nodemailer";

const rawClient = createClient({
  url: "redis://localhost:6379/1",
});

export const connection = createNodeRedisClient(rawClient);

const transporter = nodemailer.createTransport({
  host: "smtp.gmail.com",
  port: 587,
  secure: false, // use STARTTLS (upgrade connection to TLS after connecting)
  auth: {
    user: "talinhdat03@gmail.com",
    pass: "nkmc kzzo mush rxxn",
  },
});

const worker = new Worker(
  "email-queue",
  async (job: Job) => {
    try {
      const { email, subject, content } = job.data;

      await job.updateProgress(20);
      if (job.attemptsMade < 2) {
        throw new Error("You don't purchase any order");
      }

      // Giả lập xử lý
      await new Promise((resolve) => setTimeout(resolve, 2000));

      await job.updateProgress(70);

      const info = await transporter.sendMail({
        from: "talinhdat03@gmail.com",
        to: email,
        subject,
        text: content,
      });

      console.log(`Message sent to: ${email}`);
      await job.updateProgress(100);

      return {
        success: true,
        messageId: info.messageId,
      };
    } catch (err) {
      console.error("Error while sending mail:", err);

      throw err;
    }
  },
  {
    connection,
  },
);

worker.on("completed", async (job: Job) => {
  console.log(`Job ${job.id} completed`);
  console.log("Do something in database succeed");
});

worker.on("failed", (job: Job | undefined, error: Error, prev: string) => {
  console.log(`Job ${job?.id} failed:`, error.message);
  console.log("Do something in database when failed");
});
