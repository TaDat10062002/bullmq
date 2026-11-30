import { createClient } from "redis";
import { createNodeRedisClient, Job, Worker } from "bullmq";
import nodemailer from "nodemailer";
import { randomUUID } from "crypto";

const rawClient = createClient({
  url: "redis://localhost:6379/1",
});

export const connection = createNodeRedisClient(rawClient);

const testAccount = await nodemailer.createTestAccount();

const transporter = nodemailer.createTransport({
  // Cấu hình Mailpit / MailHog chạy dưới local (không cần mạng, không lo ban)
  host: "smtp.ethereal.email",
  port: 587,
  secure: false,
  pool: true,
  maxConnections: 5,
  maxMessages: 100,
  auth: {
    user: testAccount.user,
    pass: testAccount.pass,
  },
});

const workerId = randomUUID().slice(0, 8);

console.log(`[Worker ${workerId}] Started - PID: ${process.pid}`);

const worker = new Worker(
  "email-queue",
  async (job: Job) => {
    const { email, subject, content } = job.data;

    console.log(
      `[Worker ${workerId} | PID ${process.pid}] Processing Job ${job.id}`,
    );

    // Gửi email
    const info = await transporter.sendMail({
      from: '"Test App" <test@example.com>',
      to: email,
      subject,
      text: content,
    });

    console.log(
      `job - ${job.id}\nXem email tại đây:`,
      nodemailer.getTestMessageUrl(info),
    );

    console.log(
      `[Worker ${workerId} | PID ${process.pid}] Completed Job ${job.id}`,
    );

    // Trả về messageId để Queue lưu lại kết quả thành công cho job này
    return {
      messageId: info.messageId,
      recipient: email,
    };
  },
  {
    connection,
    concurrency: 5, // Gửi song song tối đa 5 email cùng lúc
    limiter: {
      max: 5, // Tối đa n email trong thời lượng đó
      duration: 10000, // trong mỗi 1 giây (tránh bị khóa do bắn quá nhanh)
    },
  },
);

// worker.on("completed", async (job: Job) => {
//   console.log(`Job ${job.id} completed`);
//   console.log("Do something in database succeed");
// });

worker.on("failed", (job: Job | undefined, error: Error, prev: string) => {
  console.log(`Job ${job?.id} failed:`, error.message);
  console.log("Do something in database when failed");
});
