import { createClient } from "redis";
import { createNodeRedisClient, Job, Worker } from "bullmq";
import nodemailer from "nodemailer";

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
  maxConnections: 20,
  maxMessages: 100,
  auth: {
    user: testAccount.user,
    pass: testAccount.pass,
  },
});

const worker = new Worker(
  "email-queue",
  async (job: Job) => {
    const { email, subject, content } = job.data;

    const attempt = job.attemptsMade + 1;

    // Cố tình thất bại 2 lần đầu
    if (attempt <= 2) {
      console.log(`[Worker] Simulating error at attempt ${attempt}`);

      throw new Error("SIMULATED_SMTP_ERROR");
    }

    // Lần thứ 3 mới gửi email thật
    console.log("[Worker] Sending real email...");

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

    // Trả về messageId để Queue lưu lại kết quả thành công cho job này
    return {
      messageId: info.messageId,
      recipient: email,
    };
  },
  {
    connection,
    concurrency: 20, // Gửi song song tối đa 5 email cùng lúc
    limiter: {
      max: 10, // Tối đa 10 email
      duration: 1000, // trong mỗi 1 giây (tránh bị khóa do bắn quá nhanh)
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
