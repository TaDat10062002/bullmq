import express, { type Request, type Response } from "express";
import { createClient } from "redis";
import { Backoffs, createNodeRedisClient } from "bullmq";
import { z } from "zod";
import "dotenv/config";
import { emailQueue } from "./email.queue.ts";

const router = express.Router();

const rawClient = createClient({
  url: "redis://localhost:6379/1",
});

export const connection = createNodeRedisClient(rawClient);

// 1. Gộp toàn bộ body vào 1 schema chuẩn Zod v4
const sendBulkMailSchema = z.object({
  subject: z
    .string({ error: "Vui lòng nhập tiêu đề (subject)" })
    .min(1, "Tiêu đề không được để trống"),
  content: z
    .string({ error: "Vui lòng nhập nội dung (content)" })
    .min(1, "Nội dung không được để trống"),
  emails: z
    .array(
      z.email({
        error: (iss) => `Email "${iss.input}" không hợp lệ`,
      }),
      { error: "Danh sách emails phải là một mảng" },
    )
    .min(1, "Cần ít nhất 1 email")
    .max(100, "Tối đa 100 email"),
});

router.get("/", (req: Request, res: Response) => {
  res.send("Hello World!");
});

router.post("/send-mail-bulk", async (req: Request, res: Response) => {
  try {
    // 2. Validate toàn bộ req.body (xử lý luôn trường hợp req.body bị undefined)
    const result = sendBulkMailSchema.safeParse(req.body ?? {});

    if (!result.success) {
      const firstIssue = result.error.issues[0];
      let message = firstIssue.message;

      // Nếu muốn kèm thêm vị trí số mấy (path lúc này là ["emails", index])
      if (
        firstIssue.path[0] === "emails" &&
        typeof firstIssue.path[1] === "number"
      ) {
        message = `${firstIssue.message} (vị trí số ${firstIssue.path[1] + 1})`;
      }

      return res.status(400).json({
        success: false,
        message, // VD: Email "abc@gmail" không hợp lệ (vị trí số 5)
      });
    }

    // 3. Dữ liệu đã sạch và có type chuẩn từ Zod
    const { emails, subject, content } = result.data;

    const payload = emails.map((email) => ({
      name: "send-email",
      data: {
        email: email,
        subject,
        content,
      },
      opts: {
        attempts: 3,
        backoff: {
          type: "exponential",
          delay: 2000,
        },
        delay: 5000,
        removeOnComplete: true,
        removeOnFail: false,
      },
    }));

    // TODO: Thêm job vào BullMQ queue tại đây
    emailQueue.addBulk(payload);

    return res.status(200).json({
      success: true,
      message: `Đã đưa ${emails.length} email vào hàng đợi gửi`,
    });
  } catch (error) {
    console.error(error);
    return res.status(500).json({
      success: false,
      message: "Internal Server Error",
    });
  }
});

export default router;
