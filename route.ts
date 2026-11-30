import express, { type Request, type Response } from "express";

const router = express.Router();

import { createClient } from "redis";
import "dotenv/config";
// Or pass options directly:
import dotenv from "dotenv";
import { createNodeRedisClient, Queue } from "bullmq";
import z from "zod";
import { emailQueue } from "./email.queue.ts";
dotenv.config({ path: ".env", override: true });

const rawClient = createClient({
  url: "redis://localhost:6379/1",
});

export const connection = createNodeRedisClient(rawClient);

router.get("/", (req: Request, res: Response) => {
  res.send("Hello World!");
});

const emailSchema = z
  .string()
  .trim()
  .min(1, "Vui lòng nhập địa chỉ email")
  .email("Email không đúng định dạng");

router.post("/send-mail", async (req: Request, res: Response) => {
  try {
    if (!req.body) {
      return res.status(400).json({
        success: false,
        message: "Undefined request body",
      });
    }

    const { email, subject, content } = req.body;

    if (!email || !subject || !content) {
      return res.status(400).json({
        success: false,
        message: "Bad request",
      });
    }

    const result = emailSchema.safeParse(email);
    if (!result.success) {
      return res.status(400).json({
        success: false,
        message: "Invalid Email",
      });
    }

    // đưa vô queue
    const job = await emailQueue.add("send-email", req.body, {
      delay: 2000,
      attempts: 3,
      backoff: {
        type: "exponential",
        delay: 1000,
      },
    });
    const status = await job.getState();
    return res.status(202).json({
      success: true,
      data: {
        jobId: job.id,
        status: status,
      },
      message: "Email queue successfully",
    });
  } catch (error) {
    console.log(error);
    return res.status(500).json({
      success: false,
      message: "Internal Server Error",
    });
  }
});

router.get("/job/:id", async (req: Request, res: Response) => {
  try {
    const jobId = String(req.params.id);

    const job = await emailQueue.getJob(jobId);

    if (!job) {
      return res.status(404).json({
        success: false,
        message: "Job not found",
      });
    }

    const status = await job.getState();

    // attemptsMade tính cả lần thành công -> trừ đi để ra số lần thất bại
    const failedAttempts =
      status === "completed"
        ? Math.max(job.attemptsMade - 1, 0)
        : job.attemptsMade;

    return res.status(200).json({
      success: true,
      data: {
        jobId: job.id,
        name: job.name,
        status,
        progress: job.progress,
        failedAttempts,
        maxAttempts: job.opts.attempts ?? 1,
      },
    });
  } catch (error) {
    console.error(error);
    return res.status(500).json({
      success: false,
      message: "Internal Server Error",
    });
  }
});

router.get("/jobs/stat", async (req: Request, res: Response) => {
  const data = await emailQueue.getJobCounts();

  return res.status(200).json({
    success: true,
    data,
  });
});

export default router;
