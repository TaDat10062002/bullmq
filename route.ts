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

    const { email, subject, content, priority } = req.body;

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
      priority,
    });
    const status = await job.getState();
    return res.status(202).json({
      jobId: job.id,
      status: status,
    });
  } catch (error) {
    console.log(error);
    return res.status(500).json({
      success: false,
      message: "Internal Server Error",
    });
  }
});

export default router;
