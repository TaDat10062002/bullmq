import express, { type Express, type Request, type Response } from "express";
import router from "./route.ts";

const app: Express = express();
app.use(express.json());
app.use(router);

app.listen(3000);
