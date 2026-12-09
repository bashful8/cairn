// node examples/typescript.ts   (CAIRN_URL, CAIRN_KEY)
import { Cairn } from "../sdk/typescript/src/index.ts";

const cairn = new Cairn({ url: process.env["CAIRN_URL"]!, key: process.env["CAIRN_KEY"]! });
for (const total of [10, 20, 30]) {
  cairn.track("sales.order.placed", { app_version: "typescript", payload: { total } });
}
const report = await cairn.flush();
console.log("typescript:", JSON.stringify(report));
process.exit(report.delivered === 3 ? 0 : 1);
