// Compiled with `tsc --noEmit` by `npm test`: how a caller writes onStatus.
import { step, tool } from "../../dist/index.js";
import type { StepArbitrationEvent, ToolOptions } from "../../dist/index.js";

const log = (e: StepArbitrationEvent): void => {
  const status: "in_progress" | "acquired" | "cache_hit" = e.status;
  const name: string = e.stepName;
  const session: string = e.sessionId;
  const seq: number = e.sequence;
  console.log(status, name, session, seq);
};

const options: ToolOptions = { toolName: "refund", onStatus: log };
export const refund = tool(async (id: string) => id, options);
export const refundStep = step(async (id: string) => id, { toolName: "refund2", onStatus: (e) => void e.status });
