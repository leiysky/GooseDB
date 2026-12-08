import type { JobRecord } from "../types";
import { isTerminalJobState } from "./format.ts";

/** One interactive run. Its responses may update the UI only while `isCurrent()` holds. */
export interface RunTicket {
  readonly signal: AbortSignal;
  /** False once a newer run started, the gate was invalidated, or this run was aborted. */
  isCurrent(): boolean;
  /** False once a newer run started or the gate was invalidated; aborting alone keeps it. */
  isLatest(): boolean;
}

/**
 * Orders interactive runs. Starting a run aborts the previous one, and every late
 * response of a superseded run is dropped, so query A can never overwrite query B.
 */
export class RunGate {
  private epoch = 0;
  private controller: AbortController | null = null;

  begin(): RunTicket {
    this.controller?.abort();
    const controller = new AbortController();
    this.controller = controller;
    const epoch = ++this.epoch;
    return {
      signal: controller.signal,
      isCurrent: () => epoch === this.epoch && !controller.signal.aborted,
      isLatest: () => epoch === this.epoch,
    };
  }

  /** Abort the active run, if any, and drop its late responses. */
  invalidate(): void {
    this.epoch += 1;
    this.controller?.abort();
    this.controller = null;
  }

  /**
   * Capture the current position for work that is not itself a run, such as a cancel
   * request: the returned check fails once any later run starts or the gate is invalidated.
   */
  snapshot(): () => boolean {
    const epoch = this.epoch;
    return () => epoch === this.epoch;
  }
}

/**
 * Poll until the job is terminal. Returns null as soon as the ticket is superseded, and
 * reports each fresh record through `onUpdate` only while the ticket is current.
 */
export async function pollUntilTerminal(
  job: JobRecord,
  poll: (jobId: number, signal: AbortSignal) => Promise<JobRecord>,
  ticket: RunTicket,
  onUpdate: (job: JobRecord) => void,
): Promise<JobRecord | null> {
  let current = job;
  while (!isTerminalJobState(current.state)) {
    current = await poll(current.job_id, ticket.signal);
    if (!ticket.isCurrent()) return null;
    onUpdate(current);
  }
  return current;
}
