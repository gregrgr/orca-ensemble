// Members Orca starts itself (`worker-start`): delegation chats, on an Orca that closes a worker once it hands in. The
// plugin starts one on the team's model and copies what Orca says of it; it never stops, releases or keeps one (the lead
// does, with Orca's commands). One row per dispatch, written before Orca is asked; members and board tasks copy the rows.
// A lead's commands run one at a time; the sweep takes no lock and only writes a row still at the stage it read.
import { AsyncLocalStorage } from "node:async_hooks";
import { randomUUID } from "node:crypto";
import { mkdtemp, readdir, rm, stat, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { CHAT_HANDLE_PREFIX, chatSessionId, isChatHandle } from "../shared/agents";
import { addTasks, attachPacket, excerpt, memberOf, memberTitle, unfinishedRow, updateMember, upsertMember, type OwnedRow, type Run } from "../shared/collab";
import { inLanguage, LEAD_TOOLS, type PromptLanguage } from "../shared/modes";
import type { RoleNote } from "../shared/prompt";
import { launchConnectionDenied, worktreeSelector, type OrcaAdapter } from "./adapter";
import { callerIs } from "./caller";
import type { Store } from "./store";

type Stage = OwnedRow["stage"];
type Role = RoleNote & { agent: string; model?: string; effort?: string };
type Answer = { receipt: unknown } | { refused: string; code: string } | { unsure: string };
export interface Order {
  lead: string;
  run: Run;
  spec: Role;
  task: string;
  keep: boolean;
  /** The lead has looked at the unconfirmed work and wants it given again. */
  retry: boolean;
  goal: string;
  workspaceId: string | null;
  path: string;
  /** How a reply names the member. */
  label(title: string): string;
  /** Opens the batch a follow-up goes into, before it is recorded. */
  open?(): Promise<Run>;
}
/** `sent` is false only when nothing can have reached a member. */
export interface Outcome {
  lines: string[];
  sent: boolean;
  agentId?: string;
  continued?: boolean;
}

const SETTLED = /^(succeeded|completed|failed|stopped|abandoned)$/i;
/** Codes with which Orca says it did nothing. Anything else (a timeout, a lost or unreadable answer) may have done it. */
const REFUSED = new Set(["invalid_argument", "selector_not_found", "worker_workspace_gone", "agent_unconfigured", "worktree_not_found_on_server", "terminal_worktree_mismatch", "terminal_busy", "capability_unsupported", "method_not_found", "incompatible_runtime"]);
/** For a message, also what Orca refuses while working out what to do with it. */
const MESSAGE_REFUSED = new Set([...REFUSED, "consumer_fenced", "task_not_found", "dispatch_not_found", "worker_unverifiable", "worker_not_restartable"]);
/** Refusals that say the old chat can't be continued: a new member takes the work. */
const CANT_CONTINUE = new Set(["worker_not_restartable", "worker_workspace_gone", "dispatch_not_found"]);
const INLINE_LIMIT = 8000;
const TEXT_PREFIX = "ensemble-text-";
/** The note of a row whose dispatch Orca lost while its chat may still be at work. */
const GONE = "Orca no longer knows this dispatch";
const unsure = (stage: Stage) => stage === "sending" || stage === "unconfirmed";
/** Its turn ended with the task open: Orca keeps the dispatch and only tells the coordinator. */
const stalled = (row: OwnedRow) => row.stage === "open" && !!row.silent;

const isObject = (value: unknown): value is Record<string, any> => !!value && typeof value === "object" && !Array.isArray(value);
const str = (value: unknown): string | undefined => (typeof value === "string" && value ? value : undefined);
const codeOf = (error: unknown) => str((error as { code?: unknown } | null)?.code) ?? "";
const messageOf = (error: unknown) => (error instanceof Error ? error.message : String(error)).replace(/^Command failed:[\s\S]*/, "orca CLI failed").replace(/\s+/g, " ").trim().slice(0, 300);
const now = () => new Date().toISOString();
/** Whether the team still gives a row's member the same agent, model and effort. */
const sameRuntime = (row: OwnedRow, spec: Role) => row.agent === spec.agent && (row.model ?? "") === (spec.model ?? "") && (row.effort ?? "") === (spec.effort ?? "");

/** Runs a call as the lead: in its shell while it is calling (unless sandboxed), else from the plugin, with `--from`. */
async function asLead<T>(adapter: OrcaAdapter, lead: string, args: string[], timeoutMs: number, from = false): Promise<T> {
  const named = () => adapter.runCli<T>(from ? [...args, "--from", isChatHandle(lead) ? `orca_session_id:${chatSessionId(lead)}` : lead] : args, timeoutMs);
  const caller = callerIs(lead);
  if (!caller) return named();
  try {
    return await caller.exec<T>(args, timeoutMs);
  } catch (error) {
    if (!launchConnectionDenied(error)) throw error;
    return named();
  }
}

/** Passes a text as `--spec` or `--body`; a long one through a file only this user can read, removed afterwards. */
async function withText<T>(name: "spec" | "body", text: string, call: (args: string[]) => Promise<T>): Promise<T> {
  if (Buffer.byteLength(text) <= INLINE_LIMIT) return call([`--${name}`, text]);
  const dir = await mkdtemp(join(tmpdir(), TEXT_PREFIX));
  try {
    const path = join(dir, `${name}.md`);
    await writeFile(path, text, { mode: 0o600, flag: "wx" });
    return await call([`--${name}-file`, path]);
  } finally {
    await rm(dir, { recursive: true, force: true }).catch(() => undefined);
  }
}

/** Removes text folders a crashed plugin left behind (see `withText`); a live call's is seconds old. */
export async function sweepTexts(root = tmpdir()): Promise<void> {
  for (const name of await readdir(root).catch(() => [] as string[])) {
    const dir = join(root, name);
    if (name.startsWith(TEXT_PREFIX) && (await stat(dir).then((info) => Date.now() - info.mtimeMs > 3_600_000, () => false))) await rm(dir, { recursive: true, force: true }).catch(() => undefined);
  }
}

/** What a start's or a message's receipt says of the dispatch and the agent. */
function readReceipt(receipt: unknown) {
  const data = isObject(receipt) ? receipt : {};
  const agents = [data.effects, data.residualResources].flatMap((list) => (Array.isArray(list) ? list : [])).filter((effect) => isObject(effect) && effect.kind === "terminal" && effect.role === "agent") as Record<string, any>[];
  const agent = agents.find((effect) => effect.action === "created") ?? agents[0];
  const session = str(agent?.sessionId);
  const handle = str(agent?.id);
  const error = isObject(data.error) ? str(data.error.message) : str(data.error);
  return {
    runId: str(data.runId),
    taskId: str(data.taskId),
    dispatchId: str(data.dispatchId),
    /** The chat, else the terminal Orca fell back to. */
    agentId: session ? `${CHAT_HANDLE_PREFIX}${session}` : data.mode?.mode !== "structured" && agent?.action === "created" ? handle : undefined,
    handle,
    created: agent?.action === "created" || data.delivery === "started_fresh",
    delivery: str(data.delivery),
    ready: str(data.state)?.toLowerCase() === "ready",
    mail: isObject(data.message) || !!data.relay,
    why: (error ?? [str(data.state), str(data.failedStage), str(data.delivery)].filter(Boolean).join(" at ")) || "an incomplete receipt",
  };
}

interface Shown {
  dispatchId: string;
  state: string;
  activity?: string;
  waitingOnHuman?: unknown;
  handedOnTo?: string | null;
  settings?: { configured?: Selection; runtime?: Selection };
}
type Selection = { model?: string | null; effort?: string | null };
const waits = (shown: Shown) => !!shown.waitingOnHuman && shown.waitingOnHuman !== "unknown";

/** A model and effort as one id, the way some agents name them. */
const joined = (model: string, effort?: string | null) => (!effort || model.endsWith(`-${effort}`) ? model : `${model}-${effort}`);
/** Whether what Orca says it runs is not the team's model and effort, as far as it says. */
function differs({ model: ran, effort: at }: Selection, model?: string, effort?: string): boolean {
  if (model && ran) return joined(ran, at) !== joined(model, effort) && !(ran === model && (!effort || !at));
  return !!effort && !!at && at !== effort;
}

export class Owned {
  private readonly queues = new Map<string, Promise<unknown>>();
  private readonly holding = new AsyncLocalStorage<{ lead: string; live: boolean }>();
  /** Rows whose request is on its way in this process: after a reload, a "sending" row has nobody waiting for it. */
  private readonly inFlight = new Set<string>();

  constructor(private readonly adapter: OrcaAdapter, private readonly store: Store) {
    void sweepTexts();
  }

  /** One command of a lead at a time, to its last write. A command calling another for the same lead runs it inline. */
  locked<T>(lead: string, work: () => Promise<T>): Promise<T> {
    const held = this.holding.getStore();
    if (held?.lead === lead && held.live) return work();
    const token = { lead, live: true };
    const next = (this.queues.get(lead) ?? Promise.resolve()).catch(() => undefined).then(() => this.holding.run(token, work)).finally(() => { token.live = false; });
    this.queues.set(lead, next);
    return next;
  }

  // ----- Rows

  /** Every row of a lead's runs, oldest first. */
  rows(lead: string): { run: Run; row: OwnedRow }[] {
    return this.store.allRuns().filter((run) => run.leadAgentId === lead).flatMap((run) => (run.owned ?? []).map((row) => ({ run, row }))).sort((a, b) => a.row.at.localeCompare(b.row.at) || a.row.row - b.row.row);
  }

  latest(lead: string, match: { role: string } | { agentId: string }): { run: Run; row: OwnedRow } | undefined {
    return this.rows(lead).filter(({ row }) => ("agentId" in match ? row.agentId === match.agentId : row.role.toLowerCase() === match.role.trim().toLowerCase())).at(-1);
  }

  /** The row a member's display comes from: its latest. */
  private lastOf(run: Run, agentId: string): OwnedRow | undefined {
    return run.owned?.filter((row) => row.agentId === agentId).at(-1);
  }

  /** A run without the row that put a member to work: the member shows its earlier row, or leaves. */
  private leave(run: Run, agentId: string): Run {
    const before = this.lastOf(run, agentId);
    return before ? this.project(run, before) : { ...run, members: run.members.filter((member) => member.agentId !== agentId) };
  }

  private row(runId: string, no: number): OwnedRow | undefined {
    return this.store.get(runId)?.owned?.find((row) => row.row === no);
  }

  /** The run with a row for a shell that calls itself by this worker handle or chat. */
  find(handle: string): Run | undefined {
    return this.store.allRuns().find((run) => run.owned?.some((row) => row.agentId === handle || row.handle === handle));
  }

  owns(run: Run, agentId: string): boolean {
    return !!this.lastOf(run, agentId);
  }

  /** Its work waits for the lead, not for itself: never confirmed, or stopped without handing in. */
  waitsOnLead(run: Run, agentId: string): boolean {
    const row = this.lastOf(run, agentId);
    return !!row && (unsure(row.stage) || stalled(row));
  }

  /** `delegate` has to say what to do about a dispatch Orca lost, not just that the member is working. */
  orphaned = (run: Run, agentId: string): boolean => this.lastOf(run, agentId)?.note === GONE;

  /** A run with this row's member and board task copied from it. */
  private project(run: Run, row: OwnedRow): Run {
    const lang = run.language;
    const word = row.stage === "stopped" ? inLanguage(lang, "(stopped without handing in)", "（停下没交）", "（停下沒交）")
      : row.stage === "lost" ? inLanguage(lang, "(Orca no longer knows this dispatch)", "（Orca 查不到这一单）", "（Orca 查不到這一單）")
      : row.stage === "abandoned" ? inLanguage(lang, "(given up unconfirmed)", "（没确认，不管了）", "（未確認，不管了）") : null;
    const result = row.result ?? word;
    const taskState = unfinishedRow(row) ? "doing" : row.stage === "done" ? "done" : "dropped";
    let next: Run = { ...run, tasks: run.tasks.map((task) => (task.id === row.boardTask ? { ...task, state: taskState, owner: row.agentId ?? null, ownerTitle: row.title, result: result ?? "", updatedAt: now() } : task)) };
    if (!row.agentId || this.lastOf(next, row.agentId)?.row !== row.row) return next;
    if (!memberOf(next, row.agentId)) next = upsertMember(next, { role: row.role, agentId: row.agentId, title: row.title, task: row.task }, now());
    const state = unfinishedRow(row) ? (row.stage === "open" && memberOf(next, row.agentId)!.state === "attention" ? "attention" : "working") : row.stage === "done" ? "done" : "failed";
    // Orca hands the lead each worker_done itself, so what is read here counts as collected.
    return updateMember(next, row.agentId, { role: row.role, title: row.title, task: row.task, state, result, collected: !unfinishedRow(row), dispatchedAt: row.at, retired: false }, now());
  }

  /** Changes a row only while it is at one of the given stages, and its member and task with it. */
  private async write(runId: string, no: number, from: Stage | Stage[] | null, patch: Partial<OwnedRow>): Promise<void> {
    await this.store.mutate(runId, (run) => {
      const row = run.owned?.find((entry) => entry.row === no);
      if (!row || (from && !([] as Stage[]).concat(from).includes(row.stage))) return run;
      const next = { ...row, ...patch };
      const written = this.project({ ...run, updatedAt: now(), owned: run.owned!.map((entry) => (entry.row === no ? next : entry)) }, next);
      // Orca moved the work to another chat: the one it was sent to shows what it did before.
      return row.agentId && next.agentId !== row.agentId ? this.leave(written, row.agentId) : written;
    });
  }

  /** Records a new dispatch, with its board task, before Orca is asked; none for a session that has ended. */
  private async add(runId: string, fields: Omit<OwnedRow, "row" | "boardTask" | "at" | "request" | "stage">, request: string = randomUUID()): Promise<OwnedRow | undefined> {
    let made: OwnedRow | undefined;
    await this.store.mutate(runId, (run) => {
      if (this.store.lead(run.leadAgentId)?.endedAt) return run;
      const added = addTasks(run, [{ title: excerpt(fields.task.split("\n").find((line) => line.trim()) ?? fields.task, 80), detail: fields.task, role: fields.role }], "lead", now());
      const boardTask = added.added[0]?.id ?? "";
      made = { ...fields, row: (run.owned?.at(-1)?.row ?? 0) + 1, boardTask, at: now(), request, stage: "sending" };
      return this.project({ ...attachPacket(added.run, boardTask), owned: [...(run.owned ?? []), made] }, made);
    });
    if (made) this.inFlight.add(`${runId}:${made.row}`);
    return made;
  }

  private ended(order: Order): Outcome {
    return { lines: [`- ${order.spec.name}: ${inLanguage(order.run.language, "not started: this team session has ended", "未启动：这个团队会话已结束", "未啟動：這個團隊工作階段已結束")}`], sent: false };
  }

  /** Forgets a row Orca did nothing about; the member goes back to what its earlier row says. */
  private async remove(runId: string, gone: OwnedRow): Promise<void> {
    await this.store.mutate(runId, (run) => {
      const next: Run = { ...run, owned: run.owned?.filter((row) => row.row !== gone.row), tasks: run.tasks.filter((task) => task.id !== gone.boardTask), batches: run.batches.map((batch) => ({ ...batch, taskIds: batch.taskIds.filter((id) => id !== gone.boardTask) })) };
      return gone.agentId ? this.leave(next, gone.agentId) : next;
    });
  }

  // ----- Reading Orca

  private async show(dispatchId: string): Promise<Shown | "gone" | null> {
    try {
      const shown = await this.adapter.runCli<Shown>(["orchestration", "worker-show", "--dispatch", dispatchId], 30_000);
      return isObject(shown) && shown.dispatchId === dispatchId && str(shown.state) ? shown : null;
    } catch (error) {
      return codeOf(error) === "dispatch_not_found" ? "gone" : null;
    }
  }

  /** The worker_done on a task: false when Orca's list was read and holds no usable one, null when it couldn't be read. */
  private async report(runId: string, taskId: string): Promise<{ failed: boolean; body: string } | false | null> {
    const listed = await this.adapter.runCli<{ tasks?: { id?: string; result?: string | null }[] }>(["orchestration", "task-list", "--run", runId, "--full"], 30_000).catch(() => null);
    if (!Array.isArray(listed?.tasks)) return null;
    // A result that can't be read is no usable one.
    const result: any = await Promise.resolve(listed.tasks.find((entry) => entry?.id === taskId)?.result || "null").then(JSON.parse).catch(() => null);
    const body = str(result?.body)?.trim() || str(result?.subject)?.trim();
    return result?.provenance === "worker_report" && str(result.outcome) && body ? { failed: result.outcome === "failed", body: excerpt(body, 4000) } : false;
  }

  /** "closed", or the state of a member's chat or terminal; null when Orca can't say. */
  private async stateOf(agentId: string): Promise<string | null> {
    if (!isChatHandle(agentId)) return (await this.adapter.terminalAlive(agentId)) ? this.adapter.probeState(agentId) : "closed";
    try {
      const listed = await this.adapter.runCli<{ agents?: { orcaSessionId?: string; state?: string }[] }>(["agent", "list"], 30_000);
      if (!Array.isArray(listed?.agents)) return null;
      const found = listed.agents.find((entry) => entry.orcaSessionId === chatSessionId(agentId));
      return found ? (found.state ?? null) : "closed";
    } catch {
      return null;
    }
  }

  /** Reads one row's own dispatch and task and copies what Orca says. One that stopped with no report, or that Orca lost, is read again. */
  async refresh(runId: string, no: number): Promise<OwnedRow | undefined> {
    const row = this.row(runId, no);
    if (!row || !(row.stage === "open" || row.stage === "unconfirmed" || row.stage === "stopped" || row.stage === "lost") || !row.dispatchId || !row.taskId || !row.runId) return row;
    const shown = await this.show(row.dispatchId);
    if (shown === "gone" && row.stage !== "stopped") {
      // Orca can lose a dispatch whose member goes on, or for a moment: only a chat that is not at work makes a row lost,
      // and a lost row is asked about again.
      const atWork = /^(working|blocked|waiting)$/.test((row.agentId ? await this.stateOf(row.agentId) : null) ?? "working");
      if (!atWork && row.stage !== "lost") await this.write(runId, no, row.stage, { stage: "lost", note: undefined });
      else if (atWork && row.stage === "lost") await this.write(runId, no, row.stage, { stage: "open", note: GONE, silent: undefined });
      else if (atWork && row.note !== GONE) await this.write(runId, no, row.stage, { note: GONE });
    }
    if (!shown || shown === "gone") return this.row(runId, no);
    const patch: Partial<OwnedRow> = row.stage === "lost" ? { stage: "open", note: undefined } : row.note === GONE ? { note: undefined } : {};
    const ran = !row.differs && [shown.settings?.configured, shown.settings?.runtime].find((said) => said && differs(said, row.model, row.effort));
    if (ran) patch.differs = `${ran.model ?? "?"} · ${ran.effort ?? "?"}`;
    if (SETTLED.test(shown.state)) {
      const report = await this.report(row.runId, row.taskId);
      if (report) Object.assign(patch, { stage: report.failed ? "failed" : "done", result: report.body, note: undefined });
      // Not lost: read again each time, and taken as soon as it can be.
      else if (report === false && row.stage !== "stopped") Object.assign(patch, { stage: "stopped", note: `Orca: ${shown.state}` });
    } else if (row.stage === "open" || row.stage === "lost") {
      const silent = shown.activity === "idle" && !waits(shown);
      if (!!row.silent !== silent) patch.silent = silent;
    }
    if (Object.keys(patch).length) await this.write(runId, no, row.stage, patch);
    return this.row(runId, no);
  }

  /** The sweep: rows nobody waits for become unconfirmed, and unsettled ones are read. */
  async sweep(runId: string): Promise<void> {
    for (const row of this.store.get(runId)?.owned ?? []) {
      if (row.stage === "sending" && !this.inFlight.has(`${runId}:${row.row}`)) await this.write(runId, row.row, "sending", { stage: "unconfirmed", note: "the plugin restarted while sending it" });
      await this.refresh(runId, row.row);
    }
  }

  /** On the lead's next command: reads its unfinished rows, and asks Orca, as the lead, about lost answers. */
  async resolve(lead: string): Promise<void> {
    const open = this.rows(lead).filter(({ run, row }) => unfinishedRow(row) || ((row.stage === "stopped" || row.stage === "lost") && run.status === "active"));
    for (const runId of new Set(open.map(({ run }) => run.id))) await this.sweep(runId);
    for (const { run, row } of this.rows(lead).filter((entry) => entry.row.stage === "unconfirmed")) await this.recall(lead, run.id, row);
  }

  /** What Orca says of the request that made a row; a completed one's receipt is taken into the row. */
  private async recall(lead: string, runId: string, row: OwnedRow): Promise<string | undefined> {
    const known = await asLead<{ state?: string; receipt?: unknown }>(this.adapter, lead, ["orchestration", "request-show", "--request", row.request, "--full"], 30_000).catch(() => null);
    // Completed with no receipt names nobody: nothing to act on.
    if (known?.state !== "completed" || !known.receipt) return known?.state === "completed" ? undefined : known?.state;
    await this.answered(runId, row.row, known.receipt);
    await this.refresh(runId, row.row);
    return known.state;
  }

  /** A member's status changed: attention is shown, and a finished turn, or any word from a lost one, is a reason to ask Orca. Nothing more. */
  async status(run: Run, agentId: string, state: string): Promise<void> {
    let row = this.lastOf(run, agentId);
    if (!row) return;
    if (state === "done" || row.stage === "lost") row = await this.refresh(run.id, row.row);
    if (row?.stage === "open" && (state === "blocked" || state === "working")) await this.store.mutate(run.id, (current) => updateMember(current, agentId, { state: state === "blocked" ? "attention" : "working" }, now()));
  }

  // ----- Sending work

  private async ask(lead: string, args: string[], refusals: ReadonlySet<string>, from: boolean): Promise<Answer> {
    try {
      return { receipt: await asLead<unknown>(this.adapter, lead, args, 180_000, from) };
    } catch (error) {
      const code = codeOf(error);
      return refusals.has(code) ? { refused: `${code}: ${messageOf(error)}`, code } : { unsure: messageOf(error) };
    }
  }

  /** A message into a dispatch's chat, as the lead. */
  private tell(lead: string, dispatchId: string, task: string, body: string, request: string, more: string[] = []): Promise<Answer> {
    return withText("body", body, (text) => this.ask(lead, ["orchestration", "send", "--full", "--to", `dispatch:${dispatchId}`, "--subject", excerpt(task, 80), ...text, ...more, "--retry-request", request], MESSAGE_REFUSED, true));
  }

  /** Records what came of a row's request; gives the refusal when Orca did nothing, and the row goes. */
  private async record(runId: string, row: OwnedRow, request: () => Promise<Answer>): Promise<Extract<Answer, { refused: string }> | undefined> {
    try {
      const answer = await request();
      if ("refused" in answer) {
        await this.remove(runId, row);
        return answer;
      }
      if ("unsure" in answer) await this.write(runId, row.row, "sending", { stage: "unconfirmed", note: answer.unsure });
      else await this.answered(runId, row.row, answer.receipt);
    } finally {
      this.inFlight.delete(`${runId}:${row.row}`);
    }
  }

  /** Copies the answer to a start or a follow-up into its row: open only when Orca names all of it and says ready. */
  private async answered(runId: string, no: number, receipt: unknown): Promise<void> {
    const row = this.row(runId, no);
    if (!row) return;
    const got = readReceipt(receipt);
    const follow = row.after !== undefined;
    // A follow-up names its member by chat, or by handle alone when Orca reuses it; another chat is the one Orca moved to.
    const agentId = got.agentId ?? (follow && !got.created && !!got.handle && got.handle === row.handle ? row.agentId : undefined);
    const delivered = !follow || ["follow_up", "reopened", "started_fresh"].includes(got.delivery ?? "");
    // Ids another row already has would hand that row's result to this one.
    const taken = this.store.allRuns().some((run) => run.owned?.some((other) => (run.id !== runId || other.row !== no) && ((got.taskId && other.taskId === got.taskId) || (got.dispatchId && other.dispatchId === got.dispatchId))));
    const ids: Partial<OwnedRow> = {};
    for (const key of ["runId", "taskId", "dispatchId"] as const) if (got[key] && !taken) ids[key] = got[key];
    const open = got.ready && delivered && !!ids.runId && !!ids.taskId && !!ids.dispatchId && !!agentId;
    await this.write(runId, no, ["sending", "unconfirmed"], { ...ids, ...(agentId ? { agentId, handle: got.handle ?? row.handle } : {}), stage: open ? "open" : "unconfirmed", note: open ? undefined : taken ? "Orca's answer repeats another task's ids" : got.why });
  }

  /** The reply about a dispatch just sent. */
  private outcome(order: Order, no: number, done: string): Outcome {
    const lang = order.run.language;
    const row = this.row(order.run.id, no)!;
    const said = !unsure(row.stage) ? done : `${inLanguage(lang, "NOT CONFIRMED", "没确认", "未確認")}: ${row.note ?? ""}. ${inLanguage(lang, "Your next command asks Orca again; if it stays unconfirmed, look for that chat in Orca, then delegate the role with retryUnconfirmed: true.", "你下一条命令会再向 Orca 查一次；还是没确认的话，先在 Orca 里看有没有这个对话，再带 retryUnconfirmed: true 重派这个角色。", "你下一則指令會再向 Orca 查一次；仍未確認的話，先在 Orca 裡看有沒有這個對話，再帶 retryUnconfirmed: true 重派這個角色。")}`;
    return { lines: [`- ${order.label(row.title)}: ${said}`], sent: true, agentId: row.agentId };
  }

  /** What a new member is told: its role and task, and to hand in the way Orca's preamble says. */
  private brief(order: Order, again: boolean): string {
    const { spec, run, task } = order;
    const lang = run.language;
    const t = (en: string, zh: string, zhHant: string) => inLanguage(lang, en, zh, zhHant);
    const after = order.keep ? t("The lead has this chat kept open after you hand in.", "协调器要这个对话在交卷后留着。", "協調者要這個對話在交卷後留著。") : t("About two minutes after you hand in, this chat closes by itself.", "交卷约两分钟后这个对话自动关闭。", "交卷約兩分鐘後這個對話自動關閉。");
    const finish = `${t("When you finish, hand in with the worker_done command in Orca's preamble; in its body say what you changed, how you checked it, and what is left or blocked. Before that, stop the background commands and sub-agents you started; if something must keep running, first ask the lead to keep you open, with the preamble's ask command. ", "完成后按 Orca 前言里的 worker_done 命令交卷，正文写：改了什么、怎么核的、遗留或受阻。交卷前收掉你自己起的后台命令和子代理；还要继续跑的，先用前言里的提问命令请协调器留着你。", "完成後按 Orca 前言裡的 worker_done 指令交卷，正文寫：改了什麼、怎麼核對的、遺留或受阻。交卷前收掉你自己起的背景指令和子代理；還要繼續跑的，先用前言裡的提問指令請協調者留著你。")}${after}`;
    if (again) return [t("More work from the lead:", "协调器又给你派了活：", "協調者又派工給你："), task, finish].join("\n\n");
    return [
      t(`You are the "${spec.name}" member of an agent team in Orca; your work comes from the lead (run ${run.id}). Do it alone: only the lead reads your result.`, `你是 Orca 中一个智能体团队的成员「${spec.name}」，工作来自团队的协调器（运行 ${run.id}）。独自完成，只有协调器读你的结果。请用简体中文回复和汇报。`, `你是 Orca 中一個智能體團隊的成員「${spec.name}」，工作來自團隊的協調者（執行 ${run.id}）。獨自完成，只有協調者讀你的結果。請用繁體中文回覆和回報。`),
      order.goal.trim() ? t(`Team goal: ${order.goal.trim()}`, `团队目标：${order.goal.trim()}`, `團隊目標：${order.goal.trim()}`) : "",
      spec.folders.length ? t(`Your folders: ${spec.folders.join(", ")}. Stay inside them unless the task says otherwise.`, `你的文件夹：${spec.folders.join(", ")}。除非任务另有说明，不要超出。`, `你的資料夾：${spec.folders.join(", ")}。除非任務另有說明，不要超出。`) : "",
      spec.instructions.trim() ? t(`Role notes: ${spec.instructions.trim()}`, `角色说明：${spec.instructions.trim()}`, `角色說明：${spec.instructions.trim()}`) : "",
      `## ${t("Task", "任务", "任務")}\n${task}`,
      finish,
    ].filter(Boolean).join("\n\n");
  }

  private async start(order: Order): Promise<Outcome> {
    const { lead, run, spec } = order;
    const lang = run.language;
    const taken = [...this.rows(lead).map(({ row }) => row.title), ...this.store.members().filter((entry) => entry.leadTerminalId === lead).map((entry) => entry.title)];
    const row = await this.add(run.id, { role: spec.name, title: memberTitle(spec.name, taken), task: order.task, agent: spec.agent, model: spec.model, effort: spec.effort });
    if (!row) return this.ended(order);
    const refused = await this.record(run.id, row, () => withText("spec", this.brief(order, false), async (text) => {
      const start = (model?: string, effort?: string, request = row.request) => this.ask(lead, [
        "orchestration", "worker-start", "--full", "--worktree", worktreeSelector(order.workspaceId, order.path) ?? `path:${order.path}`, "--agent", spec.agent,
        ...(model ? ["--model", model] : []), ...(effort ? ["--effort", effort] : []), ...(order.keep ? ["--keep-open"] : []),
        "--task-title", row.title, ...text, "--retry-request", request,
      ], REFUSED, true);
      const first = await start(spec.model, spec.effort);
      // Antigravity names some models with their effort in the id and takes no `--effort` for them: the same choice.
      if (!("refused" in first) || !/^(invalid_argument|capability_unsupported)$/.test(first.code) || spec.agent !== "antigravity" || !spec.model || !spec.effort) return first;
      const request = randomUUID();
      await this.write(run.id, row.row, "sending", { request });
      return start(joined(spec.model, spec.effort), undefined, request);
    }));
    if (refused) return { lines: [`- ${spec.name}: ${inLanguage(lang, "not started", "未启动", "未啟動")}: ${refused.refused}`], sent: false };
    return this.outcome(order, row.row, order.keep ? inLanguage(lang, "started with --keep-open: it stays open after handing in", "已启动（带 --keep-open，交卷后留着）", "已啟動（帶 --keep-open，交卷後留著）") : inLanguage(lang, "started", "已启动", "已啟動"));
  }

  /** More work for a settled member, through its dispatch: Orca continues its chat, reopening it when closed. */
  private async followUp(order: Order, before: OwnedRow): Promise<Outcome & { dead?: string }> {
    const { lead, run, spec } = order;
    const lang = run.language;
    const not = (why: string, dead?: string) => ({ lines: [`- ${before.title}: ${inLanguage(lang, "not sent", "没发出去", "沒送出")}: ${why}`], sent: false, dead });
    // Once Orca has handed a dispatch on, a message into the chat would be read as part of the later task.
    const shown = await this.show(before.dispatchId!);
    if (!shown) return not(inLanguage(lang, "Orca couldn't say how its chat stands", "Orca 查不到它对话的状态", "Orca 查不到它對話的狀態"));
    const gone = !before.agentId ? inLanguage(lang, "Orca never named its chat", "Orca 一直没给出它的对话号", "Orca 一直沒給出它的對話號")
      : shown === "gone" ? inLanguage(lang, "Orca no longer knows its dispatch", "Orca 查不到它原来那一单", "Orca 查不到它原來那一單")
      : shown.handedOnTo ? inLanguage(lang, "its chat is doing work Orca got outside the plugin", "它的对话在做插件外派的活", "它的對話在做外掛外派的工作") : undefined;
    if (gone) return not(gone, gone);
    await order.open?.();
    const row = await this.add(run.id, { role: before.role, title: before.title, task: order.task, agent: spec.agent, model: spec.model, effort: spec.effort, agentId: before.agentId, handle: before.handle, after: before.dispatchId });
    if (!row) return this.ended(order);
    // A message can't ask Orca to keep the chat, so this member is told it closes.
    const refused = await this.record(run.id, row, () => this.tell(lead, before.dispatchId!, order.task, this.brief({ ...order, keep: false }, true), row.request));
    if (refused) {
      const dead = CANT_CONTINUE.has(refused.code) ? refused.refused : undefined;
      return not(dead ?? `${refused.refused}${inLanguage(lang, " (if it keeps happening, delegate under another role name)", "（一直这样就换个角色名派）", "（一直這樣就換個角色名派）")}`, dead);
    }
    const chat = this.row(run.id, row.row)!.agentId === before.agentId ? inLanguage(lang, "continued in its chat", "接着原对话", "接著原對話") : inLanguage(lang, "Orca started a new chat for it", "Orca 给它换了新对话", "Orca 給它換了新對話");
    const sent = this.outcome(order, row.row, chat);
    const keepIt = `orca orchestration worker-keep-open --dispatch ${this.row(run.id, row.row)!.dispatchId ?? "<id>"}`;
    if (order.keep) sent.lines.push(`  ${inLanguage(lang, `Not kept this time. To keep it: \`${keepIt}\``, `这次没留。要留：\`${keepIt}\``, `這次沒留。要留：\`${keepIt}\``)}`);
    return { ...sent, continued: true };
  }

  /** One role's task in a delegation: its settled member goes on, else a new one starts. */
  async delegate(order: Order): Promise<Outcome> {
    const { run, spec } = order;
    const lang = run.language;
    const no = (why: string): Outcome => ({ lines: [`- ${spec.name}: ${inLanguage(lang, "not started", "未启动", "未啟動")}: ${why}`], sent: false });
    if (spec.effort && !spec.model) return no(inLanguage(lang, "the team gives an effort but no model; nothing is started on a model the team didn't name", "团队只写了档位没写模型，不派", "團隊只寫了檔位沒寫模型，不派"));
    const found = this.latest(order.lead, { role: spec.name });
    let last = found && (await this.refresh(found.run.id, found.row.row))!;
    if (!last) return this.start(order);
    // Given again while Orca may still be on the request that made the row, the work would have two members.
    if (unsure(last.stage) && order.retry) {
      const said = await this.recall(order.lead, found!.run.id, last);
      if (said !== "completed" && said !== "absent") return no(inLanguage(lang, "Orca may still be working on the last request, so giving the work again now could start two members. Delegate again in a while; if it stays so (Orca restarted in between), make sure in Orca that no chat of it exists, then delegate under another role name.", "Orca 可能还在处理上一次的请求，现在重派会起两个人。过一会儿再派；一直这样（Orca 中途重启过）的话，先在 Orca 里看清楚没有它的对话，再换个角色名派。", "Orca 可能還在處理上一次的請求，現在重派會起兩個人。過一會兒再派；一直這樣（Orca 中途重啟過）的話，先在 Orca 裡看清楚沒有它的對話，再換個角色名派。"));
      last = this.row(found!.run.id, last.row)!;
    }
    const stop = last.note !== GONE && last.dispatchId && `orca orchestration worker-stop --dispatch ${last.dispatchId}`;
    if (unsure(last.stage)) {
      if (!order.retry) return no(inLanguage(lang, `its last task was never confirmed (${last.note ?? "no receipt"}). Look for its chat in Orca, then delegate again with retryUnconfirmed: true.`, `上一单一直没确认（${last.note ?? "没有回执"}）。先在 Orca 里看有没有它的对话，再带 retryUnconfirmed: true 重派。`, `上一單一直未確認（${last.note ?? "沒有回執"}）。先在 Orca 裡看有沒有它的對話，再帶 retryUnconfirmed: true 重派。`));
      const over = (!last.agentId || (await this.stateOf(last.agentId)) === "closed") && (!last.dispatchId || (await this.show(last.dispatchId).then((shown) => shown === "gone" || SETTLED.test(shown?.state ?? "")))); // chat and dispatch, each it has
      if (!over) return no(inLanguage(lang, `that task is still open (or Orca can't say): ${stop ? `stop it with \`${stop}\`` : "close it in Orca's window"}, then delegate again with retryUnconfirmed: true.`, `那一单还开着（或查不到）：${stop ? `先用 \`${stop}\` 停掉它` : "请先在 Orca 窗口里关掉"}，再带 retryUnconfirmed: true 重派。`, `那一單還開著（或查不到）：${stop ? `先用 \`${stop}\` 停掉它` : "請先在 Orca 視窗裡關掉"}，再帶 retryUnconfirmed: true 重派。`));
      await this.write(found!.run.id, last.row, ["sending", "unconfirmed"], { stage: "abandoned" });
      return this.start(order);
    }
    if (last.stage === "open" && last.note === GONE) return no(inLanguage(lang, "Orca no longer knows its task, but its chat may still be working: close it in Orca's window, then delegate again.", "Orca 查不到它这一单，但它的对话可能还在干：请在 Orca 窗口里关掉再派。", "Orca 查不到它這一單，但它的對話可能還在做：請在 Orca 視窗裡關掉再派。"));
    if (stalled(last)) return no(inLanguage(lang, `it ended its turn without handing in (or waits for your answer). Answer it with \`orca orchestration reply --id <msg>\`, or nudge it with ${LEAD_TOOLS.send}. To give up on it: \`${stop}\`, then delegate again.`, `它停下了没交（或在等你回话）。用 \`orca orchestration reply --id <号>\` 回它，或用 ${LEAD_TOOLS.send} 催；不要了就 \`${stop}\`，再派。`, `它停下了沒交（或在等你回覆）。用 \`orca orchestration reply --id <號>\` 回它，或用 ${LEAD_TOOLS.send} 催；不要了就 \`${stop}\`，再派。`));
    if (last.stage === "open") return no(inLanguage(lang, "it is still on its last task", "上一单还在干", "上一單還在做"));
    if (/^(done|failed|stopped)$/.test(last.stage) && sameRuntime(last, spec)) {
      const again = await this.followUp(order, last);
      if (!again.dead) return again;
      const fresh = await this.start(order);
      fresh.lines.push(`  ${inLanguage(lang, `Its old chat can't be continued (${again.dead}).`, `原来的对话接不上了（${again.dead}）。`, `原來的對話接不上了（${again.dead}）。`)}`);
      return fresh;
    }
    return this.start(order);
  }

  /** The lead's message to a member: its next task, or a nudge for one that stopped without handing in. */
  async send(order: Order, agentId: string): Promise<Outcome> {
    const { lead, run, spec, task } = order;
    const lang = run.language;
    const no = (why: string): Outcome => ({ lines: [why], sent: false });
    const found = this.latest(lead, { agentId })!;
    const last = (await this.refresh(found.run.id, found.row.row))!;
    if (!sameRuntime(last, spec)) return no(inLanguage(lang, `The team file now gives ${spec.name} another model or effort: use delegate, which starts a new member on it.`, `团队文件里 ${spec.name} 的模型或档位改过了：请用 delegate，会按新的起一个成员。`, `團隊檔案裡 ${spec.name} 的模型或檔位改過了：請用 delegate，會按新的啟動一個成員。`));
    if (unsure(last.stage)) return no(inLanguage(lang, `${last.title}'s last task was never confirmed: look at its chat, then delegate the role with retryUnconfirmed: true.`, `${last.title} 上一单没确认：先看它的对话，再带 retryUnconfirmed: true 重派这个角色。`, `${last.title} 上一單未確認：先看它的對話，再帶 retryUnconfirmed: true 重派這個角色。`));
    if (last.stage === "lost" || last.stage === "abandoned") return no(inLanguage(lang, `Orca can't continue ${last.title}: delegate the role again.`, `${last.title} 这一单接不上了：请用 delegate 重派这个角色。`, `${last.title} 這一單接不上了：請用 delegate 重派這個角色。`));
    if (last.stage === "open") {
      if (last.note === GONE) return no(inLanguage(lang, `Orca no longer knows ${last.title}'s task, but its chat may still be working: close it in Orca's window, then delegate the role again.`, `Orca 查不到 ${last.title} 这一单，但它的对话可能还在干：请在 Orca 窗口里关掉，再用 delegate 重派这个角色。`, `Orca 查不到 ${last.title} 這一單，但它的對話可能還在做：請在 Orca 視窗裡關掉，再用 delegate 重派這個角色。`));
      if (!last.silent) return no(inLanguage(lang, `${last.title} is still working: end your turn and send it once it has handed in.`, `${last.title} 还在干活：先结束你的回合，等它交卷后再发。`, `${last.title} 還在工作：先結束你的回合，等它交卷後再傳。`));
      // It stopped without handing in: a nudge into the open task. Orca refuses, rather than queue it or make a new task.
      const answer = await this.tell(lead, last.dispatchId!, task, task, randomUUID(), ["--delivery", "immediate"]);
      if ("receipt" in answer && readReceipt(answer.receipt).mail) return { lines: [inLanguage(lang, `Nudged ${last.title}.`, `已催 ${last.title}。`, `已催 ${last.title}。`)], sent: true, agentId };
      const why = "refused" in answer ? answer.refused : "unsure" in answer ? answer.unsure : "Orca's receipt names no message";
      return no(inLanguage(lang, `Not sent to ${last.title}: ${why}`, `没送到 ${last.title}：${why}`, `沒送到 ${last.title}：${why}`));
    }
    const again = await this.followUp(order, last);
    if (again.dead) again.lines.push(inLanguage(lang, "Use delegate to start a new member for this role.", "请用 delegate 为这个角色起一个新成员。", "請用 delegate 為這個角色啟動一個新成員。"));
    return again;
  }

  private mismatch(row: OwnedRow, lang: PromptLanguage): string {
    const team = `${row.model ?? "?"} · ${row.effort ?? "?"}`;
    return inLanguage(lang, `it runs ${row.differs}, not the team's ${team}`, `实际跑的是 ${row.differs}，不是团队定的 ${team}`, `實際跑的是 ${row.differs}，不是團隊定的 ${team}`);
  }

  /** Model mismatches no reply has carried yet: said once, and `status` goes on showing them. */
  async news(lead: string): Promise<string[]> {
    const found = this.rows(lead).filter(({ row }) => row.differs && !row.told);
    for (const { run, row } of found) await this.write(run.id, row.row, null, { told: true });
    return found.map(({ run, row }) => `${row.title}: ${this.mismatch(row, run.language)}`);
  }

  /** One line per member of a run, with the dispatch id Orca's own commands take. */
  describe(run: Run, lang: PromptLanguage, only: (row: OwnedRow) => boolean = () => true): string {
    const t = (en: string, zh: string, zhHant: string) => inLanguage(lang, en, zh, zhHant);
    const words: Record<Stage | "silent", string> = { sending: t("sending", "正在派", "正在派"), unconfirmed: t("not confirmed", "没确认", "未確認"), open: t("working", "在干", "在做"), done: t("handed in", "交了", "交了"), failed: t("handed in as failed", "交了（失败）", "交了（失敗）"), stopped: t("stopped without handing in", "停下没交", "停下沒交"), lost: t("unknown to Orca", "Orca 查不到", "Orca 查不到"), abandoned: t("given up", "不管了", "不管了"), silent: t("ended its turn without handing in (or waits for your answer)", "停下没交（或在等你回话）", "停下沒交（或在等你回覆）") };
    const newest = new Map((run.owned ?? []).map((row) => [row.agentId ?? row.role, row]));
    const lines = [...newest.values()].filter(only).map((row) => `- ${row.title}: ${words[stalled(row) ? "silent" : row.stage]}${row.dispatchId ? ` [${row.dispatchId}]` : ""}${row.differs ? ` · ${this.mismatch(row, lang)}` : ""}${row.note ? ` · ${row.note}` : ""}`);
    return lines.length ? [t("Members Orca started:", "Orca 起的成员：", "Orca 啟動的成員："), ...lines].join("\n") : "";
  }
}
