// Delegation members that Orca starts itself (worker/owned.ts). The fake answers the orchestration verbs the way Orca
// 1.4.322 does: a dispatch is "ready" while its worker works, a worker_done settles it, a message to a settled dispatch
// continues the same chat (reopened when closed) under a new dispatch, and `--delivery immediate` refuses a busy or
// settled worker. The plugin never stops, releases or keeps a member: `stop` here is the coordinator using Orca's own
// command. Tests named "review N" are the eleven blocking findings of the second review, "third review N" the third's,
// "fourth review N" the four changes the fourth asked for, "fifth review" the one the fifth asked for.
import { existsSync, mkdirSync, mkdtempSync, readFileSync, statSync, utimesSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { beforeEach, describe, expect, it, vi } from "vitest";
import { OrcaAdapter, type OrcaWorker } from "../src/worker/adapter";
import { endLead, handleShim, initCollaboration, onAgentStatus, reconcile } from "../src/worker/collab";
import { runFinished } from "../src/shared/collab";
import { resetOrchestrationSupport } from "../src/worker/orchestra";
import { sweepTexts } from "../src/worker/owned";
import { Store, type LeadSession } from "../src/worker/store";
import { checkTeam, type Team } from "../src/shared/team";

const orcaWorker: OrcaWorker = {
  api: { major: 1, minor: 11 },
  host: { call: async <T,>() => ({}) as T, has: () => true },
  commands: { register: () => ({ dispose() {} }) },
  events: { on: () => ({ dispose() {} }) },
  hooks: { on: () => ({ dispose() {} }) },
  panels: { handle: () => ({ dispose() {} }), post() {} },
  storage: { get: async () => null, set: async () => undefined },
  settings: { get: async () => null },
  log() {},
};

type State = "working" | "done" | "blocked" | "waiting";
type Session = { id: string; handle: string; agent: string; state: State; closed: boolean };
type Dispatch = { id: string; task: string; session: string; state: "ready" | "succeeded" | "failed"; keep: boolean; configured: { model?: string; effort?: string }; result: string | null; handedOnTo?: string };

const flag = (args: string[], name: string) => {
  const at = args.indexOf(name);
  return at >= 0 ? args[at + 1] : undefined;
};
/** Orca saying no, with its code. */
const refused = (message: string, code = "invalid_argument") => Object.assign(new Error(message), { code });
const lost = () => new Error("the connection was lost");

class FakeOrca extends OrcaAdapter {
  calls: string[][] = [];
  launched: { terminalId: string; agent: string }[] = [];
  sent: { terminalId: string; text: string }[] = [];
  help = "Usage: orca orchestration worker-start (--spec <text> | --spec-file <path|->) [--keep-open] [--full] [--retry-request <id>]";
  sessions = new Map<string, Session>();
  dispatches = new Map<string, Dispatch>();
  /** Long texts Orca read from a file, as they were then. */
  files: { path: string; text: string; mode: number }[] = [];
  /** Answers instead of the next `worker-start` or `send --to dispatch:` calls. */
  onStart: ((args: string[]) => unknown) | null = null;
  onFollowUp: ((args: string[]) => unknown) | null = null;
  /** Extra fields of a `worker-show`, by dispatch. */
  shows: (dispatch: Dispatch) => Record<string, unknown> = () => ({});
  /** What `request-show` says of a request. */
  requests: (id: string) => Record<string, unknown> = () => ({ state: "absent" });
  /** Verbs that fail the way an unreachable CLI does. */
  down = new Set<string>();
  private held: { verb: string; gate: Promise<void>; arrived: () => void } | null = null;
  private count = 0;

  constructor() {
    super(orcaWorker);
  }

  callsOf(verb: string): string[][] {
    return this.calls.filter((args) => args.slice(0, 2).join(" ") === verb && !args.includes("--help"));
  }

  /** Holds the next call of a verb until `release`; `reached` resolves once it waits there. */
  hold(verb: string): { reached: Promise<void>; release: () => void } {
    let release!: () => void;
    let arrived!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const reached = new Promise<void>((resolve) => { arrived = resolve; });
    this.held = { verb, gate, arrived };
    return { reached, release };
  }

  private textOf(args: string[], name: string): string {
    const file = flag(args, `--${name}-file`);
    if (!file) return flag(args, `--${name}`) ?? "";
    const text = readFileSync(file, "utf8");
    this.files.push({ path: file, text, mode: statSync(file).mode & 0o777 });
    return text;
  }

  override async rawCli(args: string[]): Promise<string> {
    this.calls.push(args);
    return this.help;
  }

  override async runCli<T>(args: string[]): Promise<T> {
    this.calls.push(args);
    const verb = args.slice(0, 2).join(" ");
    const held = this.held?.verb === verb ? this.held : null;
    if (held) {
      this.held = null;
      held.arrived();
      await held.gate;
    }
    if (this.down.has(verb)) throw lost();
    if (verb === "orchestration worker-start") return (this.onStart ? this.onStart(args) : this.start(args)) as T;
    if (verb === "orchestration worker-show") return this.show(flag(args, "--dispatch")!) as T;
    if (verb === "orchestration request-show") return { requestId: flag(args, "--request"), ...this.requests(flag(args, "--request")!) } as T;
    if (verb === "orchestration send") return (this.onFollowUp ? this.onFollowUp(args) : this.message(args)) as T;
    if (verb === "orchestration task-list") return { tasks: [...this.dispatches.values()].map((d) => ({ id: d.task, status: d.state === "ready" ? "dispatched" : d.state === "succeeded" ? "completed" : d.result ? "failed" : "blocked", result: d.result })) } as T;
    if (verb === "agent list") return { agents: [...this.sessions.values()].filter((s) => !s.closed).map((s) => ({ orcaSessionId: s.id, kind: "chat", agent: s.agent, state: s.state })) } as T;
    return {} as T;
  }

  start(args: string[]): Record<string, unknown> {
    const agent = flag(args, "--agent")!;
    const model = flag(args, "--model");
    const effort = flag(args, "--effort");
    if (agent === "antigravity" && effort) throw refused(`Agent antigravity model ${model} does not support effort ${effort}.`);
    const combined = agent === "antigravity" ? /^(.*)-(low|medium|high|xhigh|max)$/.exec(model ?? "") : null;
    this.textOf(args, "spec");
    const n = ++this.count;
    const session: Session = { id: `s${n}`, handle: `structworker_${n}`, agent, state: "working", closed: false };
    const configured = { model: combined ? combined[1] : model, effort: combined ? combined[2] : effort };
    const dispatch: Dispatch = { id: `ctx_${n}`, task: `task_${n}`, session: session.id, state: "ready", keep: args.includes("--keep-open"), configured, result: null };
    this.sessions.set(session.id, session);
    this.dispatches.set(dispatch.id, dispatch);
    return {
      state: "ready", runId: "run_w", taskId: dispatch.task, dispatchId: dispatch.id, mode: { mode: "structured" },
      effects: [{ kind: "terminal", role: "agent", action: "created", id: session.handle, sessionId: session.id }],
      residualResources: [], ...(dispatch.keep ? { keptOpen: true } : {}),
    };
  }

  private show(id: string) {
    const dispatch = this.dispatches.get(id);
    if (!dispatch) throw refused("Unknown dispatch.", "dispatch_not_found");
    const session = this.sessions.get(dispatch.session)!;
    return {
      dispatchId: id, taskId: dispatch.task, runId: "run_w", state: dispatch.state, terminal: session.handle,
      activity: session.closed ? undefined : session.state === "working" ? "working" : "idle",
      settings: { configured: dispatch.configured }, ...(dispatch.handedOnTo ? { handedOnTo: dispatch.handedOnTo } : {}), ...this.shows(dispatch),
    };
  }

  /** The coordinator's `worker-stop`: fences an open dispatch and closes its chat. */
  stop(n: number) {
    const dispatch = this.dispatches.get(`ctx_${n}`)!;
    dispatch.state = "failed";
    this.sessions.get(dispatch.session)!.closed = true;
  }

  /** A message to a dispatch: mail while it is open, else its worker's next task in the same chat. */
  message(args: string[]): Record<string, unknown> {
    const to = flag(args, "--to")!;
    this.textOf(args, "body");
    const parent = this.dispatches.get(to.slice("dispatch:".length))!;
    const session = this.sessions.get(parent.session)!;
    if (flag(args, "--delivery") === "immediate" && (parent.state !== "ready" || session.state === "working")) throw refused(`Worker ${parent.id} is busy or settled.`, "worker_busy");
    if (parent.state === "ready" && !session.closed) return { message: { id: "msg_1", to_handle: to } };
    const delivery = session.closed ? "reopened" : "follow_up";
    session.closed = false;
    session.state = "working";
    const n = ++this.count;
    const child: Dispatch = { id: `ctx_${n}`, task: `task_${n}`, session: session.id, state: "ready", keep: false, configured: parent.configured, result: null };
    this.dispatches.set(child.id, child);
    parent.handedOnTo = child.id;
    // Orca names a reused agent by its handle alone, and says "terminal" mode for a chat that takes it in place.
    return {
      state: "ready", delivery, dispatchId: child.id, taskId: child.task, runId: "run_w", mode: { mode: delivery === "follow_up" ? "terminal" : "structured" },
      effects: [{ kind: "terminal", role: "agent", action: "reused", id: session.handle }], residualResources: [],
    };
  }

  /** The member's worker_done. */
  handIn(n: number, body: string, outcome: "succeeded" | "failed" = "succeeded") {
    const dispatch = this.dispatches.get(`ctx_${n}`)!;
    dispatch.state = outcome;
    dispatch.result = JSON.stringify({ provenance: "worker_report", outcome, subject: "done", body });
    this.sessions.get(dispatch.session)!.state = "done";
  }
  /** The member's turn ends without a hand-in: Orca keeps the dispatch open and tells the coordinator. */
  ends(n: number) {
    this.sessions.get(this.dispatches.get(`ctx_${n}`)!.session)!.state = "done";
  }
  /** Orca records the dispatch as failed with no report, and its task as blocked. */
  stopped(n: number) {
    const dispatch = this.dispatches.get(`ctx_${n}`)!;
    dispatch.state = "failed";
    this.sessions.get(dispatch.session)!.state = "done";
  }
  /** Orca, two minutes after a worker_done: every settled worker not kept open and not given more work is closed. */
  autoRelease() {
    for (const dispatch of this.dispatches.values()) {
      if (dispatch.state !== "ready" && !dispatch.keep && !dispatch.handedOnTo) this.sessions.get(dispatch.session)!.closed = true;
    }
  }

  override async launch(input: { agent: string; surface?: "chat" | "terminal" }) {
    const n = ++this.count;
    const terminalId = input.surface === "chat" ? `structured-agent-session-old${n}` : `term_old${n}`;
    this.launched.push({ terminalId, agent: input.agent });
    return { terminalId, surface: input.surface ?? "terminal", note: null };
  }
  override async send(terminalId: string, text: string) {
    this.sent.push({ terminalId, text });
    return true;
  }
  override async listAgents() {
    return [...this.sessions.values()].filter((s) => !s.closed).map((s) => ({ terminalId: `structured-agent-session-${s.id}`, title: null, agent: s.agent, state: s.state, stateStartedAt: Date.now(), workspaceId: "w", at: Date.now() }));
  }
  override async terminalAlive() {
    return true;
  }
  override async closeTerminal() {}
  override async readTerminal() {
    return [] as string[];
  }
  override async rename() {}
}

const LEAD = "structured-agent-session-lead0";

const roles = [
  { name: "writer", agent: "claude", model: "claude-sonnet-5-6", effort: "max", surface: "chat", instructions: "Writes notes." },
  { name: "checker", agent: "codex", model: "gpt-6.3-astra", effort: "max", surface: "chat", instructions: "Checks notes." },
  { name: "drawer", agent: "antigravity", model: "gemini-4-neon", effort: "xhigh", surface: "chat", instructions: "Draws." },
  { name: "careless", agent: "claude", effort: "max", surface: "chat", instructions: "Has an effort but no model." },
  { name: "shell", agent: "claude", model: "claude-sonnet-5-6", effort: "max", surface: "terminal", instructions: "Runs in a terminal." },
];

const teamWith = (changed: typeof roles = roles): Team => {
  const checked = checkTeam({ version: 1, name: "notes", mode: "delegation", lead: { agent: "claude", model: "claude-sonnet-5-6", effort: "max" }, roles: changed });
  if (!checked.ok) throw new Error(checked.errors.join("\n"));
  return checked.team;
};

let fake: FakeOrca;
let store: Store;
let root: string;
/** Receipts Orca holds by request id, for `request-show`. */
let receipts: Map<string, unknown>;

const leadSession = (team: Team = teamWith()): LeadSession => ({
  terminalId: LEAD, workspaceId: "w", path: root, projectId: null, projectName: "proj", source: { kind: "inline" },
  team, language: "en", mode: null, locked: null, roles: [], brief: null, agentSessionId: null,
  createdAt: new Date().toISOString(), endedAt: null,
});

const boot = async () => {
  store = new Store(join(root, ".data"));
  await store.load();
  resetOrchestrationSupport();
  initCollaboration(fake, store, async (session) => ({ team: session.team, source: "the test team" }), "/plugins/ensemble/bin/agent-team");
};

const lead = (command: string, input: unknown = {}) => handleShim({ command, input, terminalId: LEAD, workspaceId: "w", userDataPath: null, cwd: root });
const delegate = (role: string, task = "Write notes/a.txt", more: { keepOpen?: boolean; retryUnconfirmed?: boolean } = {}) =>
  lead("delegate", { tasks: [{ role, task, keepOpen: more.keepOpen }], retryUnconfirmed: more.retryUnconfirmed, title: "Docs" });

const run = () => store.leadRun(LEAD, false)!;
const rows = () => run().owned ?? [];
const task = (id: string) => run().tasks.find((entry) => entry.id === id)!;
const member = (role: string) => run().members.filter((entry) => entry.role === role).at(-1)!;
const starts = () => fake.callsOf("orchestration worker-start");
/** Requests that would stop, close or keep a member: the plugin makes none. */
const endings = () => fake.calls.filter((args) => /^worker-(stop|release|keep-open|abandon)$/.test(args[1] ?? ""));
/** A start whose receipt misses something: the row stays unconfirmed. */
const partial = (...missing: string[]) => (args: string[]) => {
  const receipt: Record<string, unknown> = { ...fake.start(args), state: "failed", failedStage: "turn_not_observed" };
  for (const key of missing) delete receipt[key];
  return receipt;
};
const followUps = () => fake.callsOf("orchestration send").filter((args) => flag(args, "--to")?.startsWith("dispatch:"));
const sweep = () => reconcile(run().id);
/** The member's chat comes to rest, and the plugin hears of it. */
const rested = (agentId: string, state: State = "done") => {
  fake.sessions.get(agentId.replace("structured-agent-session-", ""))!.state = state;
  return onAgentStatus({ terminalId: agentId, state, sessionId: agentId.replace("structured-agent-session-", "") } as never);
};
/** Delegates to a role, lets it hand in, and reads it. */
const handedIn = async (role = "writer", result = "Wrote notes/a.txt", more: { keepOpen?: boolean } = {}) => {
  await delegate(role, "Write notes/a.txt", more);
  fake.handIn(Number(rows().at(-1)!.dispatchId!.slice(4)), result);
  await rested(member(role).agentId);
  return member(role).agentId;
};
/** Orca does the work of the call, and the answer never arrives; `request-show` can give it later. */
const losingTheAnswer = (work: (args: string[]) => unknown) => (args: string[]) => {
  receipts.set(flag(args, "--retry-request")!, work(args));
  throw lost();
};
/** Long enough for a command that nothing holds back to run to its end. */
const meanwhile = () => new Promise((resolve) => setTimeout(resolve, 30));
const answerLater = () => {
  fake.requests = (id) => (receipts.has(id) ? { state: "completed", receipt: receipts.get(id) } : { state: "absent" });
};

beforeEach(async () => {
  vi.restoreAllMocks();
  root = mkdtempSync(join(tmpdir(), "owned-"));
  fake = new FakeOrca();
  receipts = new Map();
  await boot();
  await store.setLead(leadSession());
  fake.sessions.set("lead0", { id: "lead0", handle: LEAD, agent: "claude", state: "done", closed: false });
});

describe("members Orca starts", () => {
  it("starts on the team's model and effort, as the lead, and copies Orca's ids into one row", async () => {
    const reply = await delegate("writer");
    expect(reply.isError).toBe(false);
    expect(reply.text).toContain("writer (claude/claude-sonnet-5-6 · max): started");
    expect(reply.text).toContain("Orca brings each member's report");
    const [start] = starts();
    expect([flag(start!, "--agent"), flag(start!, "--model"), flag(start!, "--effort")]).toEqual(["claude", "claude-sonnet-5-6", "max"]);
    expect([flag(start!, "--from"), flag(start!, "--worktree")]).toEqual(["orca_session_id:lead0", "id:w"]);
    expect(start).toContain("--full");
    expect(start).not.toContain("--keep-open");
    expect(flag(start!, "--retry-request")).toMatch(/^[0-9a-f-]{36}$/);
    const spec = flag(start!, "--spec")!;
    expect(spec).toContain("Write notes/a.txt");
    expect(spec).toContain("worker_done command in Orca's preamble");
    expect(spec).toContain("this chat closes by itself");
    expect(spec).not.toContain("agent-team");
    expect(rows()).toMatchObject([{ stage: "open", runId: "run_w", taskId: "task_1", dispatchId: "ctx_1", agentId: "structured-agent-session-s1", handle: "structworker_1", boardTask: "T1" }]);
    expect(member("writer")).toMatchObject({ agentId: "structured-agent-session-s1", state: "working" });
    expect(task("T1")).toMatchObject({ state: "doing", owner: "structured-agent-session-s1" });
    expect(store.member("structured-agent-session-s1")).toBeUndefined();
    expect(fake.launched).toEqual([]);
  });

  it("reads a hand-in from Orca, and sends the lead no notice of its own", async () => {
    await handedIn("writer", "Wrote notes/a.txt and checked it");
    expect(rows()[0]).toMatchObject({ stage: "done", result: "Wrote notes/a.txt and checked it" });
    expect(member("writer")).toMatchObject({ state: "done", result: "Wrote notes/a.txt and checked it", collected: true });
    expect(task("T1")).toMatchObject({ state: "done", result: "Wrote notes/a.txt and checked it" });
    await sweep();
    expect(fake.sent).toEqual([]);
  });

  it("continues the same chat for more work after Orca closed it", async () => {
    const writer = await handedIn();
    fake.autoRelease();
    const reply = await delegate("writer", "Add a title to notes/a.txt");
    expect(reply.text).toContain("continued in its chat");
    expect(starts()).toHaveLength(1);
    expect(flag(followUps()[0]!, "--to")).toBe("dispatch:ctx_1");
    expect(member("writer")).toMatchObject({ agentId: writer, state: "working" });
    expect(rows().map((row) => [row.dispatchId, row.stage])).toEqual([["ctx_1", "done"], ["ctx_2", "open"]]);
  });

  it("won't close a run while one works; once it may, it names what didn't hand in and closes nobody", async () => {
    await handedIn("writer");
    await delegate("checker", "Check notes/a.txt");
    expect((await lead("close")).text).toContain("checker still work");
    fake.stopped(2);
    await sweep();
    const reply = await lead("close", { closeMembers: true });
    expect(reply.isError).toBe(false);
    expect(reply.text).toContain("checker: stopped without handing in [ctx_2] · Orca: failed");
    expect(reply.text).toContain("closeMembers doesn't apply to members Orca started: each closes by itself after handing in");
    expect([run().status, fake.sessions.get("s1")!.closed, endings()]).toEqual(["closed", false, []]);
  });

  it("asks Orca for nothing when the lead's session ends, and leaves the members as they are", async () => {
    await handedIn("writer");
    await delegate("checker", "Check notes/a.txt");
    await endLead(LEAD, "user");
    expect(run().status).toBe("closed");
    expect([member("writer").state, member("checker").state, endings()]).toEqual(["done", "working", []]);
  });

  it("marks a member that ended its turn without handing in, and gives the lead three ways on", async () => {
    await delegate("writer");
    fake.ends(1);
    await rested(member("writer").agentId);
    expect(rows()[0]).toMatchObject({ stage: "open", silent: true });
    expect((await lead("status")).text).toContain("writer: ended its turn without handing in (or waits for your answer) [ctx_1]");
    const again = (await delegate("writer", "Again")).text;
    for (const way of ["orca orchestration reply --id <msg>", "agent-team send", "orca orchestration worker-stop --dispatch ctx_1"]) expect(again).toContain(way);
    expect([starts().length, followUps().length, rows().length]).toEqual([1, 0, 1]);
    // The coordinator gives up on it with Orca's own command; the role then goes on in the same chat.
    fake.stop(1);
    expect((await delegate("writer", "Again")).text).toContain("continued in its chat");
    expect(rows().map((row) => [row.dispatchId, row.stage])).toEqual([["ctx_1", "stopped"], ["ctx_2", "open"]]);
  });

  it("nudges a member that stopped without handing in, without queueing or adding a task", async () => {
    await delegate("writer");
    fake.ends(1);
    await rested(member("writer").agentId);
    const reply = await lead("send", { agentId: member("writer").agentId, message: "Hand it in" });
    expect(reply.text).toContain("Nudged writer.");
    expect([flag(followUps()[0]!, "--to"), flag(followUps()[0]!, "--delivery"), flag(followUps()[0]!, "--body")]).toEqual(["dispatch:ctx_1", "immediate", "Hand it in"]);
    expect([rows().length, run().tasks.length]).toEqual([1, 1]);
    // It handed in just before the next one: Orca refuses it instead of making it a new task, and its words are passed on.
    fake.shows = (dispatch) => (dispatch.id === "ctx_1" ? { state: "ready", activity: "idle" } : {});
    fake.handIn(1, "done");
    const refusedNudge = await lead("send", { agentId: member("writer").agentId, message: "Hand it in" });
    expect(refusedNudge.text).toContain("Worker ctx_1 is busy or settled.");
    expect([refusedNudge.isError, fake.dispatches.size]).toEqual([true, 1]);
  });

  it("refuses a role whose unconfirmed chat is still open, and says how to stop it", async () => {
    fake.onStart = partial("taskId");
    expect((await delegate("writer")).text).toContain("NOT CONFIRMED");
    fake.onStart = null;
    expect((await delegate("writer", "Again", { retryUnconfirmed: true })).text).toContain("stop it with `orca orchestration worker-stop --dispatch ctx_1`");
    fake.stop(1);
    expect((await delegate("writer", "Again", { retryUnconfirmed: true })).text).toContain("started");
    fake.onStart = partial("dispatchId");
    await delegate("checker", "Check notes/a.txt");
    fake.onStart = null;
    expect((await delegate("checker", "Check notes/a.txt", { retryUnconfirmed: true })).text).toContain("close it in Orca's window");
    expect([starts().length, endings()]).toEqual([3, []]);
  });

  it("doesn't double a member whose chat Orca never named while its dispatch is open", async () => {
    fake.onStart = partial("effects");
    expect((await delegate("writer")).text).toContain("NOT CONFIRMED");
    fake.onStart = null;
    expect((await delegate("writer", "Again", { retryUnconfirmed: true })).text).toContain("stop it with `orca orchestration worker-stop --dispatch ctx_1`");
    expect([starts().length, fake.dispatches.size]).toEqual([1, 1]);
    fake.stop(1);
    expect((await delegate("writer", "Again", { retryUnconfirmed: true })).text).toContain("Orca never named its chat");
    expect([starts().length, followUps().length, endings()]).toEqual([2, 0, []]);
  });

  it("says a follow-up isn't kept, and gives Orca's command for it", async () => {
    await handedIn("writer", "one", { keepOpen: true });
    expect(starts()[0]).toContain("--keep-open");
    expect(flag(starts()[0]!, "--spec")).toContain("kept open after you hand in");
    fake.autoRelease();
    expect(fake.sessions.get("s1")!.closed).toBe(false);
    const reply = await delegate("writer", "two", { keepOpen: true });
    expect(reply.text).toContain("Not kept this time. To keep it: `orca orchestration worker-keep-open --dispatch ctx_2`");
    expect(flag(followUps()[0]!, "--body")).toContain("this chat closes by itself");
    expect(endings()).toEqual([]);
    // A member that replaces it is a new start, which can ask.
    fake.handIn(2, "two");
    await sweep();
    fake.onFollowUp = () => {
      throw refused("this worker cannot be restarted", "worker_not_restartable");
    };
    expect((await delegate("writer", "three", { keepOpen: true })).text).toContain("can't be continued");
    expect(starts()[1]).toContain("--keep-open");
  });

  it("answers a member's agent-team report with where to hand in, and records nothing", async () => {
    await delegate("writer");
    const reply = await handleShim({ command: "report", input: { result: "done" }, terminalId: "structworker_1", sessionId: "s1", workspaceId: "w", userDataPath: null, cwd: root, protocol: 2 } as never);
    expect(reply.text).toContain("worker_done");
    expect(reply.isError).toBe(true);
    expect(member("writer")).toMatchObject({ state: "working", result: null });
  });

  it("gives antigravity the effort inside the model id only when Orca refuses --effort", async () => {
    const reply = await delegate("drawer", "Draw a box");
    expect(reply.text).toContain("started");
    expect(starts().map((args) => [flag(args, "--model"), flag(args, "--effort")])).toEqual([["gemini-4-neon", "xhigh"], ["gemini-4-neon-xhigh", undefined]]);
    expect(flag(starts()[0]!, "--retry-request")).not.toBe(flag(starts()[1]!, "--retry-request"));
    expect(rows()[0]!.request).toBe(flag(starts()[1]!, "--retry-request"));
    expect(reply.text).not.toContain("not the team's");
  });

  it("sends a long task through a private file that is gone afterwards", async () => {
    await delegate("writer", `Write notes/a.txt ${"x".repeat(9000)}`);
    const [file] = fake.files;
    expect(file!.text).toContain("x".repeat(9000));
    expect(file!.mode).toBe(0o600);
    expect(existsSync(file!.path)).toBe(false);
  });

  it("leaves a terminal role to the upstream way", async () => {
    await delegate("shell");
    expect(starts()).toEqual([]);
    expect(fake.launched).toHaveLength(1);
    expect(rows()).toEqual([]);
  });
});

describe("the second review's blocking findings", () => {
  it.each([
    ["lost", (deliver: (args: string[]) => unknown) => losingTheAnswer(deliver)],
    ["empty", (deliver: (args: string[]) => unknown) => (args: string[]) => (receipts.set(flag(args, "--retry-request")!, deliver(args)), {})],
  ])("review 1: a follow-up with a %s receipt never lets its hand-in overwrite the task before it", async (_name, answer) => {
    await handedIn("writer", "first result");
    fake.onFollowUp = answer((args) => fake.message(args));
    const reply = await delegate("writer", "Add a title");
    expect(reply.text).toContain("NOT CONFIRMED");
    fake.handIn(2, "second result");
    await sweep();
    expect(task("T1")).toMatchObject({ state: "done", result: "first result" });
    expect(task("T2")).toMatchObject({ state: "doing", result: "" });
    answerLater();
    await lead("status");
    expect(task("T1")).toMatchObject({ result: "first result" });
    expect(task("T2")).toMatchObject({ state: "done", result: "second result" });
  });

  it("review 1: a hand-in during the first read of a follow-up goes to its own task", async () => {
    await handedIn("writer", "first result");
    fake.shows = (dispatch) => {
      if (dispatch.id === "ctx_2" && dispatch.state === "ready") fake.handIn(2, "second result");
      return {};
    };
    await delegate("writer", "Add a title");
    await sweep();
    await sweep();
    expect([task("T1").result, task("T2").result]).toEqual(["first result", "second result"]);
  });

  it("review 2: the same words a second time are a second report, on its own task", async () => {
    await handedIn("writer", "did it");
    await delegate("writer", "Do it again");
    fake.handIn(2, "did it");
    await sweep();
    expect([task("T1").result, task("T2")]).toMatchObject(["did it", { state: "done", result: "did it" }]);
  });

  it("review 3: work Orca got outside the plugin doesn't fill this task", async () => {
    await delegate("writer");
    fake.handIn(1, "mine");
    fake.message(["orchestration", "send", "--to", "dispatch:ctx_1", "--body", "outside work"]);
    fake.handIn(2, "theirs");
    await sweep();
    expect(rows()).toMatchObject([{ dispatchId: "ctx_1", stage: "done", result: "mine" }]);
  });

  it("review 3: a chat Orca handed on to outside work gets no more from here: delegate starts a new member", async () => {
    await handedIn("writer", "mine");
    fake.message(["orchestration", "send", "--to", "dispatch:ctx_1", "--body", "outside work"]);
    const sent = await lead("send", { agentId: member("writer").agentId, message: "Add a title" });
    expect(sent.text).toContain("not sent: its chat is doing work Orca got outside the plugin");
    expect(sent.text).toContain("Use delegate");
    const reply = await delegate("writer", "Add a title");
    expect(reply.text).toContain("can't be continued (its chat is doing work Orca got outside the plugin)");
    expect([followUps().length, starts().length]).toEqual([0, 2]);
  });

  it("review 3: a receipt that repeats another task's id is not taken", async () => {
    await handedIn("writer", "first result");
    fake.onFollowUp = () => ({ state: "ready", delivery: "follow_up", runId: "run_w", taskId: "task_1", dispatchId: "ctx_9", effects: [{ kind: "terminal", role: "agent", action: "reused", id: "structworker_1" }] });
    const reply = await delegate("writer", "Add a title");
    expect(reply.text).toContain("repeats another task's ids");
    await sweep();
    expect([rows()[1]!.stage, rows()[1]!.taskId, rows()[1]!.dispatchId]).toEqual(["unconfirmed", undefined, undefined]);
    expect(task("T2").result).toBe("");
  });

  it("review 4: a task without a usable report is read again, never dropped or taken as a blank success", async () => {
    await delegate("writer");
    fake.handIn(1, "all good");
    const dispatch = fake.dispatches.get("ctx_1")!;
    const good = dispatch.result;
    for (const unusable of [null, "{\"provenance\":", "42", JSON.stringify({ provenance: "worker_report" }), JSON.stringify({ provenance: "worker_report", outcome: "succeeded" })]) {
      dispatch.result = unusable;
      await sweep();
      expect(rows()[0]).toMatchObject({ stage: "stopped", note: "Orca: succeeded" });
      expect(task("T1")).toMatchObject({ state: "dropped", result: "(stopped without handing in)" });
    }
    dispatch.result = good;
    fake.down.add("orchestration task-list");
    await sweep();
    expect(rows()[0]!.stage).toBe("stopped");
    fake.down.clear();
    await sweep();
    expect(task("T1")).toMatchObject({ state: "done", result: "all good" });
    expect(rows()[0]!.note).toBeUndefined();
  });

  it("review 5: waiting, or resting without a hand-in, is never success however long; stopping is named", async () => {
    await delegate("writer");
    const writer = member("writer").agentId;
    fake.shows = () => ({ waitingOnHuman: true });
    await rested(writer, "waiting");
    const clock = vi.spyOn(Date, "now").mockReturnValue(new Date().getTime() + 3_600_000);
    await sweep();
    fake.shows = () => ({});
    await rested(writer, "done");
    await sweep();
    expect([rows()[0]!.stage, member("writer").state, task("T1").state]).toEqual(["open", "working", "doing"]);
    clock.mockRestore();
    fake.stopped(1);
    await sweep();
    expect(rows()[0]!.stage).toBe("stopped");
    expect(member("writer").state).toBe("failed");
    expect(task("T1")).toMatchObject({ state: "dropped", result: "(stopped without handing in)" });
    expect((await lead("status")).text).toContain("writer: stopped without handing in");
  });

  it("review 6: once the chat is gone, retryUnconfirmed starts a new member", async () => {
    fake.onStart = losingTheAnswer((args) => fake.start(args));
    await delegate("writer");
    fake.onStart = null;
    expect((await delegate("writer")).text).toContain("retryUnconfirmed");
    fake.sessions.get("s1")!.closed = true;
    // With no chat id in the row there is nothing to look at: the lead's flag is what says to go on.
    expect((await delegate("writer", "Again", { retryUnconfirmed: true })).text).toContain("started");
    expect(rows().map((row) => row.stage)).toEqual(["abandoned", "open"]);
    expect(task("T1").state).toBe("dropped");
  });

  it("review 6: a task Orca settled with no hand-in doesn't hold its role for good", async () => {
    await delegate("writer");
    // The coordinator marked it done by hand: settled, with no worker_done on it.
    Object.assign(fake.dispatches.get("ctx_1")!, { state: "succeeded", result: JSON.stringify({ provenance: "coordinator" }) });
    await rested(member("writer").agentId);
    expect(rows()[0]).toMatchObject({ stage: "stopped", note: "Orca: succeeded" });
    expect((await delegate("writer", "Again")).text).toContain("continued in its chat");
  });

  it("review 7: closing can't slip in between a delegation's first write and its start", async () => {
    await handedIn("writer");
    const mutate = store.mutate.bind(store);
    let release!: () => void;
    const gate = new Promise<void>((resolve) => { release = resolve; });
    const spy = vi.spyOn(store, "mutate").mockImplementationOnce(async (id, change) => (await gate, mutate(id, change)));
    const sending = delegate("checker", "Check notes/a.txt");
    await vi.waitFor(() => expect(spy).toHaveBeenCalled());
    const closing = lead("close");
    await meanwhile();
    release();
    const [, closed] = await Promise.all([sending, closing]);
    expect(closed.text).toContain("still work");
    expect(run().status).toBe("active");
    expect(task("T2")).toMatchObject({ state: "doing", owner: "structured-agent-session-s2" });
  });

  it("review 7: two first delegations at once make one run", async () => {
    await Promise.all([delegate("writer"), delegate("checker", "Check notes/a.txt")]);
    expect(store.allRuns()).toHaveLength(1);
    expect(run().tasks.map((entry) => entry.state)).toEqual(["doing", "doing"]);
  });

  it("review 7: a session ending during a start waits for it, so the work has somewhere to hand in", async () => {
    const held = fake.hold("orchestration worker-start");
    const sending = delegate("writer");
    await held.reached;
    const ending = endLead(LEAD, "user");
    held.release();
    await Promise.all([sending, ending]);
    expect(rows()).toMatchObject([{ stage: "open", dispatchId: "ctx_1" }]);
    expect(run().status).toBe("closed");
    expect(endings()).toEqual([]);
  });

  it("review 8: a reload after Orca started the member, before that was written, keeps the member", async () => {
    fake.onStart = (args) => {
      receipts.set(flag(args, "--retry-request")!, fake.start(args));
      return new Promise(() => undefined);
    };
    void delegate("writer");
    await vi.waitFor(() => expect(receipts.size).toBe(1));
    await boot();
    fake.onStart = null;
    await sweep();
    expect(rows()).toMatchObject([{ stage: "unconfirmed", task: "Write notes/a.txt" }]);
    answerLater();
    await lead("status");
    expect(rows()).toMatchObject([{ stage: "open", dispatchId: "ctx_1", agentId: "structured-agent-session-s1" }]);
    expect(member("writer").state).toBe("working");
    fake.handIn(1, "after the reload");
    await sweep();
    expect(task("T1")).toMatchObject({ state: "done", result: "after the reload" });
  });

  it("review 9: a lost start is never followed by a second member, by either launch path", async () => {
    fake.onStart = losingTheAnswer((args) => fake.start(args));
    await delegate("writer");
    fake.onStart = null;
    // Even if Orca now looks too old to close workers: the role stays on the path it was started on.
    fake.help = "";
    resetOrchestrationSupport();
    expect((await delegate("writer")).text).toContain("never confirmed");
    expect([starts().length, fake.launched.length]).toEqual([1, 0]);
  });

  it("review 11: an effort without a model is refused, and a batch with nothing started fails", async () => {
    const reply = await delegate("careless");
    expect(reply.text).toContain("an effort but no model");
    expect(reply.isError).toBe(true);
    // Nothing went out, so the lead isn't told to wait for a report.
    expect(reply.text).not.toContain("End your turn now");
    expect([starts().length, fake.launched.length]).toEqual([0, 0]);
  });

  it("review 11: a changed model starts a new member instead of silently reusing the old one", async () => {
    const writer = await handedIn("writer");
    await store.setLead(leadSession(teamWith(roles.map((role) => (role.name === "writer" ? { ...role, model: "claude-opus-5-6", effort: "high" } : role)))));
    expect((await lead("send", { agentId: writer, message: "More" })).text).toContain("use delegate");
    await delegate("writer", "More");
    expect(followUps()).toEqual([]);
    expect([flag(starts()[1]!, "--model"), flag(starts()[1]!, "--effort")]).toEqual(["claude-opus-5-6", "high"]);
  });

  it("review 11: says what Orca really runs, once, and a refusal starts nothing else", async () => {
    fake.shows = (dispatch) => (dispatch.id === "ctx_1" ? { settings: { configured: dispatch.configured, runtime: { model: "claude-sonnet-5-6", effort: "high" } } } : {});
    await delegate("writer");
    await sweep();
    fake.onStart = () => {
      throw refused("No such model.");
    };
    const reply = await delegate("checker", "Check notes/a.txt");
    expect(reply.isError).toBe(true);
    expect(reply.text).toContain("invalid_argument: No such model.");
    expect(reply.text).toContain("writer: it runs claude-sonnet-5-6 · high, not the team's claude-sonnet-5-6 · max");
    expect([starts().length, fake.launched.length, rows().length, run().tasks.length]).toEqual([2, 0, 1, 1]);
    expect((await lead("wait")).text.match(/it runs claude-sonnet-5-6 · high/g)).toHaveLength(1);
    // Status goes on showing it.
    expect((await lead("status")).text).toContain("writer: working [ctx_1] · it runs claude-sonnet-5-6 · high");
  });
});

describe("the third review's blocking findings", () => {
  it("third review 1: a working member is sent nothing, so no message can become a task the plugin doesn't know", async () => {
    await delegate("writer");
    const reply = await lead("send", { agentId: member("writer").agentId, message: "Also check the spelling" });
    expect(reply.isError).toBe(true);
    expect(reply.text).toContain("writer is still working: end your turn and send it once it has handed in.");
    expect([followUps().length, rows().length, run().tasks.length]).toEqual([0, 1, 1]);
  });

  it("third review 4: a failed hand-in whose result is missing once is still taken", async () => {
    await delegate("writer");
    fake.handIn(1, "it broke", "failed");
    const dispatch = fake.dispatches.get("ctx_1")!;
    const report = dispatch.result;
    dispatch.result = null;
    await rested(member("writer").agentId);
    expect(rows()[0]).toMatchObject({ stage: "stopped", note: "Orca: failed" });
    dispatch.result = report;
    await lead("status");
    expect(rows()[0]).toMatchObject({ stage: "failed", result: "it broke" });
    expect(task("T1")).toMatchObject({ result: "it broke" });
  });

  it("third review 5: a start never confirmed keeps the run unfinished, and wait names it", async () => {
    await handedIn("writer");
    fake.onStart = losingTheAnswer((args) => fake.start(args));
    await delegate("checker", "Check notes/a.txt");
    const reply = await lead("wait");
    expect(reply.text).not.toContain("Every member has finished");
    expect(reply.text).toContain("Not finished: see the members Orca started below");
    expect(reply.text).toContain("checker: not confirmed");
    expect(runFinished(run())).toBe(false);
  });

  it("third review 7: the model is checked when a lost start is found again", async () => {
    fake.onStart = losingTheAnswer((args) => fake.start(args));
    await delegate("writer");
    fake.onStart = null;
    fake.shows = (dispatch) => ({ settings: { configured: dispatch.configured, runtime: { model: "claude-sonnet-5-6", effort: "high" } } });
    answerLater();
    expect((await lead("status")).text).toContain("it runs claude-sonnet-5-6 · high, not the team's claude-sonnet-5-6 · max");
    expect((await lead("wait")).text).toContain("writer: it runs claude-sonnet-5-6 · high");
  });

  it("third review 2, 3 and 6: delegate, send, close and the session's end ask Orca to stop, release or keep nothing", async () => {
    await handedIn("writer", "one", { keepOpen: true });
    await delegate("writer", "two", { keepOpen: true });
    fake.handIn(2, "two");
    await sweep();
    await lead("send", { agentId: member("writer").agentId, message: "three" });
    await delegate("checker", "Check notes/a.txt");
    fake.ends(4);
    await rested(member("checker").agentId);
    await lead("send", { agentId: member("checker").agentId, message: "Hand it in" });
    await delegate("checker", "Again", { retryUnconfirmed: true });
    fake.handIn(3, "three");
    fake.ends(4);
    fake.onStart = losingTheAnswer((args) => fake.start(args));
    await delegate("drawer", "Draw a box");
    await delegate("drawer", "Draw a box", { retryUnconfirmed: true });
    expect((await lead("close", { closeMembers: true })).isError).toBe(false);
    await endLead(LEAD, "user");
    expect([run().status, followUps().length]).toEqual(["closed", 3]);
    expect(endings()).toEqual([]);
  });
});

describe("the fourth review's findings", () => {
  /** A first start Orca has taken and not acted on yet, then the plugin reloads or the connection drops. */
  const cutStart = async (how: "reload" | "disconnect") => {
    let land!: () => void;
    let reached!: () => void;
    const arrived = new Promise<void>((resolve) => { reached = resolve; });
    fake.onStart = (args) => {
      land = () => { receipts.set(flag(args, "--retry-request")!, fake.start(args)); };
      fake.onStart = null;
      reached();
      if (how === "disconnect") throw lost();
      return new Promise(() => {}); // the old plugin never hears back
    };
    const first = delegate("writer");
    await arrived;
    if (how === "reload") await boot();
    else await first;
    return () => land();
  };
  const again = () => delegate("writer", "Again", { retryUnconfirmed: true });

  for (const how of ["reload", "disconnect"] as const) {
    for (const cannot of ["pending", "a query error"]) {
      it(`fourth review 1 (${how}, ${cannot}): starts nobody, and the row takes the request once it lands`, async () => {
        const land = await cutStart(how);
        if (cannot === "pending") fake.requests = () => ({ state: "pending" });
        else fake.down.add("orchestration request-show");
        const reply = await again();
        for (const part of ["may still be working on the last request", "could start two members", "Delegate again in a while", "under another role name"]) expect(reply.text).toContain(part);
        expect([starts().length, rows().map((row) => row.stage)]).toEqual([1, ["unconfirmed"]]);
        fake.down.clear();
        answerLater();
        land();
        await lead("status");
        expect(rows()).toMatchObject([{ stage: "open", dispatchId: "ctx_1" }]);
        fake.handIn(1, "First");
        await sweep();
        expect([rows()[0]!.result, starts().length]).toEqual(["First", 1]);
      });
    }

    it(`fourth review 1 (${how}, completed): a request answered by the second look is taken, not given again`, async () => {
      const land = await cutStart(how);
      let asked = 0;
      fake.requests = (id) => (++asked === 1 || !receipts.has(id) ? { state: "pending" } : { state: "completed", receipt: receipts.get(id) });
      land();
      expect((await again()).text).toContain("still on its last task");
      expect([asked, starts().length, fake.dispatches.size]).toEqual([2, 1, 1]);
      expect(rows()).toMatchObject([{ stage: "open", dispatchId: "ctx_1" }]);
      fake.handIn(1, "First");
      await sweep();
      expect(rows()[0]!.result).toBe("First");
    });

    it(`fourth review 1 (${how}, absent): Orca holds nothing for it, so the work is given again`, async () => {
      await cutStart(how);
      expect((await again()).text).toContain("started");
      expect([starts().length, rows().map((row) => row.stage)]).toEqual([2, ["abandoned", "open"]]);
    });
  }

  it("fourth review 2: a dispatch Orca loses while its chat works is not over, and delegate and send say what to do", async () => {
    await delegate("writer");
    fake.dispatches.delete("ctx_1");
    await sweep();
    expect(rows()[0]).toMatchObject({ stage: "open", note: "Orca no longer knows this dispatch" });
    expect(runFinished(run())).toBe(false);
    expect((await lead("wait")).text).not.toContain("Every member has finished");
    for (const reply of [await delegate("writer", "Again"), await lead("send", { role: "writer", message: "Again" })]) expect(reply.text).toContain("close it in Orca's window");
    expect([starts().length, followUps().length]).toEqual([1, 0]);
  });

  for (const [how, leave] of [["at rest", () => { fake.sessions.get("s1")!.state = "done"; }], ["closed", () => { fake.sessions.get("s1")!.closed = true; }]] as const) {
    it(`fourth review 2: with its chat ${how}, a lost dispatch ends the row and the role starts anew`, async () => {
      await delegate("writer");
      fake.dispatches.delete("ctx_1");
      leave();
      await sweep();
      expect(rows()[0]!.stage).toBe("lost");
      expect((await delegate("writer", "Again")).text).toContain("started");
      expect(starts()).toHaveLength(2);
    });
  }

  it("fourth review 2: a chat Orca can't say anything of counts as working", async () => {
    await delegate("writer");
    fake.dispatches.delete("ctx_1");
    fake.down.add("agent list");
    await sweep();
    expect(rows()[0]).toMatchObject({ stage: "open", note: "Orca no longer knows this dispatch" });
  });

  it("fourth review 2: with no chat id there is no telling it stopped, so the row stays", async () => {
    fake.onStart = partial("effects");
    await delegate("writer");
    fake.onStart = null;
    fake.dispatches.delete("ctx_1");
    await sweep();
    expect(rows()[0]).toMatchObject({ stage: "unconfirmed", note: "Orca no longer knows this dispatch" });
  });

  it("fourth review 2: one lost look is forgotten once Orca finds the dispatch again", async () => {
    await delegate("writer");
    const dispatch = fake.dispatches.get("ctx_1")!;
    fake.dispatches.delete("ctx_1");
    await sweep();
    fake.dispatches.set("ctx_1", dispatch);
    await sweep();
    expect([rows()[0]!.stage, rows()[0]!.note]).toEqual(["open", undefined]);
    fake.handIn(1, "Done");
    await sweep();
    expect(rows()[0]!.result).toBe("Done");
  });

  it("fourth review 3: a chat Orca moved the work to, without naming it, still holds the role", async () => {
    await handedIn();
    fake.autoRelease();
    fake.onFollowUp = () => {
      const moved = fake.start(["--agent", "claude", "--spec", "two"]) as { effects: { sessionId?: string }[] };
      delete moved.effects[0]!.sessionId;
      return { ...moved, delivery: "started_fresh" };
    };
    expect((await delegate("writer", "two")).text).toContain("NOT CONFIRMED");
    expect((await delegate("writer", "two", { retryUnconfirmed: true })).text).toContain("stop it with `orca orchestration worker-stop --dispatch ctx_2`");
    expect([starts().length, fake.dispatches.size]).toEqual([1, 2]);
    fake.onFollowUp = null;
    fake.stop(2);
    await delegate("writer", "two", { retryUnconfirmed: true });
    fake.handIn(3, "Two");
    await sweep();
    expect([rows().at(-1)!.result, fake.dispatches.size]).toEqual(["Two", 3]);
  });

  it("fourth review 4: a follow-up Orca keeps refusing says to use another role name", async () => {
    await handedIn();
    fake.onFollowUp = () => {
      throw refused("cannot verify this worker", "worker_unverifiable");
    };
    expect((await delegate("writer", "two")).text).toContain("delegate under another role name");
    expect([starts().length, rows().length]).toEqual([1, 1]);
  });
});

describe("the fifth review's finding: lost is not the end", () => {
  const gone = "Orca no longer knows this dispatch";
  /** Orca says once that it knows no such dispatch, while the member's chat is at rest: it asked and ended its turn. */
  const missed = async (n: number) => {
    const agentId = member("writer").agentId;
    const dispatch = fake.dispatches.get(`ctx_${n}`)!;
    fake.ends(n);
    fake.dispatches.delete(`ctx_${n}`);
    await rested(agentId);
    fake.dispatches.set(`ctx_${n}`, dispatch);
    expect(rows().at(-1)!.stage).toBe("lost");
    return agentId;
  };

  for (const turn of ["first task", "rework"] as const) {
    for (const heard of ["its own status", "the lead's next command"] as const) {
      it(`fifth review (${turn}, seen again on ${heard}): one false miss while a member waits for its answer loses nothing`, async () => {
        if (turn === "rework") {
          await handedIn();
          fake.autoRelease();
        }
        await delegate("writer", "two");
        const n = fake.dispatches.size;
        const agentId = await missed(n);
        // Answered, it goes on.
        if (heard === "its own status") {
          await rested(agentId, "working");
          expect([rows().at(-1)!.stage, member("writer").state]).toEqual(["open", "working"]);
        } else fake.sessions.get("s1")!.state = "working";
        expect((await lead("wait")).text).not.toContain("Every member has finished");
        expect([rows().at(-1)!.stage, rows().at(-1)!.note, runFinished(run())]).toEqual(["open", undefined, false]);
        for (const reply of [await delegate("writer", "two"), await lead("send", { role: "writer", message: "more" })]) expect(reply.isError).toBe(true);
        expect([starts().length, followUps().length, fake.dispatches.size]).toEqual([1, turn === "rework" ? 1 : 0, n]);
        fake.handIn(n, "Answered");
        await sweep();
        expect([rows().at(-1)!.stage, rows().at(-1)!.result]).toEqual(["done", "Answered"]);
      });
    }
  }

  it("fifth review: a permission prompt from a lost row's member shows as one", async () => {
    await delegate("writer");
    await rested(await missed(1), "blocked");
    expect([rows()[0]!.stage, member("writer").state]).toEqual(["open", "attention"]);
  });

  it("fifth review: at work again while Orca still knows nothing of it, the row is open and says so", async () => {
    await delegate("writer");
    fake.ends(1);
    await sweep();
    const agentId = member("writer").agentId;
    fake.dispatches.delete("ctx_1");
    await sweep();
    expect([rows()[0]!.stage, rows()[0]!.silent]).toEqual(["lost", true]);
    await rested(agentId, "working");
    expect([rows()[0]!.stage, rows()[0]!.note, rows()[0]!.silent, runFinished(run())]).toEqual(["open", gone, undefined, false]);
    expect((await lead("close")).text).toContain("writer still work");
    for (const reply of [await delegate("writer", "Again"), await lead("send", { role: "writer", message: "Again" })]) expect(reply.text).toContain("close it in Orca's window");
    expect([starts().length, followUps().length]).toEqual([1, 0]);
  });

  it("fifth review: with its chat closed the row stays lost, is not written again, and the role starts anew", async () => {
    await delegate("writer");
    fake.dispatches.delete("ctx_1");
    fake.sessions.get("s1")!.closed = true;
    await sweep();
    await sweep();
    const saves = vi.spyOn(store as unknown as { save: (id: string) => Promise<void> }, "save");
    for (let i = 0; i < 3; i++) await sweep();
    expect([rows()[0]!.stage, saves.mock.calls.length]).toEqual(["lost", 0]);
    expect((await delegate("writer", "Again")).text).toContain("started");
    expect(starts()).toHaveLength(2);
  });

  it("fifth review: Orca knowing nothing for a while, as after its restart, loses none of three members", async () => {
    for (const role of ["writer", "checker", "drawer"]) await delegate(role);
    const asked = starts().length;
    fake.ends(1);
    fake.ends(2);
    const known = new Map(fake.dispatches);
    fake.dispatches.clear();
    await sweep();
    expect(rows().map((row) => [row.stage, row.note])).toEqual([["lost", undefined], ["lost", undefined], ["open", gone]]);
    fake.dispatches = known;
    await lead("status");
    expect(rows().map((row) => [row.stage, row.note])).toEqual([["open", undefined], ["open", undefined], ["open", undefined]]);
    for (const n of [1, 2, 3]) fake.handIn(n, `Result ${n}`);
    await sweep();
    expect([rows().map((row) => row.result), starts().length]).toEqual([["Result 1", "Result 2", "Result 3"], asked]);
  });
});

describe("the second review's smaller findings", () => {
  it("review fix: a text left behind by a crash is removed, one in use is not", async () => {
    const dir = mkdtempSync(join(tmpdir(), "owned-sweep-"));
    const [old, fresh, other] = ["ensemble-text-old", "ensemble-text-new", "someone-else"].map((name) => join(dir, name));
    for (const path of [old!, fresh!, other!]) mkdirSync(path);
    const past = new Date(Date.now() - 2 * 3_600_000);
    utimesSync(old!, past, past);
    utimesSync(other!, past, past);
    await sweepTexts(dir);
    expect([old!, fresh!, other!].map((path) => existsSync(path))).toEqual([false, true, true]);
  });
});
