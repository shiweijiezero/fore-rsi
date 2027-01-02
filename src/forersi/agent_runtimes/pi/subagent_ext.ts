// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright contributors to the ForeRSI project

/**
 * Self-contained ForeRSI native subagent extension for Pi (`-e subagent_ext.ts`).
 *
 * Spawns isolated `pi -p --mode json` child processes for single, parallel, or chained subtasks,
 * persists child transcripts into `FORERSI_PI_SUBAGENT_SESSION_DIR` for unified ForeRSI billing,
 * enforces `FORERSI_MAX_SUBAGENTS` and `FORERSI_SUBAGENT_READ_ONLY`, streams live progress, and
 * kills entire child process trees immediately on `AbortSignal` or parent `session_shutdown`.
 */

import { type ChildProcess, spawn } from "node:child_process";
import { randomUUID } from "node:crypto";
import * as fs from "node:fs";
import * as os from "node:os";
import * as path from "node:path";
import type { AgentToolResult, ThinkingLevel } from "@earendil-works/pi-agent-core";
import type { Message } from "@earendil-works/pi-ai";
import {
  DEFAULT_MAX_BYTES,
  DEFAULT_MAX_LINES,
  type ExtensionAPI,
  type JsonAgentSessionEvent,
  truncateHead,
} from "@earendil-works/pi-coding-agent";
import { Text } from "@earendil-works/pi-tui";
import { Type } from "typebox";

const DEFAULT_MAX_SUBAGENTS = 10;
const PER_TASK_OUTPUT_CAP = 50 * 1024;
const TRUNCATION_NOTICE_RESERVE = 256;
const READ_ONLY_TOOLS = "read,grep,find,ls";
const EXCLUDED_CHILD_TOOLS = [
  "ask_question",
  "ask_user",
  "ask_user_question",
  "question",
  "questionnaire",
  "request_user_input",
  "enter_plan_mode",
  "exit_plan_mode",
  "subagent",
].join(",");
const VALID_THINKING_LEVELS = new Set<string>([
  "off",
  "minimal",
  "low",
  "medium",
  "high",
  "xhigh",
  "max",
]);

interface UsageStats {
  input: number;
  output: number;
  cacheRead: number;
  cacheWrite: number;
  cost: number;
  contextTokens: number;
  turns: number;
}

type ChildStatus = "pending" | "running" | "completed" | "failed" | "aborted";

interface SubagentItemInput {
  task: string;
  label?: string;
  model?: string;
  thinking?: string;
  effort?: string;
  cwd?: string;
  read_only?: boolean;
  system_prompt?: string;
}

interface SingleResult {
  label: string;
  task: string;
  status: ChildStatus;
  exitCode: number | null;
  messages: Message[];
  stderr: string;
  usage: UsageStats;
  model?: string;
  stopReason?: string;
  errorMessage?: string;
  terminationSignal?: NodeJS.Signals;
  sessionFile?: string;
  step?: number;
}

interface SubagentDetails {
  mode: "single" | "parallel" | "chain";
  results: SingleResult[];
  isError: boolean;
}

interface DispatchDefaults {
  model?: string;
  thinkingLevel?: ThinkingLevel;
  defaultCwd: string;
  forceReadOnly: boolean;
  sessionDir?: string;
}

interface ProcessOutcome {
  code: number | null;
  signal: NodeJS.Signals | null;
  spawnError?: Error;
}

type OnUpdateCallback = (partial: AgentToolResult<SubagentDetails>) => void;

function readMaxSubagents(): number {
  const raw = process.env.FORERSI_MAX_SUBAGENTS?.trim();
  if (!raw) return DEFAULT_MAX_SUBAGENTS;
  const parsed = Number.parseInt(raw, 10);
  if (!Number.isFinite(parsed)) return DEFAULT_MAX_SUBAGENTS;
  return Math.max(0, parsed);
}

function emptyUsage(): UsageStats {
  return { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, cost: 0, contextTokens: 0, turns: 0 };
}

function formatTokens(count: number): string {
  if (count < 1000) return count.toString();
  if (count < 10000) return `${(count / 1000).toFixed(1)}k`;
  if (count < 1000000) return `${Math.round(count / 1000)}k`;
  return `${(count / 1000000).toFixed(1)}M`;
}

function formatUsageStats(usage: UsageStats, model?: string): string {
  const parts: string[] = [];
  if (usage.turns) parts.push(`${usage.turns} turn${usage.turns > 1 ? "s" : ""}`);
  if (usage.input) parts.push(`in:${formatTokens(usage.input)}`);
  if (usage.output) parts.push(`out:${formatTokens(usage.output)}`);
  if (usage.cacheRead) parts.push(`cache:${formatTokens(usage.cacheRead)}`);
  if (usage.cost) parts.push(`$${usage.cost.toFixed(4)}`);
  if (model) parts.push(model);
  return parts.join(" ");
}

function getFinalOutput(messages: Message[]): string {
  for (let i = messages.length - 1; i >= 0; i--) {
    const msg = messages[i];
    if (msg.role === "assistant" && Array.isArray(msg.content)) {
      const chunks: string[] = [];
      for (const part of msg.content) {
        if (part && part.type === "text" && typeof part.text === "string" && part.text.trim()) {
          chunks.push(part.text);
        }
      }
      if (chunks.length > 0) return chunks.join("\n");
    }
  }
  return "";
}

function isFailedResult(result: SingleResult): boolean {
  return result.status === "failed" || result.status === "aborted";
}

function getFailureEvidence(result: SingleResult): string {
  const evidence: string[] = [];
  const seen = new Set<string>();
  const add = (label: string, value: string | undefined) => {
    const text = value?.trim();
    if (!text || seen.has(text)) return;
    seen.add(text);
    evidence.push(`${label}: ${text}`);
  };
  add("Error", result.errorMessage);
  add("Signal", result.terminationSignal);
  add("stderr", result.stderr);
  add("Assistant output", getFinalOutput(result.messages));
  return evidence.join("\n\n") || "(no output)";
}

function getResultOutput(result: SingleResult): string {
  return isFailedResult(result) ? getFailureEvidence(result) : getFinalOutput(result.messages) || "(no output)";
}

function truncateParallelOutput(output: string): string {
  const byteLength = Buffer.byteLength(output, "utf8");
  if (byteLength <= PER_TASK_OUTPUT_CAP) return output;
  let truncated = output.slice(0, PER_TASK_OUTPUT_CAP);
  while (Buffer.byteLength(truncated, "utf8") > PER_TASK_OUTPUT_CAP) {
    truncated = truncated.slice(0, -1);
  }
  const omitted = byteLength - Buffer.byteLength(truncated, "utf8");
  return `${truncated}\n\n[Output truncated: ${omitted} bytes omitted.]`;
}

function truncateModelOutput(output: string): string {
  const initial = truncateHead(output);
  if (!initial.truncated) return output;
  const body = truncateHead(output, {
    maxLines: DEFAULT_MAX_LINES - 2,
    maxBytes: DEFAULT_MAX_BYTES - TRUNCATION_NOTICE_RESERVE,
  });
  const omittedBytes = initial.totalBytes - body.outputBytes;
  const notice = `[Output truncated: ${omittedBytes} bytes omitted.]`;
  return body.content ? `${body.content}\n\n${notice}` : notice;
}

function getPiInvocation(args: string[]): { command: string; args: string[] } {
  const currentScript = process.argv[1];
  const isBunVirtualScript =
    currentScript !== undefined &&
    (currentScript.startsWith("/$bunfs/root/") || /^[A-Za-z]:[\\/]~BUN[\\/]root[\\/]/.test(currentScript));
  if (currentScript && !isBunVirtualScript && fs.existsSync(currentScript)) {
    return { command: process.execPath, args: [currentScript, ...args] };
  }
  const execName = path.basename(process.execPath).toLowerCase();
  if (!/^(node|bun)(\.exe)?$/.test(execName)) {
    return { command: process.execPath, args };
  }
  return { command: "pi", args };
}

function buildChildEnvironment(): NodeJS.ProcessEnv {
  const env: NodeJS.ProcessEnv = { ...process.env };
  delete env.FORERSI_MCP_ADDRESS_FILE;
  delete env.FORERSI_PLAYWRIGHT_MCP_URL;
  delete env.FORERSI_PI_SUBAGENT_SESSION_DIR;
  delete env.FORERSI_PI_INTERACTIVE_ENTRY;
  return env;
}

function killProcessTree(proc: ChildProcess, sig: "SIGTERM" | "SIGKILL"): void {
  const pid = proc.pid;
  if (!pid) return;
  if (process.platform === "win32") {
    try {
      const killer = spawn("taskkill", ["/PID", String(pid), "/T", "/F"], {
        stdio: "ignore",
        windowsHide: true,
      });
      killer.unref();
    } catch {
      try {
        proc.kill();
      } catch {
        // Ignore already-exited process.
      }
    }
    return;
  }
  try {
    process.kill(-pid, sig);
    return;
  } catch {
    // Fall back to direct PID if process group is already gone.
  }
  try {
    proc.kill(sig);
  } catch {
    // Ignore already-exited process.
  }
}

function normalizeThinkingLevel(raw: string | undefined): string | undefined {
  const cleaned = raw?.trim().toLowerCase();
  if (!cleaned || !VALID_THINKING_LEVELS.has(cleaned)) return undefined;
  return cleaned;
}

function isOpusModel(model: string | undefined): boolean {
  const cleaned = model?.trim().toLowerCase();
  if (!cleaned) return false;
  return /(?:^|[^a-z])opus(?:plan)?(?:$|[^a-z])/i.test(cleaned);
}

function readConfiguredPiProviders(): Set<string> {
  const providers = new Set<string>();
  const configDir = process.env.PI_CODING_AGENT_DIR?.trim()
    ? path.resolve(process.env.PI_CODING_AGENT_DIR.trim())
    : path.join(os.homedir(), ".pi", "agent");
  try {
    const authPath = path.join(configDir, "auth.json");
    if (fs.existsSync(authPath)) {
      const parsed = JSON.parse(fs.readFileSync(authPath, "utf8")) as Record<string, unknown>;
      if (parsed && typeof parsed === "object") {
        for (const [rawProvider, rawConfig] of Object.entries(parsed)) {
          const provider = rawProvider.trim().toLowerCase();
          if (!provider || !rawConfig) continue;
          if (typeof rawConfig === "string") {
            if (rawConfig.trim()) providers.add(provider);
          } else if (typeof rawConfig === "object") {
            const cfg = rawConfig as Record<string, unknown>;
            const credType = String(cfg.type ?? "").trim().toLowerCase();
            const hasCred =
              (credType === "oauth" &&
                Boolean(String(cfg.access ?? "").trim() || String(cfg.refresh ?? "").trim())) ||
              (credType === "api_key" && Boolean(String(cfg.key ?? "").trim())) ||
              (credType !== "oauth" &&
                credType !== "api_key" &&
                Object.entries(cfg).some(([k, v]) => k !== "type" && Boolean(v)));
            if (hasCred) providers.add(provider);
          }
        }
      }
    }
  } catch {
    // Ignore unreadable auth.json; fall back to env/models.json checks.
  }
  try {
    const modelsPath = path.join(configDir, "models.json");
    if (fs.existsSync(modelsPath)) {
      const parsed = JSON.parse(fs.readFileSync(modelsPath, "utf8")) as Record<string, unknown>;
      const customProviders =
        parsed && typeof parsed === "object" && parsed.providers && typeof parsed.providers === "object"
          ? (parsed.providers as Record<string, unknown>)
          : parsed;
      if (customProviders && typeof customProviders === "object") {
        for (const [rawProvider, rawConfig] of Object.entries(customProviders)) {
          const provider = rawProvider.trim().toLowerCase();
          if (provider !== "google" && provider !== "google-gemini-cli") continue;
          if (!rawConfig || typeof rawConfig !== "object") continue;
          const rawApiKey = (rawConfig as Record<string, unknown>).apiKey;
          if (typeof rawApiKey !== "string") continue;
          const trimmedKey = rawApiKey.trim();
          if (!trimmedKey) continue;
          let resolvedKey = trimmedKey;
          if (trimmedKey.startsWith("$")) {
            const envName = trimmedKey.slice(1).replace(/^\{|\}$/g, "").trim();
            resolvedKey = envName ? (process.env[envName]?.trim() ?? "") : "";
          } else if (/^[A-Z][A-Z0-9_]*$/.test(trimmedKey)) {
            resolvedKey = process.env[trimmedKey]?.trim() ?? "";
          }
          if (resolvedKey) {
            providers.add(provider);
          }
        }
      }
    }
  } catch {
    // Ignore unreadable models.json.
  }
  if (process.env.GEMINI_API_KEY?.trim() || process.env.GOOGLE_API_KEY?.trim()) {
    providers.add("google");
  }
  return providers;
}

function adaptGoogleModelProvider(model: string | undefined): string | undefined {
  const cleaned = model?.trim();
  if (!cleaned || !cleaned.includes("/")) return cleaned;
  const slashIdx = cleaned.indexOf("/");
  const provider = cleaned.slice(0, slashIdx).trim().toLowerCase();
  const slug = cleaned.slice(slashIdx + 1).trim();
  if (!slug || (provider !== "google-gemini-cli" && provider !== "google")) {
    return cleaned;
  }
  const providers = readConfiguredPiProviders();
  const alternate = provider === "google-gemini-cli" ? "google" : "google-gemini-cli";
  if (!providers.has(provider) && providers.has(alternate)) {
    return `${alternate}/${slug}`;
  }
  return cleaned;
}

async function writePromptToTempFile(prompt: string): Promise<{ dir: string; filePath: string }> {
  const tmpDir = await fs.promises.mkdtemp(path.join(os.tmpdir(), "forersi-pi-subagent-"));
  const filePath = path.join(tmpDir, "system-prompt.md");
  await fs.promises.writeFile(filePath, prompt, { encoding: "utf-8", mode: 0o600 });
  return { dir: tmpDir, filePath };
}

const TaskItemSchema = Type.Object({
  task: Type.String({ description: "Self-contained subtask prompt with all needed context and file paths" }),
  label: Type.Optional(Type.String({ description: "Short label identifying this subtask in progress display" })),
  model: Type.Optional(
    Type.String({ description: "Optional model override (defaults to parent model when omitted)" }),
  ),
  thinking: Type.Optional(
    Type.String({
      description: "Optional thinking level override: off, minimal, low, medium, high, xhigh, or max",
    }),
  ),
  effort: Type.Optional(
    Type.String({ description: "Alias for thinking level override" }),
  ),
  cwd: Type.Optional(Type.String({ description: "Working directory for the child process" })),
  read_only: Type.Optional(
    Type.Boolean({ description: "Restrict the subagent to read, grep, find, and ls tools (default: false)" }),
  ),
  system_prompt: Type.Optional(
    Type.String({ description: "Optional extra instructions appended to the subagent system prompt" }),
  ),
});

const SubagentParams = Type.Object({
  task: Type.Optional(Type.String({ description: "Subtask prompt for single mode" })),
  label: Type.Optional(Type.String({ description: "Optional short label for single mode" })),
  model: Type.Optional(Type.String({ description: "Optional model override for single mode" })),
  thinking: Type.Optional(Type.String({ description: "Optional thinking level override for single mode" })),
  effort: Type.Optional(Type.String({ description: "Alias for thinking level override (single mode)" })),
  cwd: Type.Optional(Type.String({ description: "Working directory for single mode" })),
  read_only: Type.Optional(
    Type.Boolean({ description: "Restrict single subagent to read-only tools (default: false)" }),
  ),
  system_prompt: Type.Optional(
    Type.String({ description: "Optional extra system instructions for single mode" }),
  ),
  tasks: Type.Optional(Type.Array(TaskItemSchema, { description: "Parallel subtasks executed concurrently" })),
  chain: Type.Optional(
    Type.Array(TaskItemSchema, {
      description: "Sequential subtasks supporting {previous} placeholder for prior step output",
    }),
  ),
});

export default function registerSubagentExtension(pi: ExtensionAPI): void {
  const activeChildren = new Set<ChildProcess>();
  let activeCount = 0;
  const slotWaiters: Array<() => void> = [];

  const updateActiveCount = (delta: number) => {
    activeCount = Math.max(0, activeCount + delta);
  };

  const acquireSlot = async (limit: number, signal?: AbortSignal): Promise<boolean> => {
    while (activeCount >= limit) {
      if (signal?.aborted) return false;
      const acquired = await new Promise<boolean>((resolve) => {
        const wake = () => {
          cleanup();
          resolve(true);
        };
        const onAbort = () => {
          const idx = slotWaiters.indexOf(wake);
          if (idx >= 0) slotWaiters.splice(idx, 1);
          cleanup();
          resolve(false);
        };
        const cleanup = () => {
          if (signal) signal.removeEventListener("abort", onAbort);
        };
        slotWaiters.push(wake);
        if (signal) signal.addEventListener("abort", onAbort, { once: true });
      });
      if (!acquired) return false;
    }
    updateActiveCount(1);
    return true;
  };

  const releaseSlot = () => {
    updateActiveCount(-1);
    const next = slotWaiters.shift();
    if (next) next();
  };

  pi.on("session_shutdown", () => {
    for (const child of activeChildren) {
      killProcessTree(child, "SIGTERM");
      const timer = setTimeout(() => killProcessTree(child, "SIGKILL"), 1500);
      timer.unref();
    }
    activeChildren.clear();
    activeCount = 0;
  });

  pi.on("tool_result", (event) => {
    if (event.toolName !== "subagent") return;
    const details = event.details as SubagentDetails | undefined;
    if (details?.isError) return { isError: true };
  });

  const runSingleSubagent = async (
    defaults: DispatchDefaults,
    item: SubagentItemInput,
    fallbackLabel: string,
    maxSubagents: number,
    step: number | undefined,
    signal: AbortSignal | undefined,
    onUpdate: OnUpdateCallback | undefined,
    makeDetails: (results: SingleResult[]) => SubagentDetails,
  ): Promise<SingleResult> => {
    const label = item.label?.trim() || fallbackLabel;
    const requestedModel = item.model?.trim() || undefined;
    const allowOpus =
      process.env.FORERSI_PI_ALLOW_OPUS === "1" || isOpusModel(defaults.model);
    if (requestedModel && isOpusModel(requestedModel) && !allowOpus) {
      return {
        label,
        task: item.task,
        status: "failed",
        exitCode: null,
        messages: [],
        stderr: "",
        usage: emptyUsage(),
        model: requestedModel,
        errorMessage: `Model override '${requestedModel}' is not authorized: Opus models require an Opus-authorized parent seat.`,
        step,
      };
    }
    const effectiveModel = adaptGoogleModelProvider(requestedModel ?? defaults.model);
    const requestedThinking = normalizeThinkingLevel(item.thinking ?? item.effort);
    const effectiveThinking = requestedThinking ?? (!requestedModel ? defaults.thinkingLevel : undefined);
    const effectiveReadOnly = defaults.forceReadOnly || item.read_only === true;
    const effectiveCwd = path.resolve(defaults.defaultCwd, item.cwd ?? ".");

    const currentResult: SingleResult = {
      label,
      task: item.task,
      status: "pending",
      exitCode: null,
      messages: [],
      stderr: "",
      usage: emptyUsage(),
      model: effectiveModel,
      step,
    };

    if (signal?.aborted) {
      currentResult.status = "aborted";
      currentResult.errorMessage = "Subagent was aborted before starting.";
      return currentResult;
    }

    if (!fs.existsSync(effectiveCwd) || !fs.statSync(effectiveCwd).isDirectory()) {
      currentResult.status = "failed";
      currentResult.errorMessage = `Working directory does not exist: ${effectiveCwd}`;
      return currentResult;
    }

    const gotSlot = await acquireSlot(maxSubagents, signal);
    if (!gotSlot) {
      currentResult.status = "aborted";
      currentResult.errorMessage = "Subagent was aborted while waiting for a slot.";
      return currentResult;
    }

    let tmpPromptDir: string | null = null;
    let tmpPromptPath: string | null = null;

    try {
      currentResult.status = "running";
      const args: string[] = [
        "--mode",
        "json",
        "-p",
        "--no-extensions",
        "--no-skills",
        "--no-prompt-templates",
        "--no-themes",
        "--no-context-files",
        "--no-mcp",
        "--no-approve",
      ];

      if (defaults.sessionDir) {
        fs.mkdirSync(defaults.sessionDir, { recursive: true, mode: 0o700 });
        const runId = `${Date.now()}-${randomUUID().slice(0, 8)}`;
        const sessionFile = path.join(defaults.sessionDir, `${runId}.jsonl`);
        currentResult.sessionFile = sessionFile;
        args.push("--session-dir", defaults.sessionDir, "--session", sessionFile);
      } else {
        args.push("--no-session");
      }

      if (effectiveModel) args.push("--model", effectiveModel);
      if (effectiveThinking) args.push("--thinking", effectiveThinking);

      if (effectiveReadOnly) {
        args.push("--tools", READ_ONLY_TOOLS);
      } else {
        args.push("--exclude-tools", EXCLUDED_CHILD_TOOLS);
      }

      if (item.system_prompt?.trim()) {
        const tmp = await writePromptToTempFile(item.system_prompt.trim());
        tmpPromptDir = tmp.dir;
        tmpPromptPath = tmp.filePath;
        args.push("--append-system-prompt", tmpPromptPath);
      }

      if (signal?.aborted) {
        currentResult.status = "aborted";
        currentResult.errorMessage = "Subagent was aborted before launch.";
        return currentResult;
      }

      args.push("--", item.task);

      const emitUpdate = () => {
        onUpdate?.({
          content: [{ type: "text", text: getFinalOutput(currentResult.messages) || "(running...)" }],
          details: makeDetails([currentResult]),
        });
      };
      emitUpdate();

      let wasAborted = false;
      const outcome = await new Promise<ProcessOutcome>((resolve) => {
        const invocation = getPiInvocation(args);
        let settled = false;
        let closed = false;
        let killTimer: ReturnType<typeof setTimeout> | undefined;
        let exitGraceTimer: ReturnType<typeof setTimeout> | undefined;
        let exitKillTimer: ReturnType<typeof setTimeout> | undefined;
        let exitOutcome: ProcessOutcome | undefined;
        let buffer = "";
        let proc: ChildProcess | undefined;

        const processLine = (line: string) => {
          if (!line.trim()) return;
          let event: JsonAgentSessionEvent;
          try {
            event = JSON.parse(line) as JsonAgentSessionEvent;
          } catch {
            return;
          }
          if (event.type !== "message_end") return;
          const eventMessage = event.message;
          if (
            !eventMessage ||
            (eventMessage.role !== "user" &&
              eventMessage.role !== "assistant" &&
              eventMessage.role !== "toolResult")
          ) {
            return;
          }
          const message = eventMessage as Message;
          currentResult.messages.push(message);
          if (message.role === "assistant") {
            const usage = (
              message as {
                usage?: {
                  input?: number;
                  output?: number;
                  cacheRead?: number;
                  cacheWrite?: number;
                  totalTokens?: number;
                  cost?: { total?: number };
                };
              }
            ).usage;
            currentResult.usage.turns++;
            currentResult.usage.input += usage?.input ?? 0;
            currentResult.usage.output += usage?.output ?? 0;
            currentResult.usage.cacheRead += usage?.cacheRead ?? 0;
            currentResult.usage.cacheWrite += usage?.cacheWrite ?? 0;
            currentResult.usage.cost += usage?.cost?.total ?? 0;
            if (typeof usage?.totalTokens === "number") {
              currentResult.usage.contextTokens = usage.totalTokens;
            }
            if (message.model) {
              currentResult.model = message.provider && !message.model.includes("/")
                ? `${message.provider}/${message.model}`
                : message.model;
            }
            currentResult.stopReason = message.stopReason;
            currentResult.errorMessage = message.errorMessage;
          }
          emitUpdate();
        };

        const finish = (result: ProcessOutcome) => {
          if (settled) return;
          settled = true;
          closed = true;
          if (killTimer) clearTimeout(killTimer);
          if (exitGraceTimer) clearTimeout(exitGraceTimer);
          if (exitKillTimer) clearTimeout(exitKillTimer);
          if (proc) activeChildren.delete(proc);
          if (signal) signal.removeEventListener("abort", abortProcess);
          resolve(result);
        };

        const destroyStreams = (child: ChildProcess) => {
          try {
            child.stdout?.destroy();
          } catch {
            // Ignore stream destroy errors.
          }
          try {
            child.stderr?.destroy();
          } catch {
            // Ignore stream destroy errors.
          }
        };

        const abortProcess = () => {
          if (!proc || closed) return;
          wasAborted = true;
          killProcessTree(proc, "SIGTERM");
          if (!killTimer) {
            killTimer = setTimeout(() => {
              if (proc && !closed) {
                killProcessTree(proc, "SIGKILL");
                destroyStreams(proc);
                if (buffer.trim()) processLine(buffer);
                finish(exitOutcome ?? { code: null, signal: "SIGKILL" });
              }
            }, 3000);
            killTimer.unref();
          }
        };

        try {
          proc = spawn(invocation.command, invocation.args, {
            cwd: effectiveCwd,
            env: buildChildEnvironment(),
            shell: false,
            detached: process.platform !== "win32",
            windowsHide: true,
            stdio: ["ignore", "pipe", "pipe"],
          });
          activeChildren.add(proc);
        } catch (error) {
          finish({
            code: null,
            signal: null,
            spawnError: error instanceof Error ? error : new Error(String(error)),
          });
          return;
        }

        proc.stdout?.on("data", (data: Buffer) => {
          const lines = data.toString("utf8").split("\n");
          lines[0] = buffer + lines[0];
          buffer = lines.pop() || "";
          for (const line of lines) processLine(line);
        });
        const MAX_STDERR_CHARS = 8192;
        proc.stderr?.on("data", (data: Buffer) => {
          const next = currentResult.stderr + data.toString("utf8");
          currentResult.stderr = next.length > MAX_STDERR_CHARS ? next.slice(-MAX_STDERR_CHARS) : next;
        });
        proc.on("exit", (code, terminationSignal) => {
          exitOutcome = { code, signal: terminationSignal };
          if (!closed && proc) {
            exitGraceTimer = setTimeout(() => {
              if (!closed && proc) {
                killProcessTree(proc, "SIGTERM");
                exitKillTimer = setTimeout(() => {
                  if (!closed && proc) {
                    killProcessTree(proc, "SIGKILL");
                    destroyStreams(proc);
                    if (buffer.trim()) processLine(buffer);
                    finish(exitOutcome ?? { code, signal: terminationSignal });
                  }
                }, 500);
                exitKillTimer.unref();
              }
            }, 1500);
            exitGraceTimer.unref();
          }
        });
        proc.on("close", (code, terminationSignal) => {
          if (buffer.trim()) processLine(buffer);
          finish({ code, signal: terminationSignal });
        });
        proc.on("error", (error) => {
          finish({ code: null, signal: null, spawnError: error });
        });

        if (signal) {
          if (signal.aborted) abortProcess();
          else signal.addEventListener("abort", abortProcess, { once: true });
        }
      });

      currentResult.exitCode = outcome.code;
      currentResult.terminationSignal = outcome.signal ?? undefined;

      if (wasAborted) {
        currentResult.status = "aborted";
        currentResult.errorMessage ||= "Subagent was aborted.";
      } else if (outcome.spawnError) {
        currentResult.status = "failed";
        currentResult.errorMessage = `Failed to spawn subagent: ${outcome.spawnError.message}`;
      } else if (outcome.signal) {
        currentResult.status = "failed";
        currentResult.errorMessage ||= `Subagent terminated by signal ${outcome.signal}.`;
      } else if (outcome.code !== 0) {
        currentResult.status = "failed";
        currentResult.errorMessage ||= `Subagent exited with code ${outcome.code}.`;
      } else if (currentResult.stopReason === "aborted") {
        currentResult.status = "aborted";
      } else if (currentResult.stopReason === "error") {
        currentResult.status = "failed";
      } else {
        currentResult.status = "completed";
      }
      return currentResult;
    } finally {
      releaseSlot();
      if (tmpPromptPath) {
        try {
          fs.unlinkSync(tmpPromptPath);
        } catch {
          // Ignore cleanup errors.
        }
      }
      if (tmpPromptDir) {
        try {
          fs.rmdirSync(tmpPromptDir);
        } catch {
          // Ignore cleanup errors.
        }
      }
    }
  };

  pi.registerTool({
    name: "subagent",
    label: "Subagent",
    promptSnippet:
      "Spawn isolated Pi subagents (single task, parallel tasks, or sequential chain) with optional model, thinking, cwd, and read_only overrides.",
    description: [
      "Spawn isolated Pi subagents with their own context windows.",
      "Supports single mode (task), parallel mode (tasks array), and sequential chain mode (chain array with {previous} placeholder).",
      "Inherits your current model and thinking level by default; pass model or thinking/effort to override.",
    ].join(" "),
    parameters: SubagentParams,

    async execute(_toolCallId, params, signal, onUpdate, ctx) {
      const maxSubagents = readMaxSubagents();
      const makeDetails =
        (mode: "single" | "parallel" | "chain", forceError = false) =>
        (results: SingleResult[]): SubagentDetails => ({
          mode,
          results,
          isError: forceError || results.some(isFailedResult),
        });

      if (maxSubagents <= 0) {
        return {
          content: [{ type: "text", text: "Subagents are disabled for this seat (max_subagents=0)." }],
          details: makeDetails("single", true)([]),
        };
      }

      const hasChain = (params.chain?.length ?? 0) > 0;
      const hasTasks = (params.tasks?.length ?? 0) > 0;
      const hasSingle = Boolean(params.task && params.task.trim());
      const modeCount = Number(hasChain) + Number(hasTasks) + Number(hasSingle);
      if (modeCount !== 1) {
        return {
          content: [
            {
              type: "text",
              text: "Invalid parameters: provide exactly one of `task`, `tasks`, or `chain`.",
            },
          ],
          details: makeDetails("single", true)([]),
        };
      }

      const defaults: DispatchDefaults = {
        model: ctx.model
          ? ctx.model.provider && !ctx.model.id.includes("/")
            ? `${ctx.model.provider}/${ctx.model.id}`
            : ctx.model.id
          : undefined,
        thinkingLevel: pi.getThinkingLevel(),
        defaultCwd: ctx.cwd,
        forceReadOnly: process.env.FORERSI_SUBAGENT_READ_ONLY === "1",
        sessionDir: process.env.FORERSI_PI_SUBAGENT_SESSION_DIR?.trim() || undefined,
      };

      if (params.chain && params.chain.length > 0) {
        const results: SingleResult[] = [];
        let previousOutput = "";
        for (let i = 0; i < params.chain.length; i++) {
          const step = params.chain[i]!;
          const itemWithPrev: SubagentItemInput = {
            ...step,
            task: step.task.replace(/\{previous\}/g, () => previousOutput),
          };
          const chainUpdate: OnUpdateCallback | undefined = onUpdate
            ? (partial) => {
                const current = partial.details?.results[0];
                if (current) {
                  onUpdate({
                    content: partial.content,
                    details: makeDetails("chain")([...results, current]),
                  });
                }
              }
            : undefined;
          const result = await runSingleSubagent(
            defaults,
            itemWithPrev,
            `step-${i + 1}`,
            maxSubagents,
            i + 1,
            signal,
            chainUpdate,
            makeDetails("chain"),
          );
          results.push(result);
          if (isFailedResult(result)) {
            return {
              content: [
                {
                  type: "text",
                  text: truncateModelOutput(
                    `Chain stopped at step ${i + 1} (${result.label}): ${getResultOutput(result)}`,
                  ),
                },
              ],
              details: makeDetails("chain")(results),
            };
          }
          previousOutput = getFinalOutput(result.messages);
        }
        const last = results[results.length - 1]!;
        return {
          content: [{ type: "text", text: truncateModelOutput(getFinalOutput(last.messages) || "(no output)") }],
          details: makeDetails("chain")(results),
        };
      }

      if (params.tasks && params.tasks.length > 0) {
        const allResults: SingleResult[] = params.tasks.map((t, i) => ({
          label: t.label?.trim() || `task-${i + 1}`,
          task: t.task,
          status: "pending",
          exitCode: null,
          messages: [],
          stderr: "",
          usage: emptyUsage(),
          model: t.model?.trim() || defaults.model,
        }));

        const emitParallelUpdate = () => {
          if (!onUpdate) return;
          const running = allResults.filter((r) => r.status === "running").length;
          const pending = allResults.filter((r) => r.status === "pending").length;
          const done = allResults.length - running - pending;
          onUpdate({
            content: [
              {
                type: "text",
                text: `Parallel: ${done}/${allResults.length} done, ${running} running, ${pending} pending...`,
              },
            ],
            details: makeDetails("parallel")([...allResults]),
          });
        };

        const results = await Promise.all(
          params.tasks.map(async (item, index) => {
            const result = await runSingleSubagent(
              defaults,
              item,
              `task-${index + 1}`,
              maxSubagents,
              undefined,
              signal,
              (partial) => {
                const updated = partial.details?.results[0];
                if (updated) {
                  allResults[index] = updated;
                  emitParallelUpdate();
                }
              },
              makeDetails("parallel"),
            );
            allResults[index] = result;
            emitParallelUpdate();
            return result;
          }),
        );

        const successCount = results.filter((r) => !isFailedResult(r)).length;
        const summaries = results.map((r) => {
          const output = truncateParallelOutput(getResultOutput(r));
          const status =
            isFailedResult(r) && r.stopReason && r.stopReason !== "end"
              ? `${r.status} (${r.stopReason})`
              : r.status;
          return `### [${r.label}] ${status}\n\n${output}`;
        });
        return {
          content: [
            {
              type: "text",
              text: `Parallel: ${successCount}/${results.length} succeeded\n\n${summaries.join("\n\n---\n\n")}`,
            },
          ],
          details: makeDetails("parallel")(results),
        };
      }

      const singleItem: SubagentItemInput = {
        task: params.task!,
        label: params.label,
        model: params.model,
        thinking: params.thinking,
        effort: params.effort,
        cwd: params.cwd,
        read_only: params.read_only,
        system_prompt: params.system_prompt,
      };
      const result = await runSingleSubagent(
        defaults,
        singleItem,
        "subagent",
        maxSubagents,
        undefined,
        signal,
        onUpdate,
        makeDetails("single"),
      );
      if (isFailedResult(result)) {
        return {
          content: [
            {
              type: "text",
              text: truncateModelOutput(`Subagent ${result.stopReason || result.status}: ${getResultOutput(result)}`),
            },
          ],
          details: makeDetails("single")([result]),
        };
      }
      return {
        content: [{ type: "text", text: truncateModelOutput(getFinalOutput(result.messages) || "(no output)") }],
        details: makeDetails("single")([result]),
      };
    },

    renderCall(args, theme) {
      if (args.chain && args.chain.length > 0) {
        return new Text(
          theme.fg("toolTitle", theme.bold("subagent ")) + theme.fg("accent", `chain (${args.chain.length} steps)`),
          0,
          0,
        );
      }
      if (args.tasks && args.tasks.length > 0) {
        return new Text(
          theme.fg("toolTitle", theme.bold("subagent ")) + theme.fg("accent", `parallel (${args.tasks.length} tasks)`),
          0,
          0,
        );
      }
      const preview = args.task ? (args.task.length > 60 ? `${args.task.slice(0, 60)}...` : args.task) : "...";
      const label = args.label?.trim() || "subagent";
      return new Text(
        `${theme.fg("toolTitle", theme.bold("subagent "))}${theme.fg("accent", label)}\n  ${theme.fg("dim", preview)}`,
        0,
        0,
      );
    },

    renderResult(result, _options, theme) {
      const details = result.details as SubagentDetails | undefined;
      if (!details || details.results.length === 0) {
        const text = result.content[0];
        return new Text(text?.type === "text" ? text.text : "(no output)", 0, 0);
      }
      const lines = details.results.map((r) => {
        const icon =
          r.status === "pending" || r.status === "running"
            ? theme.fg("warning", "...")
            : isFailedResult(r)
              ? theme.fg("error", "x")
              : theme.fg("success", "ok");
        const usageStr = formatUsageStats(r.usage, r.model);
        return `${icon} ${theme.fg("accent", r.label)} [${r.status}]${usageStr ? ` ${theme.fg("dim", usageStr)}` : ""}`;
      });
      return new Text(lines.join("\n"), 0, 0);
    },
  });
}
