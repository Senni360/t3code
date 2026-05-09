import {
  EventId,
  type PiAgentSettings,
  type ProviderRuntimeEvent,
  type ProviderSession,
  ProviderDriverKind,
  ProviderInstanceId,
  RuntimeItemId,
  type ThreadId,
  TurnId,
} from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Exit from "effect/Exit";
import * as PlatformError from "effect/PlatformError";
import * as PubSub from "effect/PubSub";
import * as Random from "effect/Random";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Sink from "effect/Sink";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

import {
  ProviderAdapterProcessError,
  ProviderAdapterRequestError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
} from "../Errors.ts";
import type { ProviderAdapterShape } from "../Services/ProviderAdapter.ts";

type PiAgentAdapterError =
  | ProviderAdapterProcessError
  | ProviderAdapterRequestError
  | ProviderAdapterSessionNotFoundError
  | ProviderAdapterValidationError;

const PROVIDER = ProviderDriverKind.make("piAgent");
const PI_AGENT_RESUME_VERSION = 1 as const;

interface PendingRpcRequest {
  readonly command: string;
  readonly result: Deferred.Deferred<Record<string, unknown>, ProviderAdapterRequestError>;
}

interface ActiveTurn {
  readonly turnId: TurnId;
  readonly result: Deferred.Deferred<void, ProviderAdapterRequestError>;
}

interface PiAgentSessionContext {
  readonly threadId: ThreadId;
  session: ProviderSession;
  readonly scope: Scope.Closeable;
  readonly stdin: Sink.Sink<void, Uint8Array, never, PlatformError.PlatformError>;
  readonly kill: Effect.Effect<void, PlatformError.PlatformError>;
  stdoutFiber: Fiber.Fiber<void, never> | undefined;
  stderrFiber: Fiber.Fiber<void, never> | undefined;
  exitFiber: Fiber.Fiber<void, never> | undefined;
  readonly pending: Map<string, PendingRpcRequest>;
  readonly turns: Array<{ id: TurnId; items: Array<unknown> }>;
  activeTurn: ActiveTurn | undefined;
  nextRequestSeq: number;
  stopped: boolean;
  stderr: string;
}

export interface PiAgentAdapterOptions {
  readonly environment?: NodeJS.ProcessEnv;
  readonly instanceId?: typeof ProviderInstanceId.Type;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

const decodeUnknownJsonStringExit = Schema.decodeUnknownExit(Schema.UnknownFromJsonString);

function tryParseJsonRecord(value: string): Record<string, unknown> | undefined {
  const result = decodeUnknownJsonStringExit(value);
  if (!Exit.isSuccess(result)) return undefined;
  return isRecord(result.value) ? result.value : undefined;
}

function extractTextDelta(event: Record<string, unknown>): string | undefined {
  const assistantMessageEvent = event.assistantMessageEvent;
  if (!isRecord(assistantMessageEvent)) return undefined;
  return assistantMessageEvent.type === "text_delta" &&
    typeof assistantMessageEvent.delta === "string"
    ? assistantMessageEvent.delta
    : undefined;
}

function normalizeToolName(value: unknown): string {
  return typeof value === "string" && value.trim() ? value.trim() : "tool";
}

function toolItemType(
  toolName: string,
): "command_execution" | "file_change" | "dynamic_tool_call" | "web_search" {
  switch (toolName) {
    case "bash":
      return "command_execution";
    case "write":
    case "edit":
      return "file_change";
    case "grep":
    case "find":
      return "web_search";
    default:
      return "dynamic_tool_call";
  }
}

function stringifyRpc(value: unknown): string {
  return `${JSON.stringify(value)}\n`;
}

function rawSource(payload: unknown) {
  return { source: "acp.jsonrpc" as const, method: "pi/rpc", payload };
}

export function makePiAgentAdapter(
  piAgentSettings: PiAgentSettings,
  options?: PiAgentAdapterOptions,
) {
  return Effect.gen(function* () {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const adapterScope = yield* Scope.Scope;
    const boundInstanceId = options?.instanceId ?? ProviderInstanceId.make("piAgent");
    const sessions = new Map<ThreadId, PiAgentSessionContext>();
    const runtimeEventPubSub = yield* PubSub.unbounded<ProviderRuntimeEvent>();

    const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
    const nextEventId = Effect.map(Random.nextUUIDv4, (id) => EventId.make(id));
    const makeEventStamp = () => Effect.all({ eventId: nextEventId, createdAt: nowIso });
    const offerRuntimeEvent = (event: ProviderRuntimeEvent) =>
      PubSub.publish(runtimeEventPubSub, event).pipe(Effect.asVoid);

    const makeToolLifecycleEvent = (
      ctx: PiAgentSessionContext,
      raw: Record<string, unknown>,
      type: "item.started" | "item.updated" | "item.completed",
    ) =>
      Effect.gen(function* () {
        const toolName = normalizeToolName(raw.toolName);
        const toolCallId =
          typeof raw.toolCallId === "string" && raw.toolCallId.trim()
            ? raw.toolCallId.trim()
            : yield* Random.nextUUIDv4;
        const isError = raw.isError === true;
        const output = raw.result ?? raw.partialResult;
        return {
          type,
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: ctx.threadId,
          turnId: ctx.activeTurn?.turnId,
          itemId: RuntimeItemId.make(toolCallId),
          payload: {
            itemType: toolItemType(toolName),
            status: type === "item.completed" ? (isError ? "failed" : "completed") : "inProgress",
            title: toolName,
            data: {
              toolCallId,
              toolName,
              args: raw.args,
              ...(output !== undefined ? { output } : {}),
            },
          },
          raw: rawSource(raw),
        } satisfies ProviderRuntimeEvent;
      });

    const settleActiveTurn = (ctx: PiAgentSessionContext) =>
      Effect.gen(function* () {
        if (!ctx.activeTurn) return;
        const activeTurn = ctx.activeTurn;
        ctx.activeTurn = undefined;
        yield* Deferred.succeed(activeTurn.result, undefined);
      });

    const rejectPending = (ctx: PiAgentSessionContext, detail: string) =>
      Effect.gen(function* () {
        const error = new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "pi/rpc",
          detail,
        });
        for (const pending of ctx.pending.values()) {
          yield* Deferred.fail(pending.result, error).pipe(Effect.ignore);
        }
        ctx.pending.clear();
        if (ctx.activeTurn) {
          yield* Deferred.fail(ctx.activeTurn.result, error).pipe(Effect.ignore);
          ctx.activeTurn = undefined;
        }
      });

    const handleRpcEvent = (ctx: PiAgentSessionContext, parsed: Record<string, unknown>) =>
      Effect.gen(function* () {
        if (parsed.type === "response" && typeof parsed.id === "string") {
          const pending = ctx.pending.get(parsed.id);
          if (!pending) return;
          ctx.pending.delete(parsed.id);
          if (parsed.success === false) {
            yield* Deferred.fail(
              pending.result,
              new ProviderAdapterRequestError({
                provider: PROVIDER,
                method: pending.command,
                detail:
                  typeof parsed.error === "string"
                    ? parsed.error
                    : `PiAgent RPC command failed: ${pending.command}`,
              }),
            );
          } else {
            yield* Deferred.succeed(pending.result, parsed);
          }
          return;
        }

        switch (parsed.type) {
          case "agent_end":
            yield* settleActiveTurn(ctx);
            return;
          case "message_update": {
            const delta = extractTextDelta(parsed);
            if (!delta) return;
            yield* offerRuntimeEvent({
              type: "content.delta",
              ...(yield* makeEventStamp()),
              provider: PROVIDER,
              threadId: ctx.threadId,
              turnId: ctx.activeTurn?.turnId,
              payload: { streamKind: "assistant_text", delta },
              raw: rawSource(parsed),
            });
            return;
          }
          case "tool_execution_start":
            yield* makeToolLifecycleEvent(ctx, parsed, "item.started").pipe(
              Effect.flatMap(offerRuntimeEvent),
            );
            return;
          case "tool_execution_update":
            yield* makeToolLifecycleEvent(ctx, parsed, "item.updated").pipe(
              Effect.flatMap(offerRuntimeEvent),
            );
            return;
          case "tool_execution_end":
            yield* makeToolLifecycleEvent(ctx, parsed, "item.completed").pipe(
              Effect.flatMap(offerRuntimeEvent),
            );
            return;
          case "extension_error":
            yield* offerRuntimeEvent({
              type: "runtime.error",
              ...(yield* makeEventStamp()),
              provider: PROVIDER,
              threadId: ctx.threadId,
              turnId: ctx.activeTurn?.turnId,
              payload: {
                message:
                  typeof parsed.error === "string"
                    ? parsed.error
                    : "PiAgent extension reported an error.",
              },
              raw: rawSource(parsed),
            });
            return;
        }
      });

    const handleRpcLine = (ctx: PiAgentSessionContext, line: string) =>
      Effect.gen(function* () {
        const trimmed = line.trim();
        if (!trimmed) return;
        const parsed = tryParseJsonRecord(trimmed);
        if (!parsed) return;
        yield* handleRpcEvent(ctx, parsed);
      });

    const forkStdoutReader = (
      ctx: PiAgentSessionContext,
      stdout: Stream.Stream<Uint8Array, PlatformError.PlatformError>,
    ) =>
      Effect.gen(function* () {
        const remainderRef = yield* Ref.make("");
        return yield* stdout.pipe(
          Stream.decodeText(),
          Stream.runForEach((chunk) =>
            Ref.modify(remainderRef, (current) => {
              const combined = current + chunk;
              const lines = combined.split("\n");
              const remainder = lines.pop() ?? "";
              return [lines.map((line) => line.replace(/\r$/, "")), remainder] as const;
            }).pipe(
              Effect.flatMap((lines) =>
                Effect.forEach(lines, (line) => handleRpcLine(ctx, line), { discard: true }),
              ),
            ),
          ),
          Effect.ignoreCause({ log: true }),
          Effect.forkIn(adapterScope),
        );
      });

    const forkStderrReader = (
      ctx: PiAgentSessionContext,
      stderr: Stream.Stream<Uint8Array, PlatformError.PlatformError>,
    ) =>
      stderr.pipe(
        Stream.decodeText(),
        Stream.runForEach((chunk) =>
          Effect.sync(() => {
            ctx.stderr = `${ctx.stderr}${chunk}`.slice(-4000);
          }),
        ),
        Effect.ignoreCause({ log: true }),
        Effect.forkIn(adapterScope),
      );

    const sendRpc = (ctx: PiAgentSessionContext, command: Record<string, unknown>) =>
      Effect.gen(function* () {
        const id = `t3-${++ctx.nextRequestSeq}`;
        const result = yield* Deferred.make<Record<string, unknown>, ProviderAdapterRequestError>();
        ctx.pending.set(id, { command: String(command.type ?? "rpc"), result });
        yield* Stream.run(
          Stream.encodeText(Stream.make(stringifyRpc({ id, ...command }))),
          ctx.stdin,
        ).pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapterRequestError({
                provider: PROVIDER,
                method: String(command.type ?? "rpc"),
                detail: cause.message,
                cause,
              }),
          ),
        );
        return yield* Deferred.await(result);
      });

    const requireSession = (
      threadId: ThreadId,
    ): Effect.Effect<PiAgentSessionContext, ProviderAdapterSessionNotFoundError> => {
      const ctx = sessions.get(threadId);
      if (!ctx || ctx.stopped) {
        return Effect.fail(
          new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId }),
        );
      }
      return Effect.succeed(ctx);
    };

    const stopSessionInternal = (ctx: PiAgentSessionContext): Effect.Effect<void> =>
      Effect.gen(function* () {
        if (ctx.stopped) return;
        ctx.stopped = true;
        yield* rejectPending(ctx, "PiAgent session stopped.").pipe(Effect.ignore);
        if (ctx.stdoutFiber) yield* Fiber.interrupt(ctx.stdoutFiber).pipe(Effect.ignore);
        if (ctx.stderrFiber) yield* Fiber.interrupt(ctx.stderrFiber).pipe(Effect.ignore);
        if (ctx.exitFiber) yield* Fiber.interrupt(ctx.exitFiber).pipe(Effect.ignore);
        yield* ctx.kill.pipe(Effect.ignore);
        yield* Scope.close(ctx.scope, Exit.void).pipe(Effect.ignore);
        sessions.delete(ctx.threadId);
        yield* offerRuntimeEvent({
          type: "session.exited",
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: ctx.threadId,
          payload: { exitKind: "graceful" },
        });
      });

    const startSession: ProviderAdapterShape<PiAgentAdapterError>["startSession"] = (input) =>
      Effect.gen(function* () {
        if (input.provider !== undefined && input.provider !== PROVIDER) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "startSession",
            issue: `Expected provider '${PROVIDER}' but received '${input.provider}'.`,
          });
        }
        if (!input.cwd?.trim()) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "startSession",
            issue: "cwd is required and must be non-empty.",
          });
        }

        const existing = sessions.get(input.threadId);
        if (existing && !existing.stopped) {
          yield* stopSessionInternal(existing);
        }

        const piModelSelection =
          input.modelSelection?.instanceId === boundInstanceId ? input.modelSelection : undefined;
        const model = piModelSelection?.model;
        const sessionScope = yield* Scope.make("sequential");
        const child = yield* spawner
          .spawn(
            ChildProcess.make(
              piAgentSettings.binaryPath,
              ["--mode", "rpc", ...(model && model !== "default" ? ["--model", model] : [])],
              {
                cwd: input.cwd.trim(),
                env: { ...process.env, ...options?.environment },
                shell: process.platform === "win32",
              },
            ),
          )
          .pipe(
            Effect.provideService(Scope.Scope, sessionScope),
            Effect.mapError(
              (cause) =>
                new ProviderAdapterProcessError({
                  provider: PROVIDER,
                  threadId: input.threadId,
                  detail: cause.message,
                  cause,
                }),
            ),
          );

        const now = yield* nowIso;
        const session: ProviderSession = {
          provider: PROVIDER,
          providerInstanceId: boundInstanceId,
          status: "ready",
          runtimeMode: input.runtimeMode,
          cwd: input.cwd.trim(),
          ...(model ? { model } : {}),
          threadId: input.threadId,
          resumeCursor: { schemaVersion: PI_AGENT_RESUME_VERSION },
          createdAt: now,
          updatedAt: now,
        };

        const ctx: PiAgentSessionContext = {
          threadId: input.threadId,
          session,
          scope: sessionScope,
          stdin: child.stdin,
          kill: child.kill(),
          stdoutFiber: undefined,
          stderrFiber: undefined,
          exitFiber: undefined,
          pending: new Map(),
          turns: [],
          activeTurn: undefined,
          nextRequestSeq: 0,
          stopped: false,
          stderr: "",
        };

        const stdoutFiber = yield* forkStdoutReader(ctx, child.stdout);
        const stderrFiber = yield* forkStderrReader(ctx, child.stderr);
        const exitFiber = yield* child.exitCode.pipe(
          Effect.flatMap((exitCode) =>
            Effect.gen(function* () {
              if (ctx.stopped) return;
              ctx.stopped = true;
              sessions.delete(input.threadId);
              yield* rejectPending(
                ctx,
                ctx.stderr.trim() || `PiAgent RPC process exited with code ${String(exitCode)}.`,
              );
              yield* offerRuntimeEvent({
                type: "session.exited",
                ...(yield* makeEventStamp()),
                provider: PROVIDER,
                threadId: input.threadId,
                payload: { exitKind: exitCode === 0 ? "graceful" : "error" },
              });
            }),
          ),
          Effect.ignoreCause({ log: true }),
          Effect.forkIn(adapterScope),
        );
        ctx.stdoutFiber = stdoutFiber;
        ctx.stderrFiber = stderrFiber;
        ctx.exitFiber = exitFiber;
        sessions.set(input.threadId, ctx);

        yield* offerRuntimeEvent({
          type: "session.started",
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: input.threadId,
          payload: { resume: session.resumeCursor },
        });
        yield* offerRuntimeEvent({
          type: "session.state.changed",
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: input.threadId,
          payload: { state: "ready", reason: "PiAgent RPC session ready" },
        });
        yield* offerRuntimeEvent({
          type: "thread.started",
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: input.threadId,
          payload: { providerThreadId: input.threadId },
        });

        return session;
      });

    const sendTurn: ProviderAdapterShape<PiAgentAdapterError>["sendTurn"] = (input) =>
      Effect.gen(function* () {
        const ctx = yield* requireSession(input.threadId);
        const prompt = input.input?.trim();
        if (!prompt) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "sendTurn",
            issue: "PiAgent turns require non-empty text input.",
          });
        }
        if (input.attachments && input.attachments.length > 0) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "sendTurn",
            issue: "PiAgent RPC attachment support is not implemented yet.",
          });
        }

        const turnId = TurnId.make(`pi-turn-${yield* Random.nextUUIDv4}`);
        const turnResult = yield* Deferred.make<void, ProviderAdapterRequestError>();
        ctx.activeTurn = { turnId, result: turnResult };
        ctx.session = {
          ...ctx.session,
          activeTurnId: turnId,
          updatedAt: yield* nowIso,
        };
        yield* offerRuntimeEvent({
          type: "turn.started",
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: input.threadId,
          turnId,
          payload: { model: ctx.session.model ?? "default" },
        });

        yield* sendRpc(ctx, { type: "prompt", message: prompt });
        yield* Deferred.await(turnResult);
        ctx.turns.push({ id: turnId, items: [{ prompt }] });
        ctx.session = {
          ...ctx.session,
          activeTurnId: turnId,
          updatedAt: yield* nowIso,
        };
        yield* offerRuntimeEvent({
          type: "turn.completed",
          ...(yield* makeEventStamp()),
          provider: PROVIDER,
          threadId: input.threadId,
          turnId,
          payload: { state: "completed", stopReason: null },
        });

        return {
          threadId: input.threadId,
          turnId,
          resumeCursor: ctx.session.resumeCursor,
        };
      });

    const interruptTurn: ProviderAdapterShape<PiAgentAdapterError>["interruptTurn"] = (threadId) =>
      Effect.gen(function* () {
        const ctx = yield* requireSession(threadId);
        yield* sendRpc(ctx, { type: "abort" }).pipe(Effect.ignore);
        yield* settleActiveTurn(ctx);
      });

    const readThread: ProviderAdapterShape<PiAgentAdapterError>["readThread"] = (threadId) =>
      Effect.gen(function* () {
        const ctx = yield* requireSession(threadId);
        return { threadId, turns: ctx.turns };
      });

    const rollbackThread: ProviderAdapterShape<PiAgentAdapterError>["rollbackThread"] = (
      threadId,
      numTurns,
    ) =>
      Effect.gen(function* () {
        const ctx = yield* requireSession(threadId);
        if (!Number.isInteger(numTurns) || numTurns < 1) {
          return yield* new ProviderAdapterValidationError({
            provider: PROVIDER,
            operation: "rollbackThread",
            issue: "numTurns must be an integer >= 1.",
          });
        }
        ctx.turns.splice(Math.max(0, ctx.turns.length - numTurns));
        return { threadId, turns: ctx.turns };
      });

    const stopSession: ProviderAdapterShape<PiAgentAdapterError>["stopSession"] = (threadId) =>
      Effect.gen(function* () {
        const ctx = yield* requireSession(threadId);
        yield* stopSessionInternal(ctx);
      });

    const listSessions: ProviderAdapterShape<PiAgentAdapterError>["listSessions"] = () =>
      Effect.sync(() => Array.from(sessions.values(), (ctx) => ({ ...ctx.session })));

    const hasSession: ProviderAdapterShape<PiAgentAdapterError>["hasSession"] = (threadId) =>
      Effect.sync(() => {
        const ctx = sessions.get(threadId);
        return ctx !== undefined && !ctx.stopped;
      });

    const stopAll: ProviderAdapterShape<PiAgentAdapterError>["stopAll"] = () =>
      Effect.forEach(sessions.values(), stopSessionInternal, { discard: true });

    yield* Effect.addFinalizer(() =>
      Effect.forEach(sessions.values(), stopSessionInternal, { discard: true }).pipe(
        Effect.tap(() => PubSub.shutdown(runtimeEventPubSub)),
      ),
    );

    return {
      provider: PROVIDER,
      capabilities: { sessionModelSwitch: "unsupported" },
      startSession,
      sendTurn,
      interruptTurn,
      respondToRequest: (threadId) =>
        Effect.fail(
          new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "respondToRequest",
            detail: `PiAgent session '${threadId}' has no T3 Code-managed approval requests.`,
          }),
        ),
      respondToUserInput: (threadId) =>
        Effect.fail(
          new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "respondToUserInput",
            detail: `PiAgent session '${threadId}' has no T3 Code-managed user input requests.`,
          }),
        ),
      stopSession,
      listSessions,
      hasSession,
      readThread,
      rollbackThread,
      stopAll,
      streamEvents: Stream.fromPubSub(runtimeEventPubSub),
    } satisfies ProviderAdapterShape<PiAgentAdapterError>;
  });
}
