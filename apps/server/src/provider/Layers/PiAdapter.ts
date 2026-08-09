import {
  ApprovalRequestId,
  EventId,
  type PiSettings,
  ProviderDriverKind,
  ProviderInstanceId,
  type ProviderRuntimeEvent,
  type ProviderSession,
  type ProviderUserInputAnswers,
  RuntimeItemId,
  RuntimeRequestId,
  type ThreadId,
  TurnId,
} from "@t3tools/contracts";
import * as Crypto from "effect/Crypto";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as Fiber from "effect/Fiber";
import * as FileSystem from "effect/FileSystem";
import * as PubSub from "effect/PubSub";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/unstable/process";

import { resolveAttachmentPath } from "../../attachmentStore.ts";
import { ServerConfig } from "../../config.ts";
import {
  ProviderAdapterProcessError,
  ProviderAdapterRequestError,
  ProviderAdapterSessionNotFoundError,
  ProviderAdapterValidationError,
} from "../Errors.ts";
import {
  makePiRpcClient,
  parsePiModelSlug,
  piModelSlug,
  type PiRpcClient,
  type PiRpcEnvelope,
  type PiRpcError,
  type PiRpcEvent,
} from "../pi/PiRpcClient.ts";
import type { PiAdapterShape } from "../Services/PiAdapter.ts";

const PROVIDER = ProviderDriverKind.make("pi");
const PI_RESUME_VERSION = 1 as const;

interface PiResumeCursor {
  readonly schemaVersion: typeof PI_RESUME_VERSION;
  readonly sessionFile: string;
}

interface PendingExtensionRequest {
  readonly rpcId: string;
  readonly method: "confirm" | "select" | "input" | "editor";
  readonly questionId?: string | undefined;
}

interface PiSessionContext {
  readonly threadId: ThreadId;
  readonly scope: Scope.Closeable;
  readonly client: PiRpcClient;
  eventFiber: Fiber.Fiber<void, never> | undefined;
  session: ProviderSession;
  activeTurnId: TurnId | undefined;
  activeAssistantItemId: RuntimeItemId | undefined;
  running: boolean;
  stopped: boolean;
  turnOutcome: "completed" | "failed" | "cancelled";
  turnError: string | undefined;
  readonly toolOutputLengths: Map<string, number>;
  readonly pendingExtensionRequests: Map<ApprovalRequestId, PendingExtensionRequest>;
}

export interface PiAdapterLiveOptions {
  readonly instanceId?: ProviderInstanceId | undefined;
  readonly environment?: NodeJS.ProcessEnv | undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function readString(record: Record<string, unknown>, key: string): string | undefined {
  const value = record[key];
  return typeof value === "string" && value.trim().length > 0 ? value : undefined;
}

function parseResumeCursor(value: unknown): PiResumeCursor | undefined {
  if (!isRecord(value) || value.schemaVersion !== PI_RESUME_VERSION) return undefined;
  const sessionFile = readString(value, "sessionFile");
  return sessionFile ? { schemaVersion: PI_RESUME_VERSION, sessionFile } : undefined;
}

function toRequestError(method: string, error: PiRpcError): ProviderAdapterRequestError {
  return new ProviderAdapterRequestError({
    provider: PROVIDER,
    method,
    detail: error.message,
    cause: error,
  });
}

function toolItemType(toolName: string): "command_execution" | "file_change" | "dynamic_tool_call" {
  if (toolName === "bash") return "command_execution";
  if (toolName === "edit" || toolName === "write") return "file_change";
  return "dynamic_tool_call";
}

function activeTreePath(response: PiRpcEnvelope): ReadonlyArray<Record<string, unknown>> {
  if (!isRecord(response.data) || !Array.isArray(response.data.tree)) return [];
  const leafId = typeof response.data.leafId === "string" ? response.data.leafId : null;
  if (!leafId) return [];

  const visit = (
    node: unknown,
    path: ReadonlyArray<Record<string, unknown>>,
  ): ReadonlyArray<Record<string, unknown>> | undefined => {
    if (!isRecord(node) || !isRecord(node.entry)) return undefined;
    const next = [...path, node.entry];
    if (node.entry.id === leafId) return next;
    if (!Array.isArray(node.children)) return undefined;
    for (const child of node.children) {
      const found = visit(child, next);
      if (found) return found;
    }
    return undefined;
  };

  for (const root of response.data.tree) {
    const found = visit(root, []);
    if (found) return found;
  }
  return [];
}

function userMessageEntries(response: PiRpcEnvelope): ReadonlyArray<Record<string, unknown>> {
  return activeTreePath(response).filter(
    (entry) => entry.type === "message" && isRecord(entry.message) && entry.message.role === "user",
  );
}

function extensionAnswer(
  answers: ProviderUserInputAnswers,
  questionId: string,
): string | undefined {
  const value = answers[questionId];
  if (typeof value === "string") return value;
  if (Array.isArray(value)) {
    return value.find((entry): entry is string => typeof entry === "string");
  }
  return undefined;
}

function resultText(value: unknown): string {
  if (!isRecord(value) || !Array.isArray(value.content)) return "";
  return value.content
    .flatMap((entry) =>
      isRecord(entry) && entry.type === "text" && typeof entry.text === "string"
        ? [entry.text]
        : [],
    )
    .join("");
}

export const makePiAdapter = Effect.fn("makePiAdapter")(function* (
  settings: PiSettings,
  options?: PiAdapterLiveOptions,
) {
  const crypto = yield* Crypto.Crypto;
  const fileSystem = yield* FileSystem.FileSystem;
  const serverConfig = yield* ServerConfig;
  const childProcessSpawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const boundInstanceId = options?.instanceId ?? ProviderInstanceId.make("pi");
  const sessions = new Map<ThreadId, PiSessionContext>();
  const runtimeEventPubSub = yield* PubSub.unbounded<ProviderRuntimeEvent>();
  const nowIso = Effect.map(DateTime.now, DateTime.formatIso);
  const randomId = crypto.randomUUIDv4.pipe(
    Effect.mapError(
      (cause) =>
        new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "crypto/randomUUIDv4",
          detail: "Failed to generate a Pi runtime identifier.",
          cause,
        }),
    ),
  );

  const offerRuntimeEvent = (event: ProviderRuntimeEvent) =>
    PubSub.publish(runtimeEventPubSub, event).pipe(Effect.asVoid);
  const eventBase = (ctx: PiSessionContext) =>
    Effect.gen(function* () {
      return {
        eventId: EventId.make(yield* randomId),
        provider: PROVIDER,
        providerInstanceId: boundInstanceId,
        threadId: ctx.threadId,
        createdAt: yield* nowIso,
      } as const;
    });

  const requireSession = (threadId: ThreadId) => {
    const ctx = sessions.get(threadId);
    return ctx && !ctx.stopped
      ? Effect.succeed(ctx)
      : Effect.fail(new ProviderAdapterSessionNotFoundError({ provider: PROVIDER, threadId }));
  };

  const completeTurn = (ctx: PiSessionContext) =>
    Effect.gen(function* () {
      const turnId = ctx.activeTurnId;
      if (!turnId || !ctx.running) return;
      ctx.running = false;
      ctx.activeTurnId = undefined;
      ctx.activeAssistantItemId = undefined;
      const state = ctx.turnOutcome;
      ctx.session = {
        ...ctx.session,
        status: "ready",
        activeTurnId: undefined,
        updatedAt: yield* nowIso,
        ...(ctx.turnError ? { lastError: ctx.turnError } : {}),
      };
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "turn.completed",
        turnId,
        payload: {
          state,
          stopReason: state === "cancelled" ? "aborted" : state === "failed" ? "error" : "stop",
          ...(ctx.turnError ? { errorMessage: ctx.turnError } : {}),
        },
      });
    });

  const openExtensionRequest = (ctx: PiSessionContext, envelope: PiRpcEnvelope) =>
    Effect.gen(function* () {
      const rpcId = readString(envelope, "id");
      const method = readString(envelope, "method");
      if (
        !rpcId ||
        (method !== "confirm" && method !== "select" && method !== "input" && method !== "editor")
      ) {
        return;
      }
      const requestId = ApprovalRequestId.make(rpcId);
      const runtimeRequestId = RuntimeRequestId.make(rpcId);
      if (method === "confirm") {
        ctx.pendingExtensionRequests.set(requestId, { rpcId, method });
        yield* offerRuntimeEvent({
          ...(yield* eventBase(ctx)),
          type: "request.opened",
          turnId: ctx.activeTurnId,
          requestId: runtimeRequestId,
          payload: {
            requestType: "unknown",
            detail: [readString(envelope, "title"), readString(envelope, "message")]
              .filter((value): value is string => value !== undefined)
              .join("\n\n"),
            args: envelope,
          },
          raw: { source: "pi.rpc", method: "extension_ui_request", payload: envelope },
        });
        return;
      }

      const questionId = "value";
      const requestedOptions =
        method === "select" && Array.isArray(envelope.options)
          ? envelope.options
              .filter(
                (entry): entry is string => typeof entry === "string" && entry.trim().length > 0,
              )
              .map((label) => ({ label, description: label }))
          : [];
      const requestOptions =
        requestedOptions.length > 0
          ? requestedOptions
          : [{ label: "Enter a response", description: "Provide a custom response." }];
      ctx.pendingExtensionRequests.set(requestId, { rpcId, method, questionId });
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "user-input.requested",
        turnId: ctx.activeTurnId,
        requestId: runtimeRequestId,
        payload: {
          questions: [
            {
              id: questionId,
              header: readString(envelope, "title") ?? "Pi request",
              question:
                readString(envelope, method === "editor" ? "prefill" : "placeholder") ??
                "Enter a response for Pi.",
              options: requestOptions,
              multiSelect: false,
            },
          ],
        },
        raw: { source: "pi.rpc", method: "extension_ui_request", payload: envelope },
      });
    });

  const processRpcEnvelope = (ctx: PiSessionContext, envelope: PiRpcEnvelope) =>
    Effect.gen(function* () {
      const type = readString(envelope, "type");
      if (!type) return;
      if (type === "extension_ui_request") {
        yield* openExtensionRequest(ctx, envelope);
        return;
      }
      if (type === "agent_start") {
        ctx.session = {
          ...ctx.session,
          status: "running",
          activeTurnId: ctx.activeTurnId,
          updatedAt: yield* nowIso,
        };
        return;
      }
      if (type === "agent_settled") {
        yield* completeTurn(ctx);
        return;
      }
      if (type === "message_start" && isRecord(envelope.message)) {
        if (envelope.message.role !== "assistant" || !ctx.activeTurnId) return;
        const itemId = RuntimeItemId.make(yield* randomId);
        ctx.activeAssistantItemId = itemId;
        yield* offerRuntimeEvent({
          ...(yield* eventBase(ctx)),
          type: "item.started",
          turnId: ctx.activeTurnId,
          itemId,
          payload: { itemType: "assistant_message", status: "inProgress" },
        });
        return;
      }
      if (type === "message_update" && isRecord(envelope.assistantMessageEvent)) {
        if (!ctx.activeTurnId) return;
        const update = envelope.assistantMessageEvent;
        const updateType = readString(update, "type");
        const delta = typeof update.delta === "string" ? update.delta : undefined;
        if (!delta || (updateType !== "text_delta" && updateType !== "thinking_delta")) return;
        yield* offerRuntimeEvent({
          ...(yield* eventBase(ctx)),
          type: "content.delta",
          turnId: ctx.activeTurnId,
          itemId: ctx.activeAssistantItemId,
          payload: {
            streamKind: updateType === "text_delta" ? "assistant_text" : "reasoning_text",
            delta,
            ...(typeof update.contentIndex === "number"
              ? { contentIndex: update.contentIndex }
              : {}),
          },
        });
        return;
      }
      if (type === "message_end" && isRecord(envelope.message)) {
        if (envelope.message.role !== "assistant" || !ctx.activeTurnId) return;
        const stopReason = readString(envelope.message, "stopReason");
        const errorMessage = readString(envelope.message, "errorMessage");
        if (stopReason === "aborted") ctx.turnOutcome = "cancelled";
        if (stopReason === "error") {
          ctx.turnOutcome = "failed";
          ctx.turnError = errorMessage ?? "Pi model request failed.";
        }
        if (ctx.activeAssistantItemId) {
          yield* offerRuntimeEvent({
            ...(yield* eventBase(ctx)),
            type: "item.completed",
            turnId: ctx.activeTurnId,
            itemId: ctx.activeAssistantItemId,
            payload: {
              itemType: "assistant_message",
              status: stopReason === "error" ? "failed" : "completed",
            },
          });
          ctx.activeAssistantItemId = undefined;
        }
        if (errorMessage) {
          yield* offerRuntimeEvent({
            ...(yield* eventBase(ctx)),
            type: "runtime.error",
            turnId: ctx.activeTurnId,
            payload: { message: errorMessage, class: "provider_error" },
          });
        }
        return;
      }
      if (type === "tool_execution_start") {
        const toolCallId = readString(envelope, "toolCallId");
        const toolName = readString(envelope, "toolName");
        if (!toolCallId || !toolName || !ctx.activeTurnId) return;
        ctx.toolOutputLengths.set(toolCallId, 0);
        yield* offerRuntimeEvent({
          ...(yield* eventBase(ctx)),
          type: "item.started",
          turnId: ctx.activeTurnId,
          itemId: RuntimeItemId.make(toolCallId),
          payload: {
            itemType: toolItemType(toolName),
            status: "inProgress",
            title: toolName,
            data: { args: envelope.args },
          },
        });
        return;
      }
      if (type === "tool_execution_update") {
        const toolCallId = readString(envelope, "toolCallId");
        if (!toolCallId || !ctx.activeTurnId) return;
        const text = resultText(envelope.partialResult);
        const previousLength = ctx.toolOutputLengths.get(toolCallId) ?? 0;
        ctx.toolOutputLengths.set(toolCallId, text.length);
        const delta = text.slice(previousLength);
        if (!delta) return;
        yield* offerRuntimeEvent({
          ...(yield* eventBase(ctx)),
          type: "content.delta",
          turnId: ctx.activeTurnId,
          itemId: RuntimeItemId.make(toolCallId),
          payload: {
            streamKind: "command_output",
            delta,
          },
        });
        return;
      }
      if (type === "tool_execution_end") {
        const toolCallId = readString(envelope, "toolCallId");
        const toolName = readString(envelope, "toolName");
        if (!toolCallId || !toolName || !ctx.activeTurnId) return;
        ctx.toolOutputLengths.delete(toolCallId);
        yield* offerRuntimeEvent({
          ...(yield* eventBase(ctx)),
          type: "item.completed",
          turnId: ctx.activeTurnId,
          itemId: RuntimeItemId.make(toolCallId),
          payload: {
            itemType: toolItemType(toolName),
            status: envelope.isError === true ? "failed" : "completed",
            title: toolName,
            data: { result: envelope.result },
          },
        });
      }
    });

  const processRpcEvent = (ctx: PiSessionContext, event: PiRpcEvent) =>
    Effect.gen(function* () {
      if (event._tag === "Envelope") {
        yield* processRpcEnvelope(ctx, event.value);
        return;
      }
      if (ctx.stopped) return;
      const message =
        event._tag === "ProtocolError"
          ? event.detail
          : `Pi RPC process exited unexpectedly with code ${event.exitCode}.`;
      ctx.turnOutcome = "failed";
      ctx.turnError = message;
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "runtime.error",
        turnId: ctx.activeTurnId,
        payload: { message, class: "transport_error" },
      });
      yield* completeTurn(ctx);
      ctx.stopped = true;
      ctx.session = {
        ...ctx.session,
        status: "error",
        activeTurnId: undefined,
        lastError: message,
        updatedAt: yield* nowIso,
      };
      yield* ctx.client.stop;
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "session.exited",
        payload: { reason: message, recoverable: true, exitKind: "error" },
      });
      sessions.delete(ctx.threadId);
      yield* Scope.close(ctx.scope, Exit.void).pipe(Effect.ignore, Effect.forkDetach);
    });

  const stopSessionInternal = (ctx: PiSessionContext) =>
    Effect.gen(function* () {
      const alreadyStopped = ctx.stopped;
      ctx.stopped = true;
      yield* ctx.client.stop;
      if (ctx.eventFiber) yield* Fiber.interrupt(ctx.eventFiber);
      yield* Scope.close(ctx.scope, Exit.void).pipe(Effect.ignore);
      sessions.delete(ctx.threadId);
      if (alreadyStopped) return;
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "session.exited",
        payload: { exitKind: "graceful" },
      });
    });

  const startSession: PiAdapterShape["startSession"] = (input) =>
    Effect.gen(function* () {
      if (input.provider !== undefined && input.provider !== PROVIDER) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "startSession",
          issue: `Expected provider '${PROVIDER}' but received '${input.provider}'.`,
        });
      }
      if (input.runtimeMode !== "full-access") {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "startSession",
          issue: "Pi currently supports only runtimeMode 'full-access'.",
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
      if (existing) yield* stopSessionInternal(existing);

      const sessionScope = yield* Scope.make("sequential");
      let sessionScopeTransferred = false;
      yield* Effect.addFinalizer(() =>
        sessionScopeTransferred ? Effect.void : Scope.close(sessionScope, Exit.void),
      );
      const resume = parseResumeCursor(input.resumeCursor);
      const client = yield* makePiRpcClient({
        binaryPath: settings.binaryPath,
        cwd: input.cwd.trim(),
        environment: options?.environment,
        launchArgs: settings.launchArgs,
        ...(resume ? { sessionFile: resume.sessionFile } : {}),
      }).pipe(
        Effect.provideService(Crypto.Crypto, crypto),
        Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, childProcessSpawner),
        Effect.provideService(Scope.Scope, sessionScope),
        Effect.mapError(
          (error) =>
            new ProviderAdapterProcessError({
              provider: PROVIDER,
              threadId: input.threadId,
              detail: error.message,
              cause: error,
            }),
        ),
      );
      let state = yield* client.getState.pipe(
        Effect.mapError((error) => toRequestError("get_state", error)),
        Effect.onError(() => Scope.close(sessionScope, Exit.void)),
      );
      const requestedSelection =
        input.modelSelection?.instanceId === boundInstanceId ? input.modelSelection : undefined;
      const requestedModel = parsePiModelSlug(requestedSelection?.model);
      if (
        requestedSelection?.model !== undefined &&
        requestedSelection.model !== "default" &&
        !requestedModel
      ) {
        yield* Scope.close(sessionScope, Exit.void).pipe(Effect.ignore);
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "startSession",
          issue: `Pi model '${requestedSelection.model}' must use the 'provider/model' form.`,
        });
      }
      if (requestedModel) {
        yield* client
          .send({
            type: "set_model",
            provider: requestedModel.provider,
            modelId: requestedModel.id,
          })
          .pipe(
            Effect.mapError((error) => toRequestError("set_model", error)),
            Effect.onError(() => Scope.close(sessionScope, Exit.void)),
          );
        state = yield* client.getState.pipe(
          Effect.mapError((error) => toRequestError("get_state", error)),
        );
      }

      const createdAt = yield* nowIso;
      const resumeCursor = state.sessionFile
        ? { schemaVersion: PI_RESUME_VERSION, sessionFile: state.sessionFile }
        : undefined;
      const session: ProviderSession = {
        provider: PROVIDER,
        providerInstanceId: boundInstanceId,
        status: "ready",
        runtimeMode: "full-access",
        cwd: input.cwd.trim(),
        model: piModelSlug(state.model) ?? requestedSelection?.model ?? "default",
        threadId: input.threadId,
        ...(resumeCursor ? { resumeCursor } : {}),
        createdAt,
        updatedAt: createdAt,
      };
      const ctx: PiSessionContext = {
        threadId: input.threadId,
        scope: sessionScope,
        client,
        eventFiber: undefined,
        session,
        activeTurnId: undefined,
        activeAssistantItemId: undefined,
        running: false,
        stopped: false,
        turnOutcome: "completed",
        turnError: undefined,
        toolOutputLengths: new Map(),
        pendingExtensionRequests: new Map(),
      };
      ctx.eventFiber = yield* Stream.runForEach(client.events, (event) =>
        processRpcEvent(ctx, event),
      ).pipe(
        Effect.catchCause((cause) => Effect.logError("Pi RPC event processing failed", { cause })),
        Effect.forkIn(sessionScope),
      );
      sessions.set(input.threadId, ctx);
      sessionScopeTransferred = true;

      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "session.started",
        payload: { resume: resumeCursor },
      });
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "session.state.changed",
        payload: { state: "ready", reason: "Pi RPC session ready" },
      });
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "thread.started",
        payload: { providerThreadId: state.sessionId },
      });
      return session;
    }).pipe(Effect.scoped);

  const sendTurn: PiAdapterShape["sendTurn"] = (input) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(input.threadId);
      const steering = ctx.running;
      const turnId = steering && ctx.activeTurnId ? ctx.activeTurnId : TurnId.make(yield* randomId);
      const selection =
        input.modelSelection?.instanceId === boundInstanceId ? input.modelSelection : undefined;
      const requestedModel = parsePiModelSlug(selection?.model);
      if (selection?.model !== undefined && selection.model !== "default" && !requestedModel) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "sendTurn",
          issue: `Pi model '${selection.model}' must use the 'provider/model' form.`,
        });
      }
      if (requestedModel && selection?.model !== ctx.session.model) {
        yield* ctx.client
          .send({
            type: "set_model",
            provider: requestedModel.provider,
            modelId: requestedModel.id,
          })
          .pipe(Effect.mapError((error) => toRequestError("set_model", error)));
      }

      const images: Array<{ type: "image"; data: string; mimeType: string }> = [];
      for (const attachment of input.attachments ?? []) {
        const path = resolveAttachmentPath({
          attachmentsDir: serverConfig.attachmentsDir,
          attachment,
        });
        if (!path) {
          return yield* new ProviderAdapterRequestError({
            provider: PROVIDER,
            method: "prompt",
            detail: `Invalid attachment id '${attachment.id}'.`,
          });
        }
        const bytes = yield* fileSystem.readFile(path).pipe(
          Effect.mapError(
            (cause) =>
              new ProviderAdapterRequestError({
                provider: PROVIDER,
                method: "prompt",
                detail: cause.message,
                cause,
              }),
          ),
        );
        images.push({
          type: "image",
          data: Buffer.from(bytes).toString("base64"),
          mimeType: attachment.mimeType,
        });
      }

      ctx.running = true;
      ctx.activeTurnId = turnId;
      ctx.turnOutcome = "completed";
      ctx.turnError = undefined;
      ctx.session = {
        ...ctx.session,
        status: "running",
        activeTurnId: turnId,
        model: selection?.model ?? ctx.session.model,
        updatedAt: yield* nowIso,
      };
      if (!steering) {
        yield* offerRuntimeEvent({
          ...(yield* eventBase(ctx)),
          type: "turn.started",
          turnId,
          payload: { model: ctx.session.model },
        });
      }
      yield* ctx.client
        .send({
          type: "prompt",
          message: input.input?.trim() ?? "",
          ...(images.length > 0 ? { images } : {}),
          ...(steering ? { streamingBehavior: "steer" } : {}),
        })
        .pipe(
          Effect.mapError((error) => toRequestError("prompt", error)),
          Effect.tapError((error) => {
            ctx.turnOutcome = "failed";
            ctx.turnError = error.message;
            return completeTurn(ctx);
          }),
        );
      return { threadId: input.threadId, turnId, resumeCursor: ctx.session.resumeCursor };
    });

  const interruptTurn: PiAdapterShape["interruptTurn"] = (threadId) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      ctx.turnOutcome = "cancelled";
      yield* ctx.client
        .send({ type: "abort" })
        .pipe(Effect.mapError((error) => toRequestError("abort", error)));
    });

  const respondToRequest: PiAdapterShape["respondToRequest"] = (threadId, requestId, decision) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      const pending = ctx.pendingExtensionRequests.get(requestId);
      if (!pending || pending.method !== "confirm") {
        return yield* new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "extension_ui_response",
          detail: `Unknown Pi confirmation request '${requestId}'.`,
        });
      }
      const confirmed = decision === "accept" || decision === "acceptForSession";
      yield* ctx.client
        .write({ type: "extension_ui_response", id: pending.rpcId, confirmed })
        .pipe(Effect.mapError((error) => toRequestError("extension_ui_response", error)));
      ctx.pendingExtensionRequests.delete(requestId);
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "request.resolved",
        turnId: ctx.activeTurnId,
        requestId: RuntimeRequestId.make(requestId),
        payload: { requestType: "unknown", decision },
      });
    });

  const respondToUserInput: PiAdapterShape["respondToUserInput"] = (threadId, requestId, answers) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      const pending = ctx.pendingExtensionRequests.get(requestId);
      if (!pending || pending.method === "confirm" || !pending.questionId) {
        return yield* new ProviderAdapterRequestError({
          provider: PROVIDER,
          method: "extension_ui_response",
          detail: `Unknown Pi user-input request '${requestId}'.`,
        });
      }
      const value = extensionAnswer(answers, pending.questionId);
      if (!value) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "respondToUserInput",
          issue: "Pi user-input response must contain a non-empty value.",
        });
      }
      yield* ctx.client
        .write({ type: "extension_ui_response", id: pending.rpcId, value })
        .pipe(Effect.mapError((error) => toRequestError("extension_ui_response", error)));
      ctx.pendingExtensionRequests.delete(requestId);
      yield* offerRuntimeEvent({
        ...(yield* eventBase(ctx)),
        type: "user-input.resolved",
        turnId: ctx.activeTurnId,
        requestId: RuntimeRequestId.make(requestId),
        payload: { answers },
      });
    });

  const readThread: PiAdapterShape["readThread"] = (threadId) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      const response = yield* ctx.client
        .send({ type: "get_tree" })
        .pipe(Effect.mapError((error) => toRequestError("get_tree", error)));
      return {
        threadId,
        turns: userMessageEntries(response).flatMap((entry) =>
          typeof entry.id === "string" ? [{ id: TurnId.make(entry.id), items: [entry] }] : [],
        ),
      };
    });

  const rollbackThread: PiAdapterShape["rollbackThread"] = (threadId, numTurns) =>
    Effect.gen(function* () {
      const ctx = yield* requireSession(threadId);
      if (!Number.isInteger(numTurns) || numTurns < 1) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "rollbackThread",
          issue: "numTurns must be an integer >= 1.",
        });
      }
      if (ctx.running) {
        return yield* new ProviderAdapterValidationError({
          provider: PROVIDER,
          operation: "rollbackThread",
          issue: "Cannot roll back Pi while a turn is running.",
        });
      }
      const tree = yield* ctx.client
        .send({ type: "get_tree" })
        .pipe(Effect.mapError((error) => toRequestError("get_tree", error)));
      const entries = userMessageEntries(tree);
      const target = entries[Math.max(0, entries.length - numTurns)];
      if (!target || typeof target.id !== "string") return yield* readThread(threadId);
      yield* ctx.client
        .send({ type: "fork", entryId: target.id })
        .pipe(Effect.mapError((error) => toRequestError("fork", error)));
      const state = yield* ctx.client.getState.pipe(
        Effect.mapError((error) => toRequestError("get_state", error)),
      );
      if (state.sessionFile) {
        ctx.session = {
          ...ctx.session,
          resumeCursor: { schemaVersion: PI_RESUME_VERSION, sessionFile: state.sessionFile },
          updatedAt: yield* nowIso,
        };
      }
      return yield* readThread(threadId);
    });

  const stopSession: PiAdapterShape["stopSession"] = (threadId) =>
    Effect.flatMap(requireSession(threadId), stopSessionInternal);
  const listSessions: PiAdapterShape["listSessions"] = () =>
    Effect.sync(() =>
      Array.from(sessions.values())
        .filter((ctx) => !ctx.stopped)
        .map((ctx) => ({ ...ctx.session })),
    );
  const hasSession: PiAdapterShape["hasSession"] = (threadId) =>
    Effect.sync(() => {
      const ctx = sessions.get(threadId);
      return ctx !== undefined && !ctx.stopped;
    });
  const stopAll: PiAdapterShape["stopAll"] = () =>
    Effect.forEach(Array.from(sessions.values()), stopSessionInternal, { discard: true });

  yield* Effect.addFinalizer(() =>
    stopAll().pipe(
      Effect.catchCause((cause) =>
        Effect.logError("Failed to stop Pi adapter sessions", { cause }),
      ),
      Effect.andThen(PubSub.shutdown(runtimeEventPubSub)),
    ),
  );

  return {
    provider: PROVIDER,
    capabilities: { sessionModelSwitch: "in-session" },
    startSession,
    sendTurn,
    interruptTurn,
    respondToRequest,
    respondToUserInput,
    stopSession,
    listSessions,
    hasSession,
    readThread,
    rollbackThread,
    stopAll,
    streamEvents: Stream.fromPubSub(runtimeEventPubSub),
  } satisfies PiAdapterShape;
});
