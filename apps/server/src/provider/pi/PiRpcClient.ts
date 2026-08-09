import { tokenizeCliArgs } from "@t3tools/shared/cliArgs";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as Cause from "effect/Cause";
import * as Crypto from "effect/Crypto";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Queue from "effect/Queue";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Semaphore from "effect/Semaphore";
import * as Stream from "effect/Stream";
import * as Ndjson from "effect/unstable/encoding/Ndjson";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";

const RpcEnvelope = Schema.Record(Schema.String, Schema.Unknown);
const decodeRpcEnvelope = Schema.decodeUnknownEffect(RpcEnvelope);
const encodeRpcEnvelope = Schema.encodeUnknownEffect(Schema.fromJsonString(RpcEnvelope));

export type PiRpcEnvelope = typeof RpcEnvelope.Type;

export interface PiRpcModel {
  readonly provider: string;
  readonly id: string;
  readonly name?: string | undefined;
  readonly reasoning?: boolean | undefined;
  readonly input?: ReadonlyArray<string> | undefined;
}

export interface PiRpcState {
  readonly model?: PiRpcModel | undefined;
  readonly thinkingLevel?: string | undefined;
  readonly isStreaming: boolean;
  readonly sessionFile?: string | undefined;
  readonly sessionId: string;
}

export type PiRpcEvent =
  | { readonly _tag: "Envelope"; readonly value: PiRpcEnvelope }
  | { readonly _tag: "ProcessExited"; readonly exitCode: number }
  | { readonly _tag: "ProtocolError"; readonly detail: string };

export class PiRpcError extends Schema.TaggedErrorClass<PiRpcError>()("PiRpcError", {
  operation: Schema.String,
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Pi RPC ${this.operation} failed: ${this.detail}`;
  }
}

export interface PiRpcClient {
  readonly send: (
    command: Readonly<Record<string, unknown>> & { readonly type: string },
  ) => Effect.Effect<PiRpcEnvelope, PiRpcError>;
  readonly write: (
    command: Readonly<Record<string, unknown>> & { readonly type: string },
  ) => Effect.Effect<void, PiRpcError>;
  readonly getState: Effect.Effect<PiRpcState, PiRpcError>;
  readonly getAvailableModels: Effect.Effect<ReadonlyArray<PiRpcModel>, PiRpcError>;
  readonly events: Stream.Stream<PiRpcEvent>;
  readonly stop: Effect.Effect<void>;
}

export interface PiRpcClientOptions {
  readonly binaryPath: string;
  readonly cwd: string;
  readonly environment?: NodeJS.ProcessEnv | undefined;
  readonly launchArgs?: string | undefined;
  readonly sessionFile?: string | undefined;
  readonly noSession?: boolean | undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function readString(record: Record<string, unknown>, key: string): string | undefined {
  const value = record[key];
  return typeof value === "string" && value.trim().length > 0 ? value : undefined;
}

function readModel(value: unknown): PiRpcModel | undefined {
  if (!isRecord(value)) return undefined;
  const provider = readString(value, "provider");
  const id = readString(value, "id");
  if (!provider || !id) return undefined;
  const name = readString(value, "name");
  const input = Array.isArray(value.input)
    ? value.input.filter((entry): entry is string => typeof entry === "string")
    : undefined;
  return {
    provider,
    id,
    ...(name ? { name } : {}),
    ...(typeof value.reasoning === "boolean" ? { reasoning: value.reasoning } : {}),
    ...(input ? { input } : {}),
  };
}

function decodeState(response: PiRpcEnvelope): Effect.Effect<PiRpcState, PiRpcError> {
  const data = response.data;
  if (!isRecord(data)) {
    return Effect.fail(
      new PiRpcError({ operation: "get_state", detail: "Response did not include state data." }),
    );
  }
  const sessionId = readString(data, "sessionId");
  if (!sessionId) {
    return Effect.fail(
      new PiRpcError({ operation: "get_state", detail: "Response did not include a session id." }),
    );
  }
  return Effect.succeed({
    model: readModel(data.model),
    thinkingLevel: readString(data, "thinkingLevel"),
    isStreaming: data.isStreaming === true,
    sessionFile: readString(data, "sessionFile"),
    sessionId,
  });
}

function decodeModels(
  response: PiRpcEnvelope,
): Effect.Effect<ReadonlyArray<PiRpcModel>, PiRpcError> {
  const data = response.data;
  if (!isRecord(data) || !Array.isArray(data.models)) {
    return Effect.fail(
      new PiRpcError({
        operation: "get_available_models",
        detail: "Response did not include a model list.",
      }),
    );
  }
  return Effect.succeed(
    data.models.map(readModel).filter((model): model is PiRpcModel => model !== undefined),
  );
}

export const makePiRpcClient = Effect.fn("makePiRpcClient")(function* (
  options: PiRpcClientOptions,
): Effect.fn.Return<
  PiRpcClient,
  PiRpcError,
  ChildProcessSpawner.ChildProcessSpawner | Crypto.Crypto | Scope.Scope
> {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const crypto = yield* Crypto.Crypto;
  const scope = yield* Scope.Scope;
  const eventQueue = yield* Queue.unbounded<PiRpcEvent>();
  const writeMutex = yield* Semaphore.make(1);
  const stoppedRef = yield* Ref.make(false);
  const pending = new Map<string, Deferred.Deferred<PiRpcEnvelope, PiRpcError>>();

  const rpcArgs = [
    ...tokenizeCliArgs(options.launchArgs),
    "--mode",
    "rpc",
    ...(options.noSession ? ["--no-session"] : []),
    ...(options.sessionFile ? ["--session", options.sessionFile] : []),
  ];
  const environment = options.environment ?? process.env;
  const spawnCommand = yield* resolveSpawnCommand(options.binaryPath, rpcArgs, {
    env: environment,
    extendEnv: options.environment === undefined,
  }).pipe(
    Effect.mapError(
      (cause) =>
        new PiRpcError({
          operation: "spawn",
          detail: `Could not resolve '${options.binaryPath}'.`,
          cause,
        }),
    ),
  );
  const child = yield* spawner
    .spawn(
      ChildProcess.make(spawnCommand.command, spawnCommand.args, {
        cwd: options.cwd,
        env: environment,
        extendEnv: options.environment === undefined,
        shell: spawnCommand.shell,
        stdin: { stream: "pipe", endOnDone: false },
        stdout: "pipe",
        stderr: "pipe",
        killSignal: "SIGTERM",
        forceKillAfter: "2 seconds",
      }),
    )
    .pipe(
      Effect.provideService(Scope.Scope, scope),
      Effect.mapError(
        (cause) =>
          new PiRpcError({
            operation: "spawn",
            detail: `Could not start '${options.binaryPath} --mode rpc'.`,
            cause,
          }),
      ),
    );

  const failPending = (error: PiRpcError) =>
    Effect.gen(function* () {
      const entries = Array.from(pending.values());
      pending.clear();
      yield* Effect.forEach(
        entries,
        (deferred) => Deferred.fail(deferred, error).pipe(Effect.ignore),
        {
          discard: true,
        },
      );
    });

  const handleEnvelope = (envelope: PiRpcEnvelope) =>
    Effect.gen(function* () {
      if (envelope.type === "response" && typeof envelope.id === "string") {
        const deferred = pending.get(envelope.id);
        if (deferred) {
          pending.delete(envelope.id);
          if (envelope.success === false) {
            yield* Deferred.fail(
              deferred,
              new PiRpcError({
                operation:
                  typeof envelope.command === "string" ? envelope.command : "unknown-command",
                detail:
                  typeof envelope.error === "string" ? envelope.error : "Pi rejected the command.",
              }),
            );
          } else {
            yield* Deferred.succeed(deferred, envelope);
          }
          return;
        }
      }
      yield* Queue.offer(eventQueue, { _tag: "Envelope", value: envelope });
    });

  yield* child.stdout.pipe(
    Stream.pipeThroughChannel(Ndjson.decode({ ignoreEmptyLines: true })),
    Stream.mapEffect((value) =>
      decodeRpcEnvelope(value).pipe(
        Effect.mapError(
          (cause) =>
            new PiRpcError({
              operation: "decode",
              detail: "Pi emitted an invalid JSONL envelope.",
              cause,
            }),
        ),
      ),
    ),
    Stream.runForEach(handleEnvelope),
    Effect.catchCause((cause) => {
      const error = new PiRpcError({
        operation: "read",
        detail: `Pi RPC output stream failed: ${Cause.pretty(cause)}`,
        cause,
      });
      return failPending(error).pipe(
        Effect.andThen(Queue.offer(eventQueue, { _tag: "ProtocolError", detail: error.message })),
        Effect.asVoid,
      );
    }),
    Effect.forkScoped,
  );

  yield* child.stderr.pipe(Stream.runDrain, Effect.ignore, Effect.forkScoped);

  yield* child.exitCode.pipe(
    Effect.flatMap((exitCode) =>
      Effect.gen(function* () {
        const code = Number(exitCode);
        yield* failPending(
          new PiRpcError({
            operation: "process",
            detail: `Pi RPC exited with code ${code}.`,
          }),
        );
        yield* Queue.offer(eventQueue, { _tag: "ProcessExited", exitCode: code });
      }),
    ),
    Effect.catchCause((cause) =>
      Queue.offer(eventQueue, {
        _tag: "ProtocolError",
        detail: `Could not observe Pi RPC exit: ${Cause.pretty(cause)}`,
      }).pipe(Effect.asVoid),
    ),
    Effect.forkScoped,
  );

  const write: PiRpcClient["write"] = (command) =>
    writeMutex.withPermits(1)(
      Effect.gen(function* () {
        if (yield* Ref.get(stoppedRef)) {
          return yield* new PiRpcError({
            operation: command.type,
            detail: "Pi RPC process is stopped.",
          });
        }
        const encoded = yield* encodeRpcEnvelope(command).pipe(
          Effect.mapError(
            (cause) =>
              new PiRpcError({
                operation: command.type,
                detail: "Could not encode the Pi RPC command.",
                cause,
              }),
          ),
        );
        yield* Stream.run(Stream.encodeText(Stream.make(`${encoded}\n`)), child.stdin).pipe(
          Effect.mapError(
            (cause) =>
              new PiRpcError({
                operation: command.type,
                detail: "Could not write the command to Pi stdin.",
                cause,
              }),
          ),
        );
      }),
    );

  const send: PiRpcClient["send"] = (command) =>
    Effect.gen(function* () {
      const id = yield* crypto.randomUUIDv4.pipe(
        Effect.mapError(
          (cause) =>
            new PiRpcError({
              operation: command.type,
              detail: "Could not allocate an RPC request id.",
              cause,
            }),
        ),
      );
      const deferred = yield* Deferred.make<PiRpcEnvelope, PiRpcError>();
      pending.set(id, deferred);
      yield* write({ ...command, id }).pipe(
        Effect.tapError(() => Effect.sync(() => pending.delete(id))),
      );
      return yield* Deferred.await(deferred).pipe(
        Effect.ensuring(Effect.sync(() => pending.delete(id))),
      );
    });

  const stop = Effect.gen(function* () {
    const alreadyStopped = yield* Ref.getAndSet(stoppedRef, true);
    if (alreadyStopped) return;
    yield* failPending(
      new PiRpcError({ operation: "stop", detail: "Pi RPC process was stopped." }),
    );
    yield* child.kill({ killSignal: "SIGTERM", forceKillAfter: "2 seconds" }).pipe(Effect.ignore);
  });

  yield* Effect.addFinalizer(() => stop.pipe(Effect.andThen(Queue.shutdown(eventQueue))));

  return {
    send,
    write,
    getState: send({ type: "get_state" }).pipe(Effect.flatMap(decodeState)),
    getAvailableModels: send({ type: "get_available_models" }).pipe(Effect.flatMap(decodeModels)),
    events: Stream.fromQueue(eventQueue),
    stop,
  } satisfies PiRpcClient;
});

export function piModelSlug(model: PiRpcModel | undefined): string | undefined {
  return model ? `${model.provider}/${model.id}` : undefined;
}

export function parsePiModelSlug(slug: string | undefined): PiRpcModel | undefined {
  if (!slug || slug === "default") return undefined;
  const separator = slug.indexOf("/");
  if (separator <= 0 || separator === slug.length - 1) return undefined;
  return {
    provider: slug.slice(0, separator),
    id: slug.slice(separator + 1),
  };
}
