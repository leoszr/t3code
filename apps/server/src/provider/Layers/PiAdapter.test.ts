// @effect-diagnostics nodeBuiltinImport:off
import * as NodeFSP from "node:fs/promises";
import * as NodeOS from "node:os";
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import {
  PiSettings,
  ProviderDriverKind,
  ProviderInstanceId,
  ThreadId,
  type ProviderRuntimeEvent,
} from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Fiber from "effect/Fiber";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";

import { ServerConfig } from "../../config.ts";
import type { PiAdapterShape } from "../Services/PiAdapter.ts";
import { makePiAdapter } from "./PiAdapter.ts";

const decodePiSettings = Schema.decodeSync(PiSettings);
const __dirname = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const mockRpcPath = NodePath.join(__dirname, "../testFixtures/piRpcMock.mjs");
const shutdownMarkerPath = NodePath.join(NodeOS.tmpdir(), `pi-rpc-shutdown-${process.pid}`);

class PiAdapter extends Context.Service<PiAdapter, PiAdapterShape>()(
  "t3/provider/Layers/PiAdapter.test/PiAdapter",
) {}

const layer = it.layer(
  Layer.effect(
    PiAdapter,
    makePiAdapter(
      decodePiSettings({
        binaryPath: "node",
        launchArgs: mockRpcPath,
      }),
      {
        environment: { ...process.env, PI_MOCK_SHUTDOWN_FILE: shutdownMarkerPath },
      },
    ),
  ).pipe(
    Layer.provideMerge(
      ServerConfig.layerTest(process.cwd(), { prefix: "t3code-pi-adapter-test-" }),
    ),
    Layer.provideMerge(NodeServices.layer),
  ),
);

function collectThroughTurnCompletion(adapter: PiAdapterShape) {
  return adapter.streamEvents.pipe(
    Stream.takeUntil((event) => event.type === "turn.completed"),
    Stream.runCollect,
    Effect.forkChild,
  );
}

layer("PiAdapter", (it) => {
  it.effect("maps start, prompt, stream, resume and shutdown", () =>
    Effect.gen(function* () {
      const adapter = yield* PiAdapter;
      const threadId = ThreadId.make("pi-lifecycle");
      yield* Effect.promise(() => NodeFSP.rm(shutdownMarkerPath, { force: true }));
      const eventsFiber = yield* collectThroughTurnCompletion(adapter);
      const session = yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("pi"),
        providerInstanceId: ProviderInstanceId.make("pi"),
        cwd: process.cwd(),
        modelSelection: { instanceId: ProviderInstanceId.make("pi"), model: "default" },
        runtimeMode: "full-access",
      });

      assert.equal(session.status, "ready");
      assert.deepStrictEqual(session.resumeCursor, {
        schemaVersion: 1,
        sessionFile: "/tmp/pi-rpc-mock-session.jsonl",
      });
      yield* adapter.sendTurn({ threadId, input: "hello", attachments: [] });

      const events = Array.from(yield* Fiber.join(eventsFiber));
      assert.deepStrictEqual(
        events.map((event: ProviderRuntimeEvent) => event.type),
        [
          "session.started",
          "session.state.changed",
          "thread.started",
          "turn.started",
          "item.started",
          "content.delta",
          "item.completed",
          "turn.completed",
        ],
      );
      const delta = events.find((event) => event.type === "content.delta");
      assert.equal(
        delta?.type === "content.delta" ? delta.payload.delta : undefined,
        "hello from pi",
      );

      yield* adapter.stopSession(threadId);
      assert.equal(
        yield* Effect.promise(() => NodeFSP.readFile(shutdownMarkerPath, "utf8")),
        "stopped",
      );
      const resumed = yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("pi"),
        providerInstanceId: ProviderInstanceId.make("pi"),
        cwd: process.cwd(),
        resumeCursor: session.resumeCursor,
        runtimeMode: "full-access",
      });
      assert.deepStrictEqual(resumed.resumeCursor, session.resumeCursor);
      yield* adapter.stopSession(threadId);
      assert.equal(yield* adapter.hasSession(threadId), false);
    }),
  );

  it.effect("maps abort to a cancelled terminal turn", () =>
    Effect.gen(function* () {
      const adapter = yield* PiAdapter;
      const threadId = ThreadId.make("pi-abort");
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("pi"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });
      const eventsFiber = yield* collectThroughTurnCompletion(adapter);
      yield* adapter.sendTurn({ threadId, input: "wait", attachments: [] });
      yield* adapter.interruptTurn(threadId);
      const completed = Array.from(yield* Fiber.join(eventsFiber)).find(
        (event) => event.type === "turn.completed",
      );
      assert.equal(
        completed?.type === "turn.completed" ? completed.payload.state : undefined,
        "cancelled",
      );
      yield* adapter.stopSession(threadId);
    }),
  );

  it.effect("streams only new tool output instead of repeated accumulated output", () =>
    Effect.gen(function* () {
      const adapter = yield* PiAdapter;
      const threadId = ThreadId.make("pi-tool-stream");
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("pi"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });
      const eventsFiber = yield* collectThroughTurnCompletion(adapter);
      yield* adapter.sendTurn({ threadId, input: "tool", attachments: [] });
      const deltas = Array.from(yield* Fiber.join(eventsFiber)).flatMap((event) =>
        event.type === "content.delta" ? [event.payload.delta] : [],
      );
      assert.deepStrictEqual(deltas, ["one", "two"]);
      yield* adapter.stopSession(threadId);
    }),
  );

  it.effect("fails the active turn and session when Pi exits unexpectedly", () =>
    Effect.gen(function* () {
      const adapter = yield* PiAdapter;
      const threadId = ThreadId.make("pi-process-exit");
      yield* adapter.startSession({
        threadId,
        provider: ProviderDriverKind.make("pi"),
        cwd: process.cwd(),
        runtimeMode: "full-access",
      });
      const eventsFiber = yield* adapter.streamEvents.pipe(
        Stream.takeUntil((event) => event.type === "session.exited"),
        Stream.runCollect,
        Effect.forkChild,
      );
      yield* adapter.sendTurn({ threadId, input: "crash", attachments: [] });
      const events = Array.from(yield* Fiber.join(eventsFiber));
      const completed = events.find((event) => event.type === "turn.completed");
      assert.equal(
        completed?.type === "turn.completed" ? completed.payload.state : undefined,
        "failed",
      );
      assert.equal(events.at(-1)?.type, "session.exited");
      assert.equal(yield* adapter.hasSession(threadId), false);
    }),
  );

  it.effect("rejects non-full-access sessions before spawning Pi", () =>
    Effect.gen(function* () {
      const adapter = yield* PiAdapter;
      const result = yield* Effect.result(
        adapter.startSession({
          threadId: ThreadId.make("pi-supervised"),
          provider: ProviderDriverKind.make("pi"),
          cwd: process.cwd(),
          runtimeMode: "approval-required",
        }),
      );
      assert.equal(result._tag, "Failure");
      if (result._tag === "Failure") {
        assert.equal(result.failure._tag, "ProviderAdapterValidationError");
        assert.match(result.failure.message, /full-access/);
      }
    }),
  );
});
