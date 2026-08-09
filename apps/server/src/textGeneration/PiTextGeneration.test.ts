// @effect-diagnostics nodeBuiltinImport:off
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { expect, it } from "@effect/vitest";
import { PiSettings, ProviderInstanceId } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { makePiTextGeneration } from "./PiTextGeneration.ts";

const decodePiSettings = Schema.decodeSync(PiSettings);
const __dirname = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const mockRpcPath = NodePath.join(__dirname, "../provider/testFixtures/piRpcMock.mjs");

it.layer(NodeServices.layer)("PiTextGeneration", (it) => {
  it.effect("generates a thread title through an ephemeral RPC session", () =>
    Effect.gen(function* () {
      const textGeneration = yield* makePiTextGeneration(
        decodePiSettings({ binaryPath: "node", launchArgs: mockRpcPath }),
      );
      const result = yield* textGeneration.generateThreadTitle({
        cwd: process.cwd(),
        message: "Add Pi support",
        modelSelection: {
          instanceId: ProviderInstanceId.make("pi"),
          model: "default",
        },
      });
      expect(result).toEqual({ title: "Pi generated title" });
    }),
  );
});
