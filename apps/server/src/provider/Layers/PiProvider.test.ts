// @effect-diagnostics nodeBuiltinImport:off
import * as NodePath from "node:path";
import * as NodeURL from "node:url";

import * as NodeServices from "@effect/platform-node/NodeServices";
import { describe, expect, it } from "@effect/vitest";
import { PiSettings } from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import { buildInitialPiProviderSnapshot, checkPiProviderStatus } from "./PiProvider.ts";

const decodePiSettings = Schema.decodeSync(PiSettings);
const __dirname = NodePath.dirname(NodeURL.fileURLToPath(import.meta.url));
const mockRpcPath = NodePath.join(__dirname, "../testFixtures/piRpcMock.mjs");

describe("buildInitialPiProviderSnapshot", () => {
  it.effect("returns a disabled snapshot when the instance is disabled", () =>
    Effect.gen(function* () {
      const snapshot = yield* buildInitialPiProviderSnapshot(decodePiSettings({ enabled: false }));
      expect(snapshot.status).toBe("disabled");
      expect(snapshot.installed).toBe(false);
    }),
  );
});

it.layer(NodeServices.layer)("checkPiProviderStatus", (it) => {
  it.effect(
    "allows a slow on-demand Pi wrapper to finish its version probe",
    () =>
      Effect.gen(function* () {
        const snapshot = yield* checkPiProviderStatus(
          decodePiSettings({ binaryPath: mockRpcPath }),
          { ...process.env, PI_MOCK_VERSION_DELAY_MS: "4250" },
        );
        expect(snapshot.status).toBe("ready");
        expect(snapshot.version).toBe("0.84.1");
      }),
    15_000,
  );

  it.effect("discovers the active Pi RPC model", () =>
    Effect.gen(function* () {
      const snapshot = yield* checkPiProviderStatus(
        decodePiSettings({
          binaryPath: "node",
          launchArgs: mockRpcPath,
        }),
      );
      expect(snapshot.status).toBe("ready");
      expect(snapshot.installed).toBe(true);
      expect(snapshot.auth.status).toBe("authenticated");
      expect(snapshot.models).toEqual([
        expect.objectContaining({
          slug: "mock/model-1",
          name: "Mock Model",
          isDefault: true,
        }),
      ]);
    }),
  );
});
