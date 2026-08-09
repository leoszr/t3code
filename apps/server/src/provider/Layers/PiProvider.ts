import {
  type ModelCapabilities,
  type PiSettings,
  type ServerProviderModel,
} from "@t3tools/contracts";
import { createModelCapabilities } from "@t3tools/shared/model";
import { resolveSpawnCommand } from "@t3tools/shared/shell";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import { ChildProcess } from "effect/unstable/process";

import {
  buildServerProvider,
  isCommandMissingCause,
  parseGenericCliVersion,
  spawnAndCollect,
  type ServerProviderDraft,
} from "../providerSnapshot.ts";
import { makePiRpcClient, piModelSlug, type PiRpcModel } from "../pi/PiRpcClient.ts";

const PI_PRESENTATION = {
  displayName: "Pi",
  badgeLabel: "Early Access",
  showInteractionModeToggle: false,
  requiresNewThreadForModelChange: false,
} as const;
const EMPTY_CAPABILITIES: ModelCapabilities = createModelCapabilities({ optionDescriptors: [] });
// Pi may be installed through an on-demand npm wrapper. Its first invocation
// resolves the package before launching the CLI, which can exceed the generic
// four-second provider probe timeout even when the CLI is healthy.
const VERSION_PROBE_TIMEOUT_MS = 10_000;
const RPC_PROBE_TIMEOUT_MS = 15_000;

const DEFAULT_MODEL: ServerProviderModel = {
  slug: "default",
  name: "Pi default model",
  isCustom: false,
  isDefault: true,
  capabilities: EMPTY_CAPABILITIES,
};

function toServerModels(
  models: ReadonlyArray<PiRpcModel>,
  currentModel: PiRpcModel | undefined,
): ReadonlyArray<ServerProviderModel> {
  const currentSlug = piModelSlug(currentModel);
  const seen = new Set<string>();
  const result: ServerProviderModel[] = [];
  for (const model of currentModel ? [currentModel, ...models] : models) {
    const slug = piModelSlug(model);
    if (!slug || seen.has(slug)) continue;
    seen.add(slug);
    result.push({
      slug,
      name: model.name?.trim() || slug,
      subProvider: model.provider,
      isCustom: false,
      ...(slug === currentSlug ? { isDefault: true } : {}),
      capabilities: EMPTY_CAPABILITIES,
    });
  }
  if (result.length > 0 && !result.some((model) => model.isDefault)) {
    result[0] = { ...result[0]!, isDefault: true };
  }
  return result.length > 0 ? result : [DEFAULT_MODEL];
}

export function buildInitialPiProviderSnapshot(
  settings: PiSettings,
): Effect.Effect<ServerProviderDraft> {
  return Effect.gen(function* () {
    const checkedAt = yield* Effect.map(DateTime.now, DateTime.formatIso);
    return buildServerProvider({
      presentation: PI_PRESENTATION,
      enabled: settings.enabled,
      checkedAt,
      models: [DEFAULT_MODEL],
      probe: settings.enabled
        ? {
            installed: true,
            version: null,
            status: "warning",
            auth: { status: "unknown" },
            message: "Checking Pi CLI availability...",
          }
        : {
            installed: false,
            version: null,
            status: "warning",
            auth: { status: "unknown" },
            message: "Pi is disabled in T3 Code settings.",
          },
    });
  });
}

export const checkPiProviderStatus = Effect.fn("checkPiProviderStatus")(function* (
  settings: PiSettings,
  environment: NodeJS.ProcessEnv = process.env,
) {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  if (!settings.enabled) {
    return yield* buildInitialPiProviderSnapshot(settings);
  }

  const spawnCommand = yield* resolveSpawnCommand(settings.binaryPath, ["--version"], {
    env: environment,
  });
  const versionResult = yield* spawnAndCollect(
    settings.binaryPath,
    ChildProcess.make(spawnCommand.command, spawnCommand.args, {
      env: environment,
      shell: spawnCommand.shell,
    }),
  ).pipe(Effect.timeoutOption(VERSION_PROBE_TIMEOUT_MS), Effect.result);

  if (Result.isFailure(versionResult)) {
    const missing = isCommandMissingCause(versionResult.failure);
    return buildServerProvider({
      presentation: PI_PRESENTATION,
      enabled: true,
      checkedAt,
      models: [DEFAULT_MODEL],
      probe: {
        installed: !missing,
        version: null,
        status: "error",
        auth: { status: "unknown" },
        message: missing
          ? "Pi CLI (`pi`) is not installed or not on PATH."
          : "Failed to execute the Pi CLI health check.",
      },
    });
  }
  if (Option.isNone(versionResult.success)) {
    return buildServerProvider({
      presentation: PI_PRESENTATION,
      enabled: true,
      checkedAt,
      models: [DEFAULT_MODEL],
      probe: {
        installed: true,
        version: null,
        status: "error",
        auth: { status: "unknown" },
        message: "Pi CLI timed out while running `pi --version`.",
      },
    });
  }

  const versionOutput = versionResult.success.value;
  const version = parseGenericCliVersion(`${versionOutput.stdout}\n${versionOutput.stderr}`);
  if (versionOutput.code !== 0) {
    return buildServerProvider({
      presentation: PI_PRESENTATION,
      enabled: true,
      checkedAt,
      models: [DEFAULT_MODEL],
      probe: {
        installed: true,
        version,
        status: "error",
        auth: { status: "unknown" },
        message: "Pi CLI is installed but failed to run.",
      },
    });
  }

  const discovery = yield* Effect.scoped(
    Effect.gen(function* () {
      const client = yield* makePiRpcClient({
        binaryPath: settings.binaryPath,
        cwd: process.cwd(),
        environment,
        launchArgs: settings.launchArgs,
        noSession: true,
      });
      const [state, models] = yield* Effect.all([client.getState, client.getAvailableModels]);
      yield* client.stop;
      return { state, models };
    }),
  ).pipe(Effect.timeoutOption(RPC_PROBE_TIMEOUT_MS), Effect.result);

  if (Result.isFailure(discovery) || Option.isNone(discovery.success)) {
    return buildServerProvider({
      presentation: PI_PRESENTATION,
      enabled: true,
      checkedAt,
      models: [DEFAULT_MODEL],
      probe: {
        installed: true,
        version,
        status: "warning",
        auth: { status: "unknown" },
        message: "Pi CLI is installed, but RPC model discovery failed.",
      },
    });
  }

  const discovered = discovery.success.value;
  return buildServerProvider({
    presentation: PI_PRESENTATION,
    enabled: true,
    checkedAt,
    models: toServerModels(discovered.models, discovered.state.model),
    probe: {
      installed: true,
      version,
      status: "ready",
      auth: { status: discovered.models.length > 0 ? "authenticated" : "unknown" },
    },
  });
});
