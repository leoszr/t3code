import { type ModelSelection, type PiSettings, TextGenerationError } from "@t3tools/contracts";
import { sanitizeBranchFragment, sanitizeFeatureBranchName } from "@t3tools/shared/git";
import { extractJsonObject } from "@t3tools/shared/schemaJson";
import * as Crypto from "effect/Crypto";
import * as Deferred from "effect/Deferred";
import * as Effect from "effect/Effect";
import * as Ref from "effect/Ref";
import * as Schema from "effect/Schema";
import * as Stream from "effect/Stream";
import { ChildProcessSpawner } from "effect/unstable/process";

import { makePiRpcClient, parsePiModelSlug, PiRpcError } from "../provider/pi/PiRpcClient.ts";
import {
  buildBranchNamePrompt,
  buildCommitMessagePrompt,
  buildPrContentPrompt,
  buildThreadTitlePrompt,
} from "./TextGenerationPrompts.ts";
import * as TextGeneration from "./TextGeneration.ts";
import {
  sanitizeCommitSubject,
  sanitizePrTitle,
  sanitizeThreadTitle,
} from "./TextGenerationUtils.ts";

const PI_TEXT_GENERATION_TIMEOUT_MS = 180_000;

type Operation =
  | "generateCommitMessage"
  | "generatePrContent"
  | "generateBranchName"
  | "generateThreadTitle";

export const makePiTextGeneration = Effect.fn("makePiTextGeneration")(function* (
  settings: PiSettings,
  environment: NodeJS.ProcessEnv = process.env,
) {
  const crypto = yield* Crypto.Crypto;
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;

  const runPiJson = <S extends Schema.Top>(input: {
    readonly operation: Operation;
    readonly cwd: string;
    readonly prompt: string;
    readonly outputSchema: S;
    readonly modelSelection: ModelSelection;
  }): Effect.Effect<S["Type"], TextGenerationError, S["DecodingServices"]> =>
    Effect.scoped(
      Effect.gen(function* () {
        const client = yield* makePiRpcClient({
          binaryPath: settings.binaryPath,
          cwd: input.cwd,
          environment,
          launchArgs: settings.launchArgs,
          noSession: true,
        }).pipe(
          Effect.provideService(Crypto.Crypto, crypto),
          Effect.provideService(ChildProcessSpawner.ChildProcessSpawner, spawner),
          Effect.mapError(
            (cause) =>
              new TextGenerationError({
                operation: input.operation,
                detail: "Failed to start Pi RPC for text generation.",
                cause,
              }),
          ),
        );
        const requestedModel = parsePiModelSlug(input.modelSelection.model);
        if (input.modelSelection.model !== "default" && !requestedModel) {
          return yield* new TextGenerationError({
            operation: input.operation,
            detail: `Pi model '${input.modelSelection.model}' must use the 'provider/model' form.`,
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
              Effect.mapError(
                (cause) =>
                  new TextGenerationError({
                    operation: input.operation,
                    detail: "Failed to select the Pi model for text generation.",
                    cause,
                  }),
              ),
            );
        }

        const output = yield* Ref.make("");
        const failure = yield* Ref.make<string | undefined>(undefined);
        const settled = yield* Deferred.make<void, PiRpcError>();
        yield* Stream.runForEach(client.events, (event) => {
          if (event._tag === "ProtocolError") {
            return Deferred.fail(
              settled,
              new PiRpcError({ operation: "text-generation", detail: event.detail }),
            ).pipe(Effect.ignore);
          }
          if (event._tag === "ProcessExited") {
            return Deferred.fail(
              settled,
              new PiRpcError({
                operation: "text-generation",
                detail: `Pi RPC exited with code ${event.exitCode}.`,
              }),
            ).pipe(Effect.ignore);
          }
          const envelope = event.value;
          if (
            envelope.type === "extension_ui_request" &&
            (envelope.method === "confirm" ||
              envelope.method === "select" ||
              envelope.method === "input" ||
              envelope.method === "editor")
          ) {
            return Deferred.fail(
              settled,
              new PiRpcError({
                operation: "text-generation",
                detail: "A Pi extension requested interactive input during background generation.",
              }),
            ).pipe(Effect.ignore);
          }
          if (envelope.type === "agent_settled") {
            return Deferred.succeed(settled, undefined).pipe(Effect.ignore);
          }
          if (
            envelope.type === "message_update" &&
            envelope.assistantMessageEvent !== null &&
            typeof envelope.assistantMessageEvent === "object" &&
            !Array.isArray(envelope.assistantMessageEvent)
          ) {
            const update = envelope.assistantMessageEvent as Record<string, unknown>;
            return update.type === "text_delta" && typeof update.delta === "string"
              ? Ref.update(output, (current) => current + update.delta)
              : Effect.void;
          }
          if (
            envelope.type === "message_end" &&
            envelope.message !== null &&
            typeof envelope.message === "object" &&
            !Array.isArray(envelope.message)
          ) {
            const message = envelope.message as Record<string, unknown>;
            if (message.stopReason === "error" || message.stopReason === "aborted") {
              return Ref.set(
                failure,
                typeof message.errorMessage === "string"
                  ? message.errorMessage
                  : `Pi stopped with reason '${String(message.stopReason)}'.`,
              );
            }
          }
          return Effect.void;
        }).pipe(Effect.forkScoped);

        yield* client.send({ type: "prompt", message: input.prompt }).pipe(
          Effect.mapError(
            (cause) =>
              new TextGenerationError({
                operation: input.operation,
                detail: "Pi rejected the text-generation prompt.",
                cause,
              }),
          ),
        );
        yield* Deferred.await(settled).pipe(
          Effect.timeout(PI_TEXT_GENERATION_TIMEOUT_MS),
          Effect.mapError(
            (cause) =>
              new TextGenerationError({
                operation: input.operation,
                detail: "Pi text generation failed or timed out.",
                cause,
              }),
          ),
        );
        yield* client.stop;
        const errorMessage = yield* Ref.get(failure);
        if (errorMessage) {
          return yield* new TextGenerationError({
            operation: input.operation,
            detail: errorMessage,
          });
        }
        const text = (yield* Ref.get(output)).trim();
        if (!text) {
          return yield* new TextGenerationError({
            operation: input.operation,
            detail: "Pi returned empty text-generation output.",
          });
        }
        // The output schema varies by text-generation operation, so it cannot be hoisted here.
        // oxlint-disable-next-line t3code/no-inline-schema-compile
        return yield* Schema.decodeEffect(Schema.fromJsonString(input.outputSchema))(
          extractJsonObject(text),
        ).pipe(
          Effect.mapError(
            (cause) =>
              new TextGenerationError({
                operation: input.operation,
                detail: "Pi returned invalid structured output.",
                cause,
              }),
          ),
        );
      }),
    );

  const generateCommitMessage: TextGeneration.TextGeneration["Service"]["generateCommitMessage"] =
    Effect.fn("PiTextGeneration.generateCommitMessage")(function* (input) {
      const { prompt, outputSchema } = buildCommitMessagePrompt({
        branch: input.branch,
        stagedSummary: input.stagedSummary,
        stagedPatch: input.stagedPatch,
        includeBranch: input.includeBranch === true,
        policy: input.policy,
      });
      const generated = yield* runPiJson({
        operation: "generateCommitMessage",
        cwd: input.cwd,
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return {
        subject: sanitizeCommitSubject(generated.subject),
        body: generated.body.trim(),
        ...("branch" in generated && typeof generated.branch === "string"
          ? { branch: sanitizeFeatureBranchName(generated.branch) }
          : {}),
      };
    });

  const generatePrContent: TextGeneration.TextGeneration["Service"]["generatePrContent"] =
    Effect.fn("PiTextGeneration.generatePrContent")(function* (input) {
      const { prompt, outputSchema } = buildPrContentPrompt(input);
      const generated = yield* runPiJson({
        operation: "generatePrContent",
        cwd: input.cwd,
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return { title: sanitizePrTitle(generated.title), body: generated.body.trim() };
    });

  const generateBranchName: TextGeneration.TextGeneration["Service"]["generateBranchName"] =
    Effect.fn("PiTextGeneration.generateBranchName")(function* (input) {
      const { prompt, outputSchema } = buildBranchNamePrompt(input);
      const generated = yield* runPiJson({
        operation: "generateBranchName",
        cwd: input.cwd,
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return { branch: sanitizeBranchFragment(generated.branch) };
    });

  const generateThreadTitle: TextGeneration.TextGeneration["Service"]["generateThreadTitle"] =
    Effect.fn("PiTextGeneration.generateThreadTitle")(function* (input) {
      const { prompt, outputSchema } = buildThreadTitlePrompt(input);
      const generated = yield* runPiJson({
        operation: "generateThreadTitle",
        cwd: input.cwd,
        prompt,
        outputSchema,
        modelSelection: input.modelSelection,
      });
      return { title: sanitizeThreadTitle(generated.title) };
    });

  return {
    generateCommitMessage,
    generatePrContent,
    generateBranchName,
    generateThreadTitle,
  } satisfies TextGeneration.TextGeneration["Service"];
});
