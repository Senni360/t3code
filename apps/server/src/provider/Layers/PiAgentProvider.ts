import type {
  PiAgentSettings,
  ModelCapabilities,
  ServerProviderModel,
  ServerProviderAuth,
  ServerProviderState,
} from "@t3tools/contracts";
import { ProviderDriverKind } from "@t3tools/contracts";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Result from "effect/Result";
import { ChildProcess, ChildProcessSpawner } from "effect/unstable/process";
import { createModelCapabilities } from "@t3tools/shared/model";

import {
  buildServerProvider,
  collectStreamAsString,
  isCommandMissingCause,
  providerModelsFromSettings,
  type CommandResult,
  type ServerProviderDraft,
} from "../providerSnapshot.ts";

const PROVIDER = ProviderDriverKind.make("piAgent");
const PI_AGENT_PRESENTATION = {
  displayName: "PiAgent",
  badgeLabel: "Experimental",
  showInteractionModeToggle: false,
} as const;

const EMPTY_CAPABILITIES: ModelCapabilities = createModelCapabilities({
  optionDescriptors: [],
});

const VERSION_TIMEOUT_MS = 8_000;

export function getPiAgentFallbackModels(
  piAgentSettings: Pick<PiAgentSettings, "customModels">,
): ReadonlyArray<ServerProviderModel> {
  return providerModelsFromSettings(
    [{ slug: "default", name: "Default", isCustom: false, capabilities: EMPTY_CAPABILITIES }],
    PROVIDER,
    piAgentSettings.customModels,
    EMPTY_CAPABILITIES,
  );
}

export function buildInitialPiAgentProviderSnapshot(
  piAgentSettings: PiAgentSettings,
): Effect.Effect<ServerProviderDraft> {
  return Effect.gen(function* () {
    const checkedAt = yield* Effect.map(DateTime.now, DateTime.formatIso);
    const models = getPiAgentFallbackModels(piAgentSettings);

    if (!piAgentSettings.enabled) {
      return buildServerProvider({
        presentation: PI_AGENT_PRESENTATION,
        enabled: false,
        checkedAt,
        models,
        probe: {
          installed: false,
          version: null,
          status: "warning",
          auth: { status: "unknown" },
          message: "PiAgent is disabled in T3 Code settings.",
        },
      });
    }

    return buildServerProvider({
      presentation: PI_AGENT_PRESENTATION,
      enabled: true,
      checkedAt,
      models,
      probe: {
        installed: true,
        version: null,
        status: "warning",
        auth: { status: "unknown" },
        message: "Checking PiAgent availability...",
      },
    });
  });
}

function parsePiVersionOutput(result: CommandResult): string | null {
  const output = `${result.stdout}\n${result.stderr}`.trim();
  const match = output.match(/\b\d+\.\d+\.\d+(?:[-+][0-9A-Za-z.-]+)?\b/);
  return match?.[0] ?? null;
}

const runPiAgentCommand = (
  piAgentSettings: PiAgentSettings,
  args: ReadonlyArray<string>,
  environment: NodeJS.ProcessEnv = process.env,
) =>
  Effect.gen(function* () {
    const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
    const command = ChildProcess.make(piAgentSettings.binaryPath, [...args], {
      env: environment,
      shell: process.platform === "win32",
    });

    const child = yield* spawner.spawn(command);
    const [stdout, stderr, exitCode] = yield* Effect.all(
      [
        collectStreamAsString(child.stdout),
        collectStreamAsString(child.stderr),
        child.exitCode.pipe(Effect.map(Number)),
      ],
      { concurrency: "unbounded" },
    );

    return { stdout, stderr, code: exitCode } satisfies CommandResult;
  }).pipe(Effect.scoped);

export function buildPiAgentProviderSnapshot(input: {
  readonly checkedAt: string;
  readonly piAgentSettings: PiAgentSettings;
  readonly version: string | null;
  readonly status: Exclude<ServerProviderState, "disabled">;
  readonly auth: ServerProviderAuth;
  readonly message?: string;
}): ServerProviderDraft {
  return buildServerProvider({
    presentation: PI_AGENT_PRESENTATION,
    enabled: input.piAgentSettings.enabled,
    checkedAt: input.checkedAt,
    models: getPiAgentFallbackModels(input.piAgentSettings),
    probe: {
      installed: true,
      version: input.version,
      status: input.status,
      auth: input.auth,
      ...(input.message ? { message: input.message } : {}),
    },
  });
}

export const checkPiAgentProviderStatus = Effect.fn("checkPiAgentProviderStatus")(function* (
  piAgentSettings: PiAgentSettings,
  environment: NodeJS.ProcessEnv = process.env,
): Effect.fn.Return<ServerProviderDraft, never, ChildProcessSpawner.ChildProcessSpawner> {
  const checkedAt = DateTime.formatIso(yield* DateTime.now);
  const models = getPiAgentFallbackModels(piAgentSettings);

  if (!piAgentSettings.enabled) {
    return buildServerProvider({
      presentation: PI_AGENT_PRESENTATION,
      enabled: false,
      checkedAt,
      models,
      probe: {
        installed: false,
        version: null,
        status: "warning",
        auth: { status: "unknown" },
        message: "PiAgent is disabled in T3 Code settings.",
      },
    });
  }

  const versionProbe = yield* runPiAgentCommand(piAgentSettings, ["--version"], environment).pipe(
    Effect.timeoutOption(VERSION_TIMEOUT_MS),
    Effect.result,
  );

  if (Result.isFailure(versionProbe)) {
    const error = versionProbe.failure;
    return buildServerProvider({
      presentation: PI_AGENT_PRESENTATION,
      enabled: true,
      checkedAt,
      models,
      probe: {
        installed: !isCommandMissingCause(error),
        version: null,
        status: "error",
        auth: { status: "unknown" },
        message: isCommandMissingCause(error)
          ? "PiAgent CLI (`pi`) is not installed or not on PATH."
          : `Failed to execute PiAgent CLI health check: ${error instanceof Error ? error.message : String(error)}.`,
      },
    });
  }

  if (Option.isNone(versionProbe.success)) {
    return buildServerProvider({
      presentation: PI_AGENT_PRESENTATION,
      enabled: true,
      checkedAt,
      models,
      probe: {
        installed: true,
        version: null,
        status: "error",
        auth: { status: "unknown" },
        message: "PiAgent CLI is installed but timed out while running `pi --version`.",
      },
    });
  }

  return buildPiAgentProviderSnapshot({
    checkedAt,
    piAgentSettings,
    version: parsePiVersionOutput(versionProbe.success.value),
    status: versionProbe.success.value.code === 0 ? "ready" : "warning",
    auth: { status: "unknown" },
    ...(versionProbe.success.value.code === 0
      ? {}
      : { message: "PiAgent CLI version check exited with a non-zero status." }),
  });
});
