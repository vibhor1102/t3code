import { CommandId, MessageId, type OrchestrationV2Command } from "@t3tools/contracts";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Stream from "effect/Stream";
import type { OrchestrationV2DomainEvent, ServerProvider } from "@t3tools/contracts";
import * as DueHint from "../scheduling/DueHint.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import { forkParked } from "../serverActivation.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import { instanceHubs } from "@t3tools/shared/usageLimits";
import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import { routineSpan } from "@t3tools/shared/observability";

export const MAX_OVERDUE_ARM_MS = 24 * 60 * 60 * 1000;
const POST_WAKE_NETWORK_WAIT_MS = 60_000;
const EARLY_QUOTA_RESUME_FAIL_WINDOW_MS = 2 * 60_000;

export function limitRecoveryCommand(
  thread: ProjectionStore.ProjectionLimitRecoveryCandidate,
  autoResume: boolean,
  nowMs: number,
  snooze = false,
  quotaRestored = false,
): OrchestrationV2Command | null {
  if (
    thread.status !== "failed" ||
    thread.lastErrorClass !== "usage_limit" ||
    !thread.latestRunId ||
    !thread.usageLimitResetAt ||
    thread.archivedAt !== null ||
    thread.settledOverride === "settled" ||
    thread.pendingRuntimeRequest !== null
  )
    return null;
  const resetMs = Date.parse(thread.usageLimitResetAt);
  // An already-expired window reported with a fresh failure cannot start a retry loop.
  if (
    !Number.isFinite(resetMs) ||
    resetMs <= DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt)
  )
    return null;
  const identity = `${thread.id}:${thread.latestRunId}:${resetMs}`;
  const recovery = thread.limitRecovery;
  if (recovery?.runId !== thread.latestRunId || recovery.resetAt !== thread.usageLimitResetAt) {
    if (nowMs - resetMs > MAX_OVERDUE_ARM_MS) return null;
    if (!autoResume && (!snooze || resetMs <= nowMs)) return null;
    return {
      type: "thread.metadata.update",
      commandId: CommandId.make(`limit-arm:${identity}`),
      threadId: thread.id,
      limitRecovery: {
        runId: thread.latestRunId,
        resetAt: thread.usageLimitResetAt,
        autoResume,
        snooze: snooze && resetMs > nowMs,
      },
    };
  }
  if (
    !recovery.autoResume ||
    (!quotaRestored && resetMs > nowMs) ||
    (thread.snoozedUntil != null && DateTime.toEpochMillis(thread.snoozedUntil) > nowMs)
  )
    return null;
  const deliveryIdentity = `${identity}:${recovery.requestId ?? "legacy"}`;
  return {
    type: "message.dispatch",
    commandId: CommandId.make(`limit-resume:${deliveryIdentity}`),
    messageId: MessageId.make(`limit-resume:${deliveryIdentity}`),
    threadId: thread.id,
    usageLimitContinuationOfRunId: thread.latestRunId,
    ...(recovery.requestId === undefined
      ? {}
      : { usageLimitRecoveryRequestId: recovery.requestId }),
    ...(quotaRestored && resetMs > nowMs ? { usageLimitQuotaRestored: true } : {}),
    text: "",
    attachments: [],
    dispatchMode: { type: "start_immediately" },
    createdBy: "agent",
    creationSource: "server",
  };
}

// Events that can make a thread a candidate or change its command; streaming items cannot.
const affectsLimitRecovery = (event: OrchestrationV2DomainEvent) =>
  event.type.startsWith("thread.") ||
  event.type === "run.created" ||
  event.type === "run.updated" ||
  event.type === "runtime-request.updated" ||
  event.type.startsWith("provider-session.") ||
  (event.type === "turn-item.updated" && event.payload.type === "error");

const defaultNetworkReadyCheck = Effect.gen(function* () {
  const platform = yield* Effect.serviceOption(HostProcess.Platform);
  const spawner = yield* Effect.serviceOption(ChildProcessSpawner.ChildProcessSpawner);
  if (Option.isNone(platform) || Option.isNone(spawner) || platform.value !== "linux") {
    return true;
  }
  return yield* Effect.scoped(
    Effect.gen(function* () {
      const child = yield* spawner.value.spawn(
        ChildProcess.make("nmcli", ["-t", "-f", "STATE", "general"], {
          detached: false,
          shell: false,
          stdin: "ignore",
          stdout: "pipe",
          stderr: "ignore",
        }),
      );
      const output = yield* child.stdout.pipe(Stream.decodeText(), Stream.mkString);
      const exitCode = Number(yield* child.exitCode);
      if (exitCode !== 0) return true;
      const state = output.trim().toLowerCase();
      return state === "" || state.startsWith("connected");
    }),
  ).pipe(
    Effect.timeout("2 seconds"),
    Effect.orElseSucceed(() => true),
  );
});

export const makeSweep = Effect.fn("UsageLimitRecoveryWorker.makeSweep")(function* (
  isNetworkReady: Effect.Effect<boolean> = defaultNetworkReadyCheck,
) {
  const projections = yield* ProjectionStore.ProjectionStoreV2;
  const threads = yield* ThreadManagement.ThreadManagementService;
  const orchestrator = yield* Orchestrator.OrchestratorV2;
  const settings = yield* ServerSettings.ServerSettingsService;
  const providerRegistryOption = yield* Effect.serviceOption(ProviderRegistry.ProviderRegistry);
  const usageLimitSourcesOption = yield* Effect.serviceOption(UsageLimitSources.UsageLimitSources);
  const earlyResumedByThread = new Map<
    string,
    { readonly sourceRunId: string; readonly dispatchedAtMs: number; readonly resetAt: string }
  >();
  const earlyBlockedResetByThread = new Map<string, string>();
  const due = DueHint.make();
  yield* forkParked(
    Stream.runForEach(orchestrator.streamDomainEvents, (event) =>
      affectsLimitRecovery(event) ? due.invalidate : Effect.void,
    ),
  );
  yield* forkParked(Stream.runForEach(settings.streamChanges, () => due.invalidate));
  if (Option.isSome(usageLimitSourcesOption)) {
    yield* forkParked(
      Stream.runForEach(usageLimitSourcesOption.value.streamChanges, () => due.invalidate),
    );
  }
  return Effect.fn("UsageLimitRecoveryWorker.sweep", { attributes: routineSpan })(function* () {
    const now = yield* DateTime.now;
    const nowMs = DateTime.toEpochMillis(now);
    if (yield* due.isIdle(nowMs)) return;
    const readVersion = yield* due.version;
    const preferences = yield* settings.getSettings;
    const candidates = yield* projections.getLimitRecoveryCandidates({
      now,
      autoResume: preferences.autoResumeLimitedThreads,
      snooze: preferences.snoozeLimitedThreads,
      ...(Option.isSome(usageLimitSourcesOption) ? { includeWaitingArmed: true } : {}),
    });
    let acted = false;
    let checkedNetwork = false;
    let networkReady = true;
    let cachedProviders: ReadonlyArray<ServerProvider> | null = null;
    let cachedSources: ReadonlyArray<UsageLimitSources.UsageLimitSourceSnapshot> | null = null;
    for (const thread of candidates) {
      const blockedResetAt = earlyBlockedResetByThread.get(thread.id);
      if (blockedResetAt !== undefined && blockedResetAt !== thread.usageLimitResetAt) {
        earlyBlockedResetByThread.delete(thread.id);
      }
      const pendingEarlyResume = earlyResumedByThread.get(thread.id);
      if (
        pendingEarlyResume !== undefined &&
        pendingEarlyResume.sourceRunId !== thread.latestRunId
      ) {
        if (
          thread.usageLimitResetAt === pendingEarlyResume.resetAt &&
          nowMs - pendingEarlyResume.dispatchedAtMs <= EARLY_QUOTA_RESUME_FAIL_WINDOW_MS
        ) {
          earlyBlockedResetByThread.set(thread.id, thread.usageLimitResetAt);
        }
        earlyResumedByThread.delete(thread.id);
      }

      let quotaRestored = false;
      const resetMs = thread.usageLimitResetAt ? Date.parse(thread.usageLimitResetAt) : NaN;
      if (
        Option.isSome(usageLimitSourcesOption) &&
        Option.isSome(providerRegistryOption) &&
        preferences.autoResumeLimitedThreads &&
        thread.limitRecovery?.autoResume === true &&
        Number.isFinite(resetMs) &&
        resetMs > nowMs &&
        earlyBlockedResetByThread.get(thread.id) !== thread.usageLimitResetAt &&
        thread.modelSelection != null
      ) {
        cachedProviders ??= yield* providerRegistryOption.value.getProviders;
        cachedSources ??= yield* usageLimitSourcesOption.value.current;
        const provider = cachedProviders.find(
          (candidate) => candidate.instanceId === thread.modelSelection!.instanceId,
        );
        if (provider) {
          const afterMs = DateTime.toEpochMillis(thread.latestRunCompletedAt ?? thread.updatedAt);
          quotaRestored = UsageLimitSources.hubPoolHasAvailableQuota(
            instanceHubs(provider, cachedSources),
            provider.driver,
            thread.modelSelection.model ?? null,
            afterMs,
          );
        }
      }

      const command = limitRecoveryCommand(
        thread,
        preferences.autoResumeLimitedThreads,
        nowMs,
        preferences.snoozeLimitedThreads,
        quotaRestored,
      );
      if (command === null) continue;
      if (
        command.type === "message.dispatch" &&
        !command.usageLimitQuotaRestored &&
        preferences.wakeOnUsageLimitReset
      ) {
        if (Number.isFinite(resetMs) && nowMs - resetMs < POST_WAKE_NETWORK_WAIT_MS) {
          if (!checkedNetwork) {
            checkedNetwork = true;
            networkReady = yield* isNetworkReady;
          }
          if (!networkReady) {
            // Keep re-checking on the next 5s scheduler tick until Wi-Fi settles after wake.
            acted = true;
            continue;
          }
        }
      }
      acted = true;
      yield* Effect.gen(function* () {
        if (command.type === "thread.metadata.update" && command.limitRecovery != null) {
          yield* orchestrator.autoArmLimitRecovery({
            commandId: command.commandId,
            threadId: command.threadId,
            limitRecovery: command.limitRecovery,
          });
        } else {
          yield* threads.dispatch(command);
          if (
            command.type === "message.dispatch" &&
            command.usageLimitQuotaRestored &&
            thread.usageLimitResetAt
          ) {
            earlyResumedByThread.set(thread.id, {
              sourceRunId: thread.latestRunId,
              dispatchedAtMs: nowMs,
              resetAt: thread.usageLimitResetAt,
            });
          }
        }
      }).pipe(
        Effect.catchCause((cause) =>
          Effect.logWarning("orchestration-v2.limit-recovery.dispatch-failed", {
            threadId: thread.id,
            cause,
          }),
        ),
      );
    }
    // A sweep that acted, or failed to, re-checks on the next tick.
    if (acted) return;
    const wakeAt = yield* projections.getLimitRecoveryWakeAt(now);
    yield* due.record(readVersion, wakeAt ?? Infinity, nowMs);
  });
});

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const sweep = yield* makeSweep();
    const scheduler = yield* Scheduler.Scheduler;
    yield* scheduler.register("usage-limit-recovery", sweep());
  }),
);
