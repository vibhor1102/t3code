import { assert, describe, it } from "@effect/vitest";
import {
  ProviderDriverKind,
  ProviderInstanceId,
  RunId,
  ThreadId,
  UsageLimitSourceId,
  type OrchestrationV2Command,
  type OrchestrationV2DomainEvent,
} from "@t3tools/contracts";
import * as Clock from "effect/Clock";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Queue from "effect/Queue";
import * as Stream from "effect/Stream";
import * as TestClock from "effect/testing/TestClock";

import * as ProviderRegistry from "../provider/ProviderRegistry.ts";
import * as Scheduler from "../scheduling/Scheduler.ts";
import * as ServerSettings from "../serverSettings.ts";
import * as UsageLimitSources from "../usage/UsageLimitSources.ts";
import * as Orchestrator from "./Orchestrator.ts";
import * as ProjectionStore from "./ProjectionStore.ts";
import * as ThreadManagement from "./ThreadManagementService.ts";
import * as UsageLimitRecoveryWorker from "./UsageLimitRecoveryWorker.ts";
import { limitRecoveryCommand, makeSweep } from "./UsageLimitRecoveryWorker.ts";

it.effect("idle sweeps skip SQL until the next wake time or a relevant event", () =>
  Effect.gen(function* () {
    yield* TestClock.setTime(Date.parse("2026-07-01T09:00:00.000Z"));
    const startMs = Date.parse("2026-07-01T09:00:00.000Z");
    const queries = yield* Queue.unbounded<number>();
    const events = yield* Queue.unbounded<OrchestrationV2DomainEvent>();
    const layer = UsageLimitRecoveryWorker.layer.pipe(
      Layer.provide(
        Layer.mergeAll(
          Scheduler.layer,
          Layer.mock(ProjectionStore.ProjectionStoreV2)({
            getLimitRecoveryCandidates: () =>
              Clock.currentTimeMillis.pipe(
                Effect.flatMap((nowMs) => Queue.offer(queries, nowMs - startMs)),
                Effect.as([]),
              ),
            // One armed thread resets at 60s.
            getLimitRecoveryWakeAt: (now) =>
              Effect.succeed(
                DateTime.toEpochMillis(now) < startMs + 60_000 ? startMs + 60_000 : null,
              ),
          }),
          Layer.mock(ThreadManagement.ThreadManagementService)({}),
          Layer.mock(Orchestrator.OrchestratorV2)({
            streamDomainEvents: Stream.fromQueue(events),
          }),
          Layer.mock(ServerSettings.ServerSettingsService)({
            getSettings: Effect.succeed({
              autoResumeLimitedThreads: true,
              snoozeLimitedThreads: false,
            } as never),
            streamChanges: Stream.never,
          }),
        ),
      ),
    );
    yield* Effect.gen(function* () {
      assert.equal(yield* Queue.take(queries), 0);
      // Eleven idle ticks before the recorded wake time, then the wake tick itself.
      yield* TestClock.adjust("60 seconds");
      assert.equal(yield* Queue.take(queries), 60_000);
      yield* Queue.offer(events, {
        type: "turn-item.updated",
        payload: { type: "assistant_message" },
      } as never);
      yield* TestClock.adjust("30 seconds");
      yield* Queue.offer(events, { type: "run.updated", payload: { status: "failed" } } as never);
      yield* TestClock.adjust("5 seconds");
      // A streaming item at 90s does not wake it; the failed run does on the 95s tick.
      assert.equal(yield* Queue.take(queries), 95_000);
    }).pipe(Effect.provide(layer));
  }),
);

const HOUR_MS = 60 * 60 * 1000;
const nowMs = Date.parse("2026-10-19T12:00:00.000Z");

const failedThread = (failedAgoMs: number, resetAgoMs: number) => {
  const failedAt = DateTime.makeUnsafe(nowMs - failedAgoMs);
  const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
    id: ThreadId.make("thread:limited"),
    status: "failed",
    lastErrorClass: "usage_limit",
    usageLimitResetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs - resetAgoMs)),
    latestRunId: RunId.make("run:limited"),
    latestRunCompletedAt: failedAt,
    updatedAt: failedAt,
    archivedAt: null,
    settledOverride: null,
    pendingRuntimeRequest: null,
    limitRecovery: null,
    snoozedUntil: null,
  };
  return candidate;
};

describe("limitRecoveryCommand arming", () => {
  it("does not freshly arm a failure whose reset passed days ago", () => {
    const thread = failedThread(5 * 24 * HOUR_MS, 4 * 24 * HOUR_MS);
    assert.isNull(limitRecoveryCommand(thread, true, nowMs));
    assert.isNull(limitRecoveryCommand(thread, true, nowMs, true));
  });

  it("still arms a failure whose reset only just passed", () => {
    const thread = failedThread(6 * HOUR_MS, HOUR_MS);
    const arm = limitRecoveryCommand(thread, true, nowMs);
    assert.equal(arm?.type, "thread.metadata.update");
  });
});

describe("UsageLimitRecoveryWorker post-wake network wait", () => {
  it.effect("waits for network readiness shortly after reset, then dispatches once ready", () =>
    Effect.gen(function* () {
      yield* TestClock.setTime(nowMs);
      let ready = false;
      const dispatched: Array<string> = [];
      const candidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
        ...failedThread(HOUR_MS, -5_000),
        limitRecovery: {
          runId: RunId.make("run:limited"),
          resetAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs + 5_000)),
          autoResume: true,
          snooze: false,
        },
      };
      const layer = Layer.effectDiscard(
        Effect.gen(function* () {
          const sweep = yield* makeSweep(Effect.sync(() => ready));
          const scheduler = yield* Scheduler.Scheduler;
          yield* scheduler.register("usage-limit-recovery", sweep());
        }),
      ).pipe(
        Layer.provide(
          Layer.mergeAll(
            Scheduler.layer,
            Layer.mock(ProjectionStore.ProjectionStoreV2)({
              getLimitRecoveryCandidates: () => Effect.succeed([candidate]),
              getLimitRecoveryWakeAt: () => Effect.succeed(nowMs + 5_000),
            }),
            Layer.mock(ThreadManagement.ThreadManagementService)({
              dispatch: (command) =>
                Effect.sync(() => {
                  dispatched.push(command.type);
                }) as never,
            }),
            Layer.mock(Orchestrator.OrchestratorV2)({
              streamDomainEvents: Stream.empty,
            }),
            Layer.mock(ServerSettings.ServerSettingsService)({
              getSettings: Effect.succeed({
                autoResumeLimitedThreads: true,
                wakeOnUsageLimitReset: true,
                snoozeLimitedThreads: false,
              } as never),
              streamChanges: Stream.never,
            }),
          ),
        ),
      );
      yield* Effect.gen(function* () {
        yield* TestClock.adjust("5 seconds");
        assert.deepEqual(dispatched, []);
        ready = true;
        yield* TestClock.adjust("5 seconds");
        assert.deepEqual(dispatched, ["message.dispatch"]);
      }).pipe(Effect.provide(layer));
    }),
  );
});

describe("UsageLimitRecoveryWorker early cliproxy quota restoration", () => {
  it.effect(
    "resumes early when hub quota is restored and applies 1-strike guard if it immediately hits usage_limit again",
    () =>
      Effect.gen(function* () {
        yield* TestClock.setTime(nowMs);
        const resetAt = DateTime.formatIso(DateTime.makeUnsafe(nowMs + 60_000));
        const instanceId = ProviderInstanceId.make("provider-claude");
        const baseCandidate: ProjectionStore.ProjectionLimitRecoveryCandidate = {
          ...failedThread(5_000, -60_000),
          usageLimitResetAt: resetAt,
          limitRecovery: {
            runId: RunId.make("run:limited"),
            resetAt,
            autoResume: true,
            snooze: false,
          },
          modelSelection: {
            provider: "claudeAgent",
            instanceId,
            model: "claude-sonnet-4-6",
          },
        };
        let candidate: ProjectionStore.ProjectionLimitRecoveryCandidate | null = baseCandidate;
        let sources: ReadonlyArray<UsageLimitSources.UsageLimitSourceSnapshot> = [];
        const sourceChanges =
          yield* Queue.unbounded<ReadonlyArray<UsageLimitSources.UsageLimitSourceSnapshot>>();
        const dispatched: Array<OrchestrationV2Command> = [];

        const layer = Layer.effectDiscard(
          Effect.gen(function* () {
            const sweep = yield* makeSweep(Effect.succeed(true));
            const scheduler = yield* Scheduler.Scheduler;
            yield* scheduler.register("usage-limit-recovery", sweep());
          }),
        ).pipe(
          Layer.provide(
            Layer.mergeAll(
              Scheduler.layer,
              Layer.mock(ProjectionStore.ProjectionStoreV2)({
                getLimitRecoveryCandidates: () => Effect.succeed(candidate ? [candidate] : []),
                getLimitRecoveryWakeAt: () => Effect.succeed(nowMs + 60_000),
              }),
              Layer.mock(ThreadManagement.ThreadManagementService)({
                dispatch: (command) =>
                  Effect.sync(() => {
                    dispatched.push(command);
                    candidate = null;
                  }) as never,
              }),
              Layer.mock(Orchestrator.OrchestratorV2)({
                streamDomainEvents: Stream.empty,
              }),
              Layer.mock(ServerSettings.ServerSettingsService)({
                getSettings: Effect.succeed({
                  autoResumeLimitedThreads: true,
                  wakeOnUsageLimitReset: false,
                  snoozeLimitedThreads: false,
                } as never),
                streamChanges: Stream.never,
              }),
              Layer.mock(ProviderRegistry.ProviderRegistry)({
                getProviders: Effect.succeed([
                  {
                    instanceId,
                    driver: ProviderDriverKind.make("claudeAgent"),
                    auth: { endpoint: "http://hub.test" },
                  } as never,
                ]),
              }),
              Layer.mock(UsageLimitSources.UsageLimitSources)({
                current: Effect.sync(() => sources),
                streamChanges: Stream.fromQueue(sourceChanges),
              }),
            ),
          ),
        );

        yield* Effect.gen(function* () {
          // Initial sweep: no fresh hub quota -> does not dispatch early.
          yield* TestClock.adjust("5 seconds");
          assert.equal(dispatched.length, 0);

          // Hub poll succeeds with room left -> wakes and dispatches early.
          sources = [
            {
              id: UsageLimitSourceId.make("hub"),
              kind: "cliproxy",
              label: "hub",
              origin: "http://hub.test",
              checkedAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs + 5_000)),
              accounts: [
                {
                  id: "account-1",
                  driver: ProviderDriverKind.make("claudeAgent"),
                  usageLimits: {
                    checkedAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs + 5_000)),
                    windows: [],
                  },
                },
              ],
            },
          ];
          yield* Queue.offer(sourceChanges, sources);
          yield* TestClock.adjust("5 seconds");
          assert.equal(dispatched.length, 1);
          assert.equal(dispatched[0]?.type, "message.dispatch");
          if (dispatched[0]?.type === "message.dispatch") {
            assert.equal(dispatched[0].usageLimitQuotaRestored, true);
          }

          // Simulated resumed run immediately fails again with usage_limit for the same resetAt.
          candidate = {
            ...baseCandidate,
            latestRunId: RunId.make("run:retry-1"),
            latestRunCompletedAt: DateTime.makeUnsafe(nowMs + 12_000),
            updatedAt: DateTime.makeUnsafe(nowMs + 12_000),
            limitRecovery: {
              runId: RunId.make("run:retry-1"),
              resetAt,
              autoResume: true,
              snooze: false,
            },
          };
          sources = [
            {
              ...sources[0]!,
              checkedAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs + 15_000)),
              accounts: [
                {
                  ...sources[0]!.accounts[0]!,
                  usageLimits: {
                    checkedAt: DateTime.formatIso(DateTime.makeUnsafe(nowMs + 15_000)),
                    windows: [],
                  },
                },
              ],
            },
          ];
          yield* Queue.offer(sourceChanges, sources);
          yield* TestClock.adjust("5 seconds");
          // 1-strike guard blocks another early resume in this reset window.
          assert.equal(dispatched.length, 1);

          // Once resetAt passes, normal recovery dispatches without usageLimitQuotaRestored.
          yield* TestClock.adjust("50 seconds");
          assert.equal(dispatched.length, 2);
          if (dispatched[1]?.type === "message.dispatch") {
            assert.isUndefined(dispatched[1].usageLimitQuotaRestored);
          }
        }).pipe(Effect.provide(layer));
      }),
  );
});
