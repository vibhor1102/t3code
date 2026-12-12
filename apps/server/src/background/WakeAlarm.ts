import * as HostProcess from "@t3tools/shared/HostProcess";
import * as DateTime from "effect/DateTime";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";
import * as Ref from "effect/Ref";
import * as Schedule from "effect/Schedule";
import * as Stream from "effect/Stream";
import * as SqlClient from "effect/sql/SqlClient";

import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import { forkParked } from "../serverActivation.ts";
import * as Settings from "../serverSettings.ts";
import * as HostPowerMonitor from "./HostPowerMonitor.ts";

// Wake slightly before the reset so Wi-Fi and KeepAwake stabilize before dispatch.
const WAKE_LEAD_MS = 20_000;
const MIN_WAKE_DELAY_MS = 5_000;
const PRE_WAKE_HOLD_MS = 90_000;
const POST_WAKE_HOLD_MS = 90_000;

const RTC_WAKEALARM_PATH = "/sys/class/rtc/rtc0/wakealarm";
const RTC_SINCE_EPOCH_PATH = "/sys/class/rtc/rtc0/since_epoch";
const LINUX_RTCWAKE_PATHS = ["/usr/sbin/rtcwake", "/sbin/rtcwake", "rtcwake"] as const;
const ALARM_SYNC_INTERVAL = Duration.seconds(30);
const WALL_CLOCK_JUMP_MS = 45_000;

export function shouldRearmWakeAlarm(input: {
  readonly armedEpochSec: number | null;
  readonly desiredEpochSec: number;
  readonly forceRearm: boolean;
  readonly nowMs: number;
  readonly lastSyncWallMs: number | null;
  readonly sysfsWakealarmRaw?: string | null;
}): boolean {
  if (input.forceRearm || input.armedEpochSec === null) return true;
  if (Math.abs(input.armedEpochSec - input.desiredEpochSec) > 2) return true;
  if (input.lastSyncWallMs !== null && input.nowMs - input.lastSyncWallMs > WALL_CLOCK_JUMP_MS) {
    return true;
  }
  if (input.sysfsWakealarmRaw !== undefined && input.sysfsWakealarmRaw !== null) {
    const trimmed = input.sysfsWakealarmRaw.trim();
    if (trimmed === "" || trimmed === "0") return true;
  }
  return false;
}

export function effectiveWakeAtMs(
  resetAtIso: string | null | undefined,
  snoozedUntilIso: string | null | undefined,
): number | null {
  if (!resetAtIso) return null;
  const resetMs = Date.parse(resetAtIso);
  if (!Number.isFinite(resetMs)) return null;
  if (!snoozedUntilIso) return resetMs;
  const snoozeMs = Date.parse(snoozedUntilIso);
  return Number.isFinite(snoozeMs) ? Math.max(resetMs, snoozeMs) : resetMs;
}

export function wakeAlarmEpochSeconds(wakeAtMs: number | null, nowMs: number): number | null {
  if (wakeAtMs === null || wakeAtMs <= nowMs) return null;
  const targetMs = Math.max(nowMs + MIN_WAKE_DELAY_MS, wakeAtMs - WAKE_LEAD_MS);
  return Math.floor(targetMs / 1000);
}

/**
 * `/sys/class/rtc/rtc0/wakealarm` expects the hardware RTC's own clock epoch, which
 * differs from UTC on dual-boot systems with `RTC in local TZ: yes`.
 */
export function rtcWakealarmValue(
  targetEpochSec: number,
  rtcSinceEpochSec: number,
  hostEpochSec: number,
): number {
  const offsetSec = Math.round((rtcSinceEpochSec - hostEpochSec) / 900) * 900;
  return targetEpochSec + offsetSec;
}

export function isWithinWakeHoldWindow(wakeAtMs: number | null, nowMs: number): boolean {
  return (
    wakeAtMs !== null &&
    nowMs >= wakeAtMs - PRE_WAKE_HOLD_MS &&
    nowMs <= wakeAtMs + POST_WAKE_HOLD_MS
  );
}

function formatPmsetWakeTimestamp(epochSec: number): string {
  const parts = DateTime.toParts(
    DateTime.setZone(DateTime.makeUnsafe(epochSec * 1000), DateTime.zoneMakeLocal()),
  );
  const pad = (value: number) => String(value).padStart(2, "0");
  return `${pad(parts.month)}/${pad(parts.day)}/${parts.year} ${pad(parts.hour)}:${pad(
    parts.minute,
  )}:${pad(parts.second)}`;
}

export const queryNextArmedLimitWakeAt = Effect.fn("WakeAlarm.queryNextArmedLimitWakeAt")(
  function* (sql: SqlClient.SqlClient, nowMs: number) {
    const rows = yield* sql<{
      readonly reset_at: string | null;
      readonly snoozed_until: string | null;
    }>`
      SELECT
        json_extract(t.payload_json, '$.limitRecovery.resetAt') AS reset_at,
        json_extract(t.payload_json, '$.snoozedUntil') AS snoozed_until
      FROM orchestration_v2_projection_threads t
      INNER JOIN orchestration_v2_projection_runs r ON r.run_id = (
        SELECT latest.run_id FROM orchestration_v2_projection_runs latest
        WHERE latest.thread_id = t.thread_id
        ORDER BY latest.ordinal DESC, latest.run_id DESC
        LIMIT 1
      ) AND r.status = 'failed'
      WHERE t.deleted_at IS NULL
        AND json_extract(t.payload_json, '$.archivedAt') IS NULL
        AND json_extract(t.payload_json, '$.settledOverride') IS NOT 'settled'
        AND json_extract(t.payload_json, '$.limitRecovery.autoResume') = 1
        AND json_extract(t.payload_json, '$.limitRecovery.runId') IS r.run_id
        AND json_extract(t.payload_json, '$.limitRecovery.resetAt') IS NOT NULL
        AND NOT EXISTS (
          SELECT 1 FROM orchestration_v2_projection_runtime_requests req
          WHERE req.thread_id = t.thread_id AND req.status = 'pending'
        )
    `;
    let earliest: number | null = null;
    for (const row of rows) {
      const candidate = effectiveWakeAtMs(row.reset_at, row.snoozed_until);
      if (candidate === null || candidate < nowMs - POST_WAKE_HOLD_MS) continue;
      if (earliest === null || candidate < earliest) earliest = candidate;
    }
    return earliest;
  },
);

const runCommandStatus = Effect.fn("WakeAlarm.runCommandStatus")(function* (
  command: string,
  args: ReadonlyArray<string>,
) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  return yield* Effect.scoped(
    Effect.gen(function* () {
      const child = yield* spawner.spawn(
        ChildProcess.make(command, args, {
          detached: false,
          shell: false,
          stdin: "ignore",
          stdout: "ignore",
          stderr: "ignore",
        }),
      );
      return Number(yield* child.exitCode) === 0;
    }),
  ).pipe(
    Effect.timeout("5 seconds"),
    Effect.orElseSucceed(() => false),
  );
});

const tryLinuxRtcWake = Effect.fn("WakeAlarm.tryLinuxRtcWake")(function* (
  args: ReadonlyArray<string>,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  for (const binary of LINUX_RTCWAKE_PATHS) {
    if (binary.startsWith("/")) {
      const exists = yield* fileSystem.exists(binary).pipe(Effect.orElseSucceed(() => false));
      if (!exists) continue;
    }
    if (yield* runCommandStatus(binary, args)) return true;
    if (yield* runCommandStatus("sudo", ["-n", binary, ...args])) return true;
  }
  return false;
});

const writeSysfsWakealarm = Effect.fn("WakeAlarm.writeSysfsWakealarm")(function* (
  targetEpochSec: number | null,
) {
  const fileSystem = yield* FileSystem.FileSystem;
  const exists = yield* fileSystem
    .exists(RTC_WAKEALARM_PATH)
    .pipe(Effect.orElseSucceed(() => false));
  if (!exists) return false;
  return yield* Effect.gen(function* () {
    yield* fileSystem.writeFileString(RTC_WAKEALARM_PATH, "0\n");
    if (targetEpochSec === null) return true;
    const rtcRaw = yield* fileSystem.readFileString(RTC_SINCE_EPOCH_PATH);
    const rtcSinceEpoch = Number(rtcRaw.trim());
    const hostEpoch = Math.floor(DateTime.toEpochMillis(yield* DateTime.now) / 1000);
    const alarmSec = Number.isFinite(rtcSinceEpoch)
      ? rtcWakealarmValue(targetEpochSec, rtcSinceEpoch, hostEpoch)
      : targetEpochSec;
    yield* fileSystem.writeFileString(RTC_WAKEALARM_PATH, `${alarmSec}\n`);
    return true;
  }).pipe(Effect.orElseSucceed(() => false));
});

const armPlatformWakeAlarm = Effect.fn("WakeAlarm.armPlatformWakeAlarm")(function* (
  platform: NodeJS.Platform,
  targetEpochSec: number,
) {
  if (platform === "linux") {
    if (yield* tryLinuxRtcWake(["-m", "no", "-t", String(targetEpochSec)])) {
      return true;
    }
    return yield* writeSysfsWakealarm(targetEpochSec);
  }
  if (platform === "darwin") {
    const formatted = formatPmsetWakeTimestamp(targetEpochSec);
    if (yield* runCommandStatus("pmset", ["schedule", "wake", formatted])) return true;
    return yield* runCommandStatus("sudo", ["-n", "pmset", "schedule", "wake", formatted]);
  }
  return false;
});

const clearPlatformWakeAlarm = Effect.fn("WakeAlarm.clearPlatformWakeAlarm")(function* (
  platform: NodeJS.Platform,
  previousEpochSec: number,
) {
  if (platform === "linux") {
    if (yield* tryLinuxRtcWake(["-m", "disable"])) return true;
    return yield* writeSysfsWakealarm(null);
  }
  if (platform === "darwin") {
    const formatted = formatPmsetWakeTimestamp(previousEpochSec);
    if (yield* runCommandStatus("pmset", ["schedule", "cancel", "wake", formatted])) {
      return true;
    }
    return yield* runCommandStatus("sudo", [
      "-n",
      "pmset",
      "schedule",
      "cancel",
      "wake",
      formatted,
    ]);
  }
  return false;
});

const isRelevantEvent = (type: string) =>
  type.startsWith("thread.") ||
  type === "run.created" ||
  type === "run.updated" ||
  type === "runtime-request.updated" ||
  type === "turn-item.updated";

export const layer = Layer.effectDiscard(
  Effect.gen(function* () {
    const platform = yield* HostProcess.Platform;
    if (platform !== "linux" && platform !== "darwin") return;
    const settings = yield* Settings.ServerSettingsService;
    const events = yield* OrchestrationEventStore.OrchestrationEventStore;
    const sql = yield* SqlClient.SqlClient;
    const hostPower = yield* Effect.serviceOption(HostPowerMonitor.HostPowerMonitor);

    const armedEpochRef = Ref.makeUnsafe<number | null>(null);
    const lastSyncWallMsRef = Ref.makeUnsafe<number | null>(null);
    const warnedFailureRef = Ref.makeUnsafe(false);
    const fileSystem = yield* FileSystem.FileSystem;

    const readLinuxSysfsWakealarm =
      platform === "linux"
        ? fileSystem.readFileString(RTC_WAKEALARM_PATH).pipe(Effect.orElseSucceed(() => null))
        : Effect.succeed<string | null>(null);

    const clearIfArmed = Effect.fn("WakeAlarm.clearIfArmed")(function* () {
      const previous = yield* Ref.get(armedEpochRef);
      if (previous === null) return;
      const cleared = yield* clearPlatformWakeAlarm(platform, previous);
      yield* Ref.set(armedEpochRef, null);
      if (cleared) {
        yield* Effect.logInfo("wake-alarm cleared", { epochSec: previous });
      }
    });

    yield* Effect.addFinalizer(() => clearIfArmed().pipe(Effect.ignore));

    const sync = Effect.fn("WakeAlarm.sync")(function* (forceRearm = false) {
      const enabled = yield* settings.getSettings.pipe(
        Effect.map((value) => value.wakeOnUsageLimitReset),
        Effect.orElseSucceed(() => false),
      );
      if (!enabled) {
        yield* Ref.set(warnedFailureRef, false);
        yield* Ref.set(lastSyncWallMsRef, null);
        yield* clearIfArmed();
        return;
      }
      const nowMs = DateTime.toEpochMillis(yield* DateTime.now);
      const lastSyncWallMs = yield* Ref.getAndSet(lastSyncWallMsRef, nowMs);
      const wakeAtMs = yield* queryNextArmedLimitWakeAt(sql, nowMs).pipe(
        Effect.orElseSucceed(() => null),
      );
      const desiredEpochSec = wakeAlarmEpochSeconds(wakeAtMs, nowMs);
      if (desiredEpochSec === null) {
        yield* clearIfArmed();
        return;
      }
      const current = yield* Ref.get(armedEpochRef);
      const sysfsWakealarmRaw = yield* readLinuxSysfsWakealarm;
      if (
        !shouldRearmWakeAlarm({
          armedEpochSec: current,
          desiredEpochSec,
          forceRearm,
          nowMs,
          lastSyncWallMs,
          sysfsWakealarmRaw,
        })
      ) {
        return;
      }
      const armed = yield* armPlatformWakeAlarm(platform, desiredEpochSec);
      if (armed) {
        yield* Ref.set(armedEpochRef, desiredEpochSec);
        yield* Ref.set(warnedFailureRef, false);
        yield* Effect.logInfo("wake-alarm armed", {
          epochSec: desiredEpochSec,
          wakeAtIso: DateTime.formatIso(DateTime.makeUnsafe(desiredEpochSec * 1000)),
        });
      } else if (!(yield* Ref.getAndSet(warnedFailureRef, true))) {
        yield* Effect.logWarning(
          "wake-alarm could not arm hardware wake; configure passwordless rtcwake or wakealarm permissions",
        );
      }
    });

    const eventTriggers = Stream.unwrap(
      events.latestApplicationSequence.pipe(
        Effect.map((afterSequence) =>
          Stream.concat(
            Stream.succeed(false),
            events.streamApplicationEvents({ afterSequence }).pipe(
              Stream.filter((stored) => "event" in stored && isRelevantEvent(stored.event.type)),
              Stream.as(false),
            ),
          ),
        ),
        // oxlint-disable-next-line t3code/no-unbounded-retry -- Keep the alarm subscription alive across database outages until the server shuts down.
        Effect.retry(Schedule.spaced("10 seconds")),
      ),
    );
    const settingsTriggers = Stream.unwrap(
      settings.subscribeChanges.pipe(Effect.map((changes) => Stream.as(changes, false))),
    );
    // Re-arm hardware wake after sleep/wake transitions since S3 resume can clear the RTC alarm.
    const powerTriggers = Option.match(hostPower, {
      onNone: () => Stream.empty,
      onSome: (monitor) => Stream.as(monitor.streamChanges, true),
    });
    const periodicTriggers = Stream.tick(ALARM_SYNC_INTERVAL).pipe(Stream.as(false));

    yield* forkParked(
      Stream.mergeAll([eventTriggers, settingsTriggers, powerTriggers, periodicTriggers], {
        concurrency: "unbounded",
      }).pipe(
        Stream.mapEffect((forceRearm) => sync(forceRearm).pipe(Effect.ignore)),
        Stream.runDrain,
        Effect.catchCause((cause) => Effect.logWarning("wake-alarm stopped", { cause })),
      ),
    );
  }),
);
