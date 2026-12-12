import { describe, expect, it } from "@effect/vitest";

import * as WakeAlarm from "./WakeAlarm.ts";

describe("WakeAlarm helpers", () => {
  it("picks the later of resetAt and snoozedUntil", () => {
    const resetAt = "2026-11-29T10:00:00.000Z";
    const laterSnooze = "2026-11-29T10:30:00.000Z";
    const earlierSnooze = "2026-11-29T09:45:00.000Z";
    expect(WakeAlarm.effectiveWakeAtMs(resetAt, null)).toBe(Date.parse(resetAt));
    expect(WakeAlarm.effectiveWakeAtMs(resetAt, laterSnooze)).toBe(Date.parse(laterSnooze));
    expect(WakeAlarm.effectiveWakeAtMs(resetAt, earlierSnooze)).toBe(Date.parse(resetAt));
  });

  it("schedules hardware wake 20s before reset and never in the past", () => {
    const nowMs = Date.parse("2026-11-29T10:00:00.000Z");
    expect(WakeAlarm.wakeAlarmEpochSeconds(nowMs - 1_000, nowMs)).toBeNull();
    expect(WakeAlarm.wakeAlarmEpochSeconds(nowMs + 120_000, nowMs)).toBe(
      Math.floor((nowMs + 100_000) / 1000),
    );
    expect(WakeAlarm.wakeAlarmEpochSeconds(nowMs + 10_000, nowMs)).toBe(
      Math.floor((nowMs + 5_000) / 1000),
    );
  });

  it("adjusts /sys/class/rtc/rtc0/wakealarm for local-TZ RTC clocks", () => {
    const utcTarget = 1_800_000_000;
    // IST is UTC+05:30 (+19800s); simulate 2s clock jitter between reads.
    expect(WakeAlarm.rtcWakealarmValue(utcTarget, 1_795_963_542, 1_795_943_740)).toBe(
      utcTarget + 19_800,
    );
    expect(WakeAlarm.rtcWakealarmValue(utcTarget, 1_795_943_740, 1_795_943_740)).toBe(utcTarget);
  });

  it("holds KeepAwake around the wake-to-dispatch window", () => {
    const wakeAtMs = 1_000_000;
    expect(WakeAlarm.isWithinWakeHoldWindow(null, wakeAtMs)).toBe(false);
    expect(WakeAlarm.isWithinWakeHoldWindow(wakeAtMs, wakeAtMs - 120_000)).toBe(false);
    expect(WakeAlarm.isWithinWakeHoldWindow(wakeAtMs, wakeAtMs - 20_000)).toBe(true);
    expect(WakeAlarm.isWithinWakeHoldWindow(wakeAtMs, wakeAtMs + 30_000)).toBe(true);
    expect(WakeAlarm.isWithinWakeHoldWindow(wakeAtMs, wakeAtMs + 120_000)).toBe(false);
  });

  it("re-arms when forced, after a wall-clock jump, or when sysfs wakealarm is cleared", () => {
    const base = {
      armedEpochSec: 1_800_000_000,
      desiredEpochSec: 1_800_000_000,
      forceRearm: false,
      nowMs: 1_799_990_000_000,
      lastSyncWallMs: 1_799_989_970_000,
      sysfsWakealarmRaw: "1800000000\n",
    };
    expect(WakeAlarm.shouldRearmWakeAlarm(base)).toBe(false);
    expect(WakeAlarm.shouldRearmWakeAlarm({ ...base, forceRearm: true })).toBe(true);
    expect(WakeAlarm.shouldRearmWakeAlarm({ ...base, lastSyncWallMs: 1_799_989_900_000 })).toBe(
      true,
    );
    expect(WakeAlarm.shouldRearmWakeAlarm({ ...base, sysfsWakealarmRaw: "" })).toBe(true);
    expect(WakeAlarm.shouldRearmWakeAlarm({ ...base, sysfsWakealarmRaw: "0\n" })).toBe(true);
  });
});
