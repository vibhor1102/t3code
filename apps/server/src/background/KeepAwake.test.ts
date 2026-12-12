import { describe, expect, it } from "@effect/vitest";
import * as Effect from "effect/Effect";
import * as Option from "effect/Option";
import * as Queue from "effect/Queue";
import * as SqlClient from "effect/sql/SqlClient";
import * as Stream from "effect/Stream";
import * as SubscriptionRef from "effect/SubscriptionRef";
import * as TestClock from "effect/testing/TestClock";

import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as KeepAwake from "./KeepAwake.ts";

describe("KeepAwake.holdWhileWanted", () => {
  it.effect("keeps one hold across a gap shorter than the grace and releases after it", () =>
    Effect.gen(function* () {
      const wanted = yield* Queue.unbounded<boolean>();
      const transitions = yield* Queue.unbounded<"held" | "released">();
      const hold = Effect.acquireRelease(Queue.offer(transitions, "held"), () =>
        Queue.offer(transitions, "released"),
      ).pipe(Effect.andThen(Effect.never), Effect.scoped);
      yield* KeepAwake.holdWhileWanted(Stream.fromQueue(wanted), hold, "60 seconds").pipe(
        Effect.forkScoped,
      );

      yield* Queue.offer(wanted, true);
      expect(yield* Queue.take(transitions)).toBe("held");

      yield* Queue.offer(wanted, false);
      yield* TestClock.adjust("30 seconds");
      yield* Queue.offer(wanted, true);
      yield* TestClock.adjust("120 seconds");
      expect(yield* Queue.size(transitions)).toBe(0);

      yield* Queue.offer(wanted, false);
      yield* TestClock.adjust("120 seconds");
      expect(yield* Queue.take(transitions)).toBe("released");
      expect(yield* Queue.size(transitions)).toBe(0);
    }),
  );
});

it.effect(
  "pull request watches keep the machine awake only while checks run on a live thread",
  () =>
    Effect.gen(function* () {
      const sql = yield* SqlClient.SqlClient;
      const at = "2026-09-01T00:00:00.000Z";
      const insertThread = (
        id: string,
        watch: object | undefined,
        options: { source?: string; archived?: boolean; deleted?: boolean } = {},
      ) =>
        sql`
          INSERT INTO orchestration_v2_projection_threads (
            thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
            created_at, updated_at, archived_at, deleted_at, payload_json
          ) VALUES (
            ${id}, 'project-1', ${id}, 'codex', 'full-access', 'default', ${at}, ${at},
            ${options.archived ? at : null}, ${options.deleted ? at : null},
            ${JSON.stringify({
              pullRequests: [
                {
                  host: "github.com",
                  repository: "acme/web",
                  number: 7,
                  source: options.source ?? "manual",
                  ...(watch === undefined ? {} : { watch }),
                },
              ],
            })}
          )
        `;

      yield* insertThread("unwatched", undefined);
      yield* insertThread("waiting-on-review", { checksPending: false });
      yield* insertThread("archived", { checksPending: true }, { archived: true });
      yield* insertThread("deleted", { checksPending: true }, { deleted: true });
      yield* insertThread("dismissed", { checksPending: true }, { source: "stack-dismissed" });
      yield* sql`INSERT INTO orchestration_v2_projection_threads (
        thread_id, project_id, title, default_provider, runtime_mode, interaction_mode,
        created_at, updated_at, payload_json
      ) VALUES ('not-json', 'project-1', 'not-json', 'codex', 'full-access', 'default',
        ${at}, ${at}, 'not json')`;
      expect(yield* KeepAwake.hasActiveWork).toBe(false);

      yield* insertThread("checks-unread", {});
      expect(yield* KeepAwake.hasActiveWork).toBe(true);
      yield* sql`DELETE FROM orchestration_v2_projection_threads WHERE thread_id = 'checks-unread'`;

      yield* insertThread("checks-running", { checksPending: true });
      expect(yield* KeepAwake.hasActiveWork).toBe(true);
    }).pipe(Effect.provide(SqlitePersistence.layerMemory)),
);
describe("KeepAwake.holdWithDotIdleGrace", () => {
  const fixture = Effect.gen(function* () {
    const preferences = yield* SubscriptionRef.make({ keepAwake: true, wakeOnReset: true });
    const activity = yield* SubscriptionRef.make({ busy: false, wakeHold: false });
    const dotGrace = yield* KeepAwake.makeDotIdleGrace;
    const transitions = yield* Queue.unbounded<"held" | "released">();
    const hold = Effect.acquireRelease(Queue.offer(transitions, "held"), () =>
      Queue.offer(transitions, "released"),
    ).pipe(Effect.andThen(Effect.never), Effect.scoped);
    yield* KeepAwake.holdWithDotIdleGrace(
      SubscriptionRef.changes(preferences),
      SubscriptionRef.changes(activity),
      dotGrace.wanted,
      hold,
    ).pipe(Effect.forkScoped);
    return { preferences, activity, transitions, renew: dotGrace.renewDotIdleGrace };
  });

  it.effect("releases exactly five minutes after the latest renewal with one hold", () =>
    Effect.gen(function* () {
      const { transitions, renew } = yield* fixture;
      yield* TestClock.adjust("1 second");
      expect(yield* Queue.size(transitions)).toBe(0);

      yield* renew();
      expect(yield* Queue.take(transitions)).toBe("held");
      yield* TestClock.adjust("3 minutes");
      yield* renew();
      yield* TestClock.adjust("299 seconds");
      expect(yield* Queue.size(transitions)).toBe(0);
      yield* TestClock.adjust("1 second");
      expect(yield* Queue.poll(transitions)).toEqual(Option.some("released"));
      expect(yield* Queue.size(transitions)).toBe(0);
    }),
  );

  it.effect("keeps the running-agent and wake holds and gates Dot grace on the setting", () =>
    Effect.gen(function* () {
      const { preferences, activity, transitions, renew } = yield* fixture;
      yield* SubscriptionRef.set(activity, { busy: true, wakeHold: false });
      expect(yield* Queue.take(transitions)).toBe("held");

      yield* renew();
      yield* TestClock.adjust("5 minutes");
      expect(yield* Queue.size(transitions)).toBe(0);
      yield* SubscriptionRef.set(activity, { busy: false, wakeHold: false });
      yield* TestClock.adjust("1 minute");
      expect(yield* Queue.poll(transitions)).toEqual(Option.some("released"));

      yield* SubscriptionRef.set(preferences, { keepAwake: false, wakeOnReset: true });
      yield* renew();
      yield* TestClock.adjust("1 second");
      expect(yield* Queue.size(transitions)).toBe(0);
      yield* SubscriptionRef.set(activity, { busy: false, wakeHold: true });
      expect(yield* Queue.take(transitions)).toBe("held");
      yield* SubscriptionRef.set(activity, { busy: false, wakeHold: false });
      yield* TestClock.adjust("1 minute");
      expect(yield* Queue.poll(transitions)).toEqual(Option.some("released"));
    }),
  );
});
