import { Effect } from "effect";
import { SqlClient } from "effect/sql";

/** Groups the SSO identity provider granted for this login (executor-groups scope). */
export type SsoGroupNames = (idToken: string | null | undefined) => ReadonlyArray<string>;

/** Upserts the claimed groups for the signing-in member. Never rejects. */
export type SsoGroupSync = (
  organization: string,
  member: string,
  groups: ReadonlyArray<string>,
) => Promise<void>;

export const decodeSsoGroups: SsoGroupNames = (idToken) => {
  if (typeof idToken !== "string") return [];
  const parts = idToken.split(".");
  if (parts.length !== 3) return [];
  try {
    const base64 = parts[1].replace(/-/g, "+").replace(/_/g, "/");
    const payload = JSON.parse(atob(base64 + "=".repeat((4 - (base64.length % 4)) % 4))) as {
      executor_groups?: unknown;
      groups?: unknown;
    };
    const claimed = payload.executor_groups ?? payload.groups;
    if (!Array.isArray(claimed)) return [];
    return claimed.filter((group): group is string => typeof group === "string").map(
      (group) => group.trim(),
    ).filter((group) => group.length > 0 && group.length <= 80);
  } catch {
    return [];
  }
};

export const selfHostSsoGroupSync = Effect.gen(function* () {
  const sql = yield* SqlClient.SqlClient;
  const sync: SsoGroupSync = (organization, member, groups) =>
    Effect.gen(function* () {
      for (const raw of groups) {
        const found = yield* sql`select id from hosted_groups
          where organization_id = ${organization} and lower(name) = lower(${raw})`;
        let groupId = found[0]?.id as string | undefined;
        if (groupId === undefined) {
          const inserted = yield* sql`insert into hosted_groups (organization_id, name)
            values (${organization}, ${raw}) returning id`;
          groupId = inserted[0]?.id as string | undefined;
        }
        if (groupId === undefined) continue;
        yield* sql`insert into hosted_group_members (group_id, member_id)
          values (${groupId}, ${member}) on conflict do nothing`;
      }
      yield* Effect.logInfo(`sso-group-sync: ${groups.length} groups (org ${organization})`);
    }).pipe(
      Effect.provideService(SqlClient.SqlClient, sql),
      Effect.withSpan("self-host.sso-group-sync"),
      Effect.ignore,
      Effect.runPromise,
    );
  return sync;
});
