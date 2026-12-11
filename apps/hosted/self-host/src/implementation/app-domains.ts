import { Effect, Option, Schema } from "effect";
import { Config } from "effect";
import { SqlClient } from "effect/sql";
import { AppUiHostnameLabel } from "@executor-js/hosted-server/app-ui/contracts";
import { HttpServerRequest, HttpServerResponse } from "effect/http";

/** Read-only shape of the `appAddresses(...)` object built in routes.ts. */
export interface AppUiAddresses {
  readonly fromHost: (
    host: string | undefined,
  ) => Option.Option<{
    readonly find: { readonly slug: string };
    readonly slug: string;
    readonly origin: string;
  }>;
}

export interface AppDomainsConfig {
  readonly base: string | undefined;
  /** CNAME target for `*.<org-slug>.<base>` records; defaults to the dashboard hostname. */
  readonly recordTarget: string | undefined;
  readonly cfToken: string | undefined;
}

export const appDomainsConfig = Effect.gen(function* () {
  const cfToken = yield* Config.String("EXECUTOR_APP_DNS_CF_API_TOKEN").pipe(Config.option);
  const recordTarget = yield* Config.String("EXECUTOR_APP_DNS_RECORD_TARGET").pipe(Config.option);
  return {
    cfToken: Option.getOrUndefined(cfToken),
    recordTarget: Option.getOrUndefined(recordTarget),
  };
});

const servedApp = (sql: SqlClient, appSlug: string, organizationSlug: string) =>
  Effect.gen(function* () {
    const rows = (yield* sql`select a.active_deployment is not null as today,
        exists (select 1 from apps_host_active h where h.app = a.id) as hosted
      from executor_apps a
      join organization o on a.owner = o.id or a.owner = 'organization:' || o.id
      where a.slug = ${appSlug} and o.slug = ${organizationSlug}`) as ReadonlyArray<{
      readonly today: boolean;
      readonly hosted: boolean;
    }>;
    const row = rows[0];
    if (row !== undefined) return row.today === true || row.hosted === true;
    const fallback = (yield* sql`select 1 from executor_apps a
      join organization o on a.owner = o.id or a.owner = 'organization:' || o.id
      where a.slug = ${appSlug} and o.slug = ${organizationSlug} limit 1`) as unknown[];
    return fallback.length > 0;
  }).pipe(Effect.catch(() => Effect.succeed(false)));

/**
 * Caddy `on_demand_tls { ask }` target. Answers 200 only for app page hosts
 * (`<app>.<org>.<EXECUTOR_APP_UI_BASE_URL>`) whose app and organization exist.
 */
export const makeAppUiAskHandler = (addresses: AppUiAddresses, sql: SqlClient) =>
  Effect.gen(function* () {
    const request = yield* HttpServerRequest.HttpServerRequest;
    const url = new URL(request.url, "http://ask.internal");
    const host = (url.searchParams.get("domain") ?? url.searchParams.get("host") ?? "")
      .trim()
      .toLowerCase();
    const target = host === "" ? Option.none() : addresses.fromHost(host);
    if (Option.isNone(target)) return HttpServerResponse.empty({ status: 404 });
    const served = yield* servedApp(sql, target.value.find.slug, target.value.slug);
    return HttpServerResponse.empty({ status: served ? 200 : 404 });
  });

const listOrgSlugs = (sql: SqlClient) =>
  Effect.gen(function* () {
    const rows = (yield* sql`select slug from organization`) as ReadonlyArray<{
      readonly slug: string;
    }>;
    const slugs = new Set<string>();
    for (const row of rows) {
      if (!Schema.is(AppUiHostnameLabel)(row.slug)) continue;
      slugs.add(row.slug.toLowerCase());
    }
    return slugs;
  }).pipe(Effect.catch(() => Effect.succeed(new Set<string>())));

/**
 * Deployed apps that can serve pages. Exact hosts only — blanket org wildcards
 * would shadow other services sharing the zone (e.g. Orbit custom domains).
 */
const listAppHosts = (sql: SqlClient) =>
  Effect.gen(function* () {
    const rows = (yield* sql`select a.slug as app, o.slug as organization
      from executor_apps a
      join organization o on a.owner = o.id or a.owner = 'organization:' || o.id
      where a.active_deployment is not null
        or exists (select 1 from apps_host_active h where h.app = a.id)`) as ReadonlyArray<{
      readonly app: string;
      readonly organization: string;
    }>;
    const hosts = new Set<string>();
    for (const row of rows) {
      const app = row.app.toLowerCase();
      const organization = row.organization.toLowerCase();
      if (!Schema.is(AppUiHostnameLabel)(row.app) || !Schema.is(AppUiHostnameLabel)(row.organization))
        continue;
      hosts.add(`${app}.${organization}`);
    }
    return hosts;
  }).pipe(Effect.catch(() => Effect.succeed(new Set<string>())));

const cfRequest = async (
  token: string,
  path: string,
  init?: { readonly method?: string; readonly body?: unknown },
) => {
  const response = await fetch(`https://api.cloudflare.com/client/v4${path}`, {
    headers: {
      authorization: `Bearer ${token}`,
      "content-type": "application/json",
    },
    method: init?.method ?? "GET",
    ...(init?.body === undefined ? {} : { body: JSON.stringify(init.body) }),
  });
  const body = (await response.json()) as {
    readonly success: boolean;
    readonly result?: unknown;
  };
  if (!body.success) throw new Error(`Cloudflare API answered ${response.status}`);
  return body.result;
};

interface CfRecord {
  readonly id: string;
  readonly name: string;
  readonly content: string;
}

const stripDot = (value: string) => value.replace(/\.+$/u, "").toLowerCase();

/**
 * Ensures every organization has a `*.<slug>.<base>` DNS-only CNAME record for its
 * app pages, and cleans up records for orgs that no longer exist. One pass; errors
 * are swallowed so the loop keeps running.
 */
export const appDomainSweep = (config: AppDomainsConfig, sql: SqlClient) =>
  Effect.gen(function* () {
    const { base, recordTarget, cfToken } = config;
    if (base === undefined || cfToken === undefined) return;
    const target = stripDot(recordTarget ?? base);
    const appHosts = yield* listAppHosts(sql);
    let zoneId: string | undefined;
    let existing: ReadonlyArray<CfRecord> = [];
    try {
      zoneId = yield* Effect.promise(async () => {
        const zones = (await cfRequest(cfToken, `/zones?name=${encodeURIComponent(base)}`)) as
          ReadonlyArray<{ readonly id?: string }>;
        return zones[0]?.id;
      });
      if (zoneId !== undefined) {
        existing = yield* Effect.promise(async () => {
          const collected: CfRecord[] = [];
          for (let page = 1; page <= 4; page += 1) {
            const list = (await cfRequest(
              cfToken,
              `/zones/${zoneId}/dns_records?type=CNAME&per_page=100&page=${page}`,
            )) as ReadonlyArray<CfRecord>;
            collected.push(...list);
            if (list.length < 100) break;
          }
          return collected;
        });
      }
    } catch {
      return;
    }
    if (zoneId === undefined) return;

    const byName = new Map(
      existing.map((record) => [stripDot(record.name), record as CfRecord]),
    );

    for (const host of appHosts) {
      const name = stripDot(`${host}.${base}`);
      const found = byName.get(name);
      try {
        if (found === undefined) {
          yield* Effect.promise(() =>
            cfRequest(cfToken, `/zones/${zoneId}/dns_records`, {
              method: "POST",
              body: { type: "CNAME", name, content: target, proxied: false, ttl: 1 },
            }),
          );
        } else if (stripDot(found.content) !== target) {
          // A record with a different target already exists — assume it belongs to
          // another service on this zone and leave it alone.
          yield* Effect.logWarning(
            `app-domains: ${name} already points at ${found.content}, leaving it alone`,
          );
        }
      } catch {
        // retried by the next sweep
      }
    }

    const suffix = `.${stripDot(base)}`;
    for (const record of existing) {
      const name = stripDot(record.name);
      if (!name.endsWith(suffix)) continue;
      if (stripDot(record.content) !== target) continue;
      const host = name.slice(0, name.length - suffix.length);
      if (host === "") continue;
      if (host.startsWith("*")) {
        // legacy per-org wildcard from an earlier sweep; the zone belongs to us
        // but blanket records shadowed other services' expectations, so remove
        yield* Effect.promise(() =>
          cfRequest(cfToken, `/zones/${zoneId}/dns_records/${record.id}`, {
            method: "DELETE",
          }),
        ).pipe(Effect.catch(() => Effect.void));
        continue;
      }
      if (!appHosts.has(host)) continue;
      try {
        yield* Effect.promise(() =>
          cfRequest(cfToken, `/zones/${zoneId}/dns_records/${record.id}`, {
            method: "DELETE",
          }),
        );
      } catch {
        // retried by the next sweep
      }
    }
    yield* Effect.logInfo(`app-domains: sweep pass (${appHosts.size} app pages)`);
  });
