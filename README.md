<a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration src="./.github/readme/strip.svg" width="100%" alt="INTERFACE · EVENT STORE: part of AntelopeJS, hexagonal architecture beyond your own code. A glowing button reads Star AntelopeJS."></a>

<div align="center">

# `@antelopejs/interface-event-store`

<a href="https://www.npmjs.com/package/@antelopejs/interface-event-store"><img data-illustration alt="npm" src="https://img.shields.io/npm/v/@antelopejs/interface-event-store?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="./LICENSE"><img data-illustration alt="License" src="https://img.shields.io/npm/l/@antelopejs/interface-event-store?style=for-the-badge&labelColor=000000&color=000000"></a> <a href="https://discord.gg/g4pFt6eXqu"><img data-illustration alt="Discord" src="https://img.shields.io/badge/Discord-18181B?logo=discord&style=for-the-badge&color=000000"></a> <a href="https://interfaces.antelopejs.com/docs/event-store"><img data-illustration alt="Docs" src="https://img.shields.io/badge/Docs-18181B?style=for-the-badge&color=000000"></a> <a href="https://github.com/AntelopeJS/antelopejs"><img data-illustration alt="Star AntelopeJS" src="https://img.shields.io/github/stars/AntelopeJS/antelopejs?label=Star%20AntelopeJS&style=for-the-badge&labelColor=000000&color=000000&logo=github"></a>

**Logs and event data of an AntelopeJS project: append, read, aggregate and purge event streams, away from the main database if the project says so.**

[Documentation](./docs/1.events.md) · [Implementations](#implementations) · [All interfaces and providers](https://github.com/AntelopeJS/antelopejs#ecosystem)

</div>

Audit trails, request logs and tracking events grow without bound. This interface gives them a store of their own. Modules declare event streams and append to them, and the project decides which store holds them.

## What it offers

- `@RegisterEventStream` declares a stream: typed fields, a time field, a retention.
- `append` stores a batch. Each event gets a stable `_id`.
- `read` filters, sorts and pages. `aggregate` counts, sums and averages by field, hour or day.
- `readNewestOfEach` reads the newest events of each value of a field, such as the last runs of every row of a list.
- `RegisterEventRollup` declares figures per hour or day that [outlive the events](./docs/1.events.md#keep-figures-longer-than-the-events).
- `purge`, `rewrite` and `PurgeWorkspace` delete events and erase people from them.
- `CopyEventStreams` moves the events and the figures of a project from one provider to another.

It has no joins, no change feeds and no general updates. Keep business data in [`interface-database`](https://github.com/AntelopeJS/interface-database).

## Implementations

Two packages provide this interface. Load one in your project:

| Package                                                                                  | Notes                                                                       |
| ---------------------------------------------------------------------------------------- | --------------------------------------------------------------------------- |
| [`@antelopejs/event-store-database`](https://github.com/AntelopeJS/event-store-database) | The default event store. Keeps events in the project's main database.       |
| [`@antelopejs/clickhouse`](https://github.com/AntelopeJS/clickhouse)                     | For large volumes. Keeps events in ClickHouse, away from the main database. |

## Requirements

<!-- antelopejs-docs-node:start -->

This package requires Node.js `>=24`.
<!-- antelopejs-docs-node:end -->

## Install

Add the interface to the module that writes or reads events:

```bash
pnpm add @antelopejs/interface-event-store
```

## Quick start

Declare a stream, append to it, and read it back later, one workspace at a time:

```ts
import {
  EventField,
  Filterable,
  GetEventStream,
  RegisterEventStream,
  TimeField,
  WorkspaceEvent,
} from "@antelopejs/interface-event-store";

@RegisterEventStream("page_views", { retention: { days: 90 } })
class PageView extends WorkspaceEvent {
  @TimeField()
  declare viewedAt: Date;

  @Filterable()
  @EventField("string")
  declare path: string;
}

export async function trackView(tenantId: string, path: string) {
  const views = GetEventStream(PageView, tenantId);
  await views.append([{ viewedAt: new Date(), path }]);
}

export async function latestPricingViews(tenantId: string) {
  const views = GetEventStream(PageView, tenantId);
  const { events, next } = await views.read({
    filter: [{ field: "path", op: "contains", value: "/pricing" }],
    limit: 50,
  });
  return { events, next };
}
```

**An appended event is readable within a few seconds, not at once.** Do not read back what you just appended.

A stream that belongs to the whole project extends `ProjectEvent` instead, and `GetEventStream` then takes no workspace.

## Choose a provider

With one provider loaded, every module uses it. With several, the project picks the default one in its own configuration, with the highest `exportPriority`:

```ts fragment [antelope.config.ts]
{
  modules: {
    clickhouse: {
      exportPriority: { "@antelopejs/interface-event-store": 1 },
    },
  },
}
```

**A module cannot set its own priority.** Without `exportPriority`, every provider has priority 0 and the first name in alphabetical order wins, so set it as soon as you load a second provider. To bind one module to another provider than the default, use `importOverrides`. The [configuration guide](https://antelopejs.com/docs/concepts/configuration#interface-bindings) covers both.

Changing the provider does not move the events already stored. [Copy them](./docs/1.events.md#copy-events-to-another-provider) first.

## Documentation

- [Store and read events](./docs/1.events.md)
- [Provider contract and conformance suite](./docs/2.provider-contract.md)

## Compatibility

<!-- antelopejs-docs-compat:start -->

| Package                      | Supported | Tested with |
| ---------------------------- | --------- | ----------- |
| `@antelopejs/interface-core` | `~0.5.1`  | `0.5.5`     |

<!-- antelopejs-docs-compat:end -->

## Contributing

Read [CONTRIBUTING.md](./CONTRIBUTING.md) before you open a pull request. The local checks are:

```bash
pnpm install
pnpm run checks
```

## Part of AntelopeJS

[AntelopeJS](https://github.com/AntelopeJS/antelopejs) is the TypeScript framework where modules depend on contracts and the application chooses the provider, and [AntelopeJS DMS](https://github.com/AntelopeJS/dms) is built on it.

<!-- antelopejs-framework-modules:start -->

| Area         | Contracts                                                                                                                                                                                                                                                                                                                                                                                                                  | Providers                                                                                                                                                                                                                                           |
| ------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| API          | [`interface-api`](https://github.com/AntelopeJS/interface-api) · [`interface-api-util`](https://github.com/AntelopeJS/interface-api-util) · [`interface-data-api`](https://github.com/AntelopeJS/interface-data-api)                                                                                                                                                                                                       | [`api`](https://github.com/AntelopeJS/api)                                                                                                                                                                                                          |
| Auth         | [`interface-auth`](https://github.com/AntelopeJS/interface-auth)                                                                                                                                                                                                                                                                                                                                                           | [`auth-jwt`](https://github.com/AntelopeJS/auth-jwt)                                                                                                                                                                                                |
| Database     | [`interface-database`](https://github.com/AntelopeJS/interface-database) · [`interface-database-decorators`](https://github.com/AntelopeJS/interface-database-decorators) · [`interface-database-catalog`](https://github.com/AntelopeJS/interface-database-catalog) · [`interface-mongodb`](https://github.com/AntelopeJS/interface-mongodb) · [`interface-rethinkdb`](https://github.com/AntelopeJS/interface-rethinkdb) | [`postgres`](https://github.com/AntelopeJS/postgres) · [`mysql`](https://github.com/AntelopeJS/mysql) · [`mongodb`](https://github.com/AntelopeJS/mongodb) · [`rethinkdb`](https://github.com/AntelopeJS/rethinkdb)                                 |
| Redis        | [`interface-redis`](https://github.com/AntelopeJS/interface-redis) · [`interface-redis-scheduler`](https://github.com/AntelopeJS/interface-redis-scheduler)                                                                                                                                                                                                                                                                | [`redis`](https://github.com/AntelopeJS/redis)                                                                                                                                                                                                      |
| Email        | [`interface-email`](https://github.com/AntelopeJS/interface-email)                                                                                                                                                                                                                                                                                                                                                         | [`nodemailer`](https://github.com/AntelopeJS/nodemailer) · [`brevo`](https://github.com/AntelopeJS/brevo)                                                                                                                                           |
| File storage | [`interface-file-storage`](https://github.com/AntelopeJS/interface-file-storage)                                                                                                                                                                                                                                                                                                                                           | [`file-storage-local`](https://github.com/AntelopeJS/file-storage-local) · [`file-storage-s3`](https://github.com/AntelopeJS/file-storage-s3)                                                                                                       |
| Payments     | [`interface-payment`](https://github.com/AntelopeJS/interface-payment) · [`interface-subscriptions`](https://github.com/AntelopeJS/interface-subscriptions) · [`interface-stripe`](https://github.com/AntelopeJS/interface-stripe)                                                                                                                                                                                         | [`stripe`](https://github.com/AntelopeJS/stripe) · [`mollie`](https://github.com/AntelopeJS/mollie) · [`checkout-com`](https://github.com/AntelopeJS/checkout-com) · [`payment-subscriptions`](https://github.com/AntelopeJS/payment-subscriptions) |

<!-- antelopejs-framework-modules:end -->

## License

[Apache-2.0](./LICENSE)
