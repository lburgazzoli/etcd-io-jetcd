---
name: jetcd-migrate
description: Migrate or review Java applications and tests moving from jetcd 0.8.x (grpc-java) to the Vert.x gRPC client. Use for jetcd upgrade failures, removed client APIs, dependency conflicts, or changes in streaming and retry behavior.
---

# Migrate a jetcd application

## Establish the target

Identify the consuming modules, their resolved jetcd version and the target
release or checkout. Use the consumer's build wrapper and version management.
Check both production and test code, including factories, mocks and custom
implementations. For an assessment, report affected call sites and proposed
changes without editing them.

In a jetcd checkout, consult the [upgrade guide](../../../docs/upgrade.md)
and [examples](../../../README.md#quick-start). If using this skill separately,
verify signatures against the target artifact or matching source. Distinguish
grpc-java releases from early Vert.x snapshots. A version number alone may
not identify the transport.

## Align the build

- Use Java 21 or later for compilation, tests and runtime. Recompile downstream
  modules. The package names overlap and the old binaries are incompatible.
- Keep `io.etcd:jetcd-core` and align other jetcd modules to the same target.
  Check the resolved runtime graph for Vert.x 5 and Netty 4.2 conflicts.
  Inspect framework BOMs before changing individual transitive versions.
- Remove grpc-java dependencies only where jetcd was their sole consumer.
  Declare Guava directly where the application imports it.

## Update callers by type

Use resolved symbols or inspect imports before editing. Generated protobuf
builders still use `newBuilder()`, and response wrappers retain getters.

| Existing use | Migration |
| --- | --- |
| `Client.builder().endpoints(url)` | `Client.builder(url)` with a full URL. Pass URI collections directly. For SRV discovery use `Client.builder(ServiceResolvers.dnsSrv(name))`. |
| `useVertx()`, `executorService(pool)` | Remove the transport switch. Move blocking continuations to an application executor, e.g. `thenApplyAsync(fn, pool)`. The application owns any supplied Vert.x instance. |
| `listMember()`, `alarmDisarm(member)` | `listMembers()`, `disarmAlarm(member)` for a `NOSPACE` alarm. |
| `lease.grant(ttl, n, unit)` | Convert the timeout to a `Duration` in the same unit. Keep the TTL in seconds. |
| `GetOption.newBuilder().isPrefix(true)` | `GetOption.builder().withPrefix()` and pass the prefix as the operation key. Apply the same rule to delete and watch. Preserve explicit ranges. |
| `option.getLimit()`, `event.getKeyValue()` | `option.limit()`, `event.keyValue()`. Keep `response.getKvs()` and `event.keyValue().getValue()`. Preserve the optional result of `getEndKey()`. |
| `StreamObserver` for keepalive or snapshot | Use the matching jetcd listener or callbacks. Keep the returned handle until the stream is finished. Retain the handle from `Election.observe` too. |

## Preserve behavior

- Configure TLS explicitly through `httpClientOptions` and `Ssl`. An HTTPS URL
  alone is insufficient. Preserve hostname verification, CA trust and client
  certificates. Use `SecureByteSequence` for builder credentials and keep them
  open through client shutdown for token refresh.
- Inspect interceptors, authority overrides, binary metadata and auth headers
  individually. Fixed string headers exclude automatic token requests. Flag
  any behavior without an equivalent instead of silently dropping it.
- A timeout on `future.get` bounds the caller's wait. Use `kv.get(key, duration)`
  or `kv.get(key, options, duration)` only when an RPC deadline is intended.
  Preserve write retry settings. An ambiguous failure can follow a committed write.
- Await `watchAsync` before a dependent write. Keep watches and leases alive
  for their intended scope. Cancel abandoned lock or campaign futures. Review
  failure handling for `EtcdException.getErrorCode()` and Vert.x
  `InvalidStatusException.actualStatus()`.

## Verify the migration

Compile application and test sources, then run the consumer's relevant tests.
Inspect resolved dependencies with Maven `dependency:tree` or Gradle
`dependencyInsight` on the module's `runtimeClasspath`. Exercise the changed
paths against a disposable cluster, including authentication, watch readiness,
cancellation and timeouts where used. With `EtcdClusterExtension`, read
`clientEndpoints()` after the extension starts.

Report verified changes, tests skipped and unresolved behavioral differences
with file locations. If a target artifact is unavailable, state which checks
remain unverified.
