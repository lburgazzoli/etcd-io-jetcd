---
name: jetcd-migrate
description: Assess or migrate Java applications and tests from jetcd 0.8.x (grpc-java) to the Vert.x gRPC client. Use for jetcd upgrade failures, removed client APIs, dependency conflicts, or changes in streaming and retry behavior.
---

# Migrate a jetcd application

For a review, report affected call sites, safe replacements and decisions that
need application context. Leave files unchanged. For an implementation, make
the supported changes and verify them in the consuming project.

## Establish the baseline

- Find the resolved jetcd version in each affected module and identify the
  requested target artifact or checkout. Check the actual signatures. Early
  Vert.x snapshots can also carry a 0.8.x version. If you have the matching
  jetcd checkout, consult its `docs/upgrade.md` for the full migration table.
- Follow `io.etcd.jetcd` imports into client factories, dependency injection,
  helpers, method references, mocks and integration tests. Identify whether
  other libraries also use grpc-java, Netty or Vert.x.
- When practical, compile the unchanged consumer first. Record existing
  failures separately. Use the project's wrapper and version management.

## Align the build

Use Java 21 or later for compilation, tests and runtime. Keep
`io.etcd:jetcd-core` and align the other jetcd modules, including `jetcd-test`,
to the same target. Recompile dependent modules even when source still builds.
Old and new APIs share package names but have incompatible JVM signatures.

Check the runtime graph for Vert.x 5 and Netty 4.2 conflicts. Inspect framework
BOMs before overriding individual transitive versions. Remove grpc-java only
where jetcd was its sole consumer. Declare Guava directly where the application
imports it. Avoid changing unrelated dependency versions.

## Update callers by type

Work from factories outward. Resolve the receiver type before replacing a
method. For example, `GetOption.newBuilder()` becomes `GetOption.builder()`,
while protobuf `RangeRequest.newBuilder()` stays unchanged.

| Area | Migration |
| --- | --- |
| Client | Change `Client.builder().endpoints(url)` to `Client.builder(url)`. For builders configured in stages, move endpoint selection to construction and retain the other settings. A bare `Client.builder()` is ambiguous. |
| Discovery | Use full endpoint URLs or URI collections. Map `target(...)` according to its resolver. Use `Client.builder(ServiceResolvers.dnsSrv(name))` for SRV records. Round robin is the default. Review custom policies separately. |
| Services | Replace `listMember()` with `listMembers()` and `alarmDisarm(member)` with `disarmAlarm(member)` for a `NOSPACE` alarm. |
| Options | Use `builder()` on jetcd option types. For get, delete and watch, replace `isPrefix(flag)` with `withPrefix(flag)`. For `withPrefix(bytes)`, check that the operation key is the same prefix before switching to `withPrefix()`. Preserve explicit ranges. |
| Accessors | Use record accessors such as `limit()`, `revision()`, `prevKV()`, `leaseId()` and `autoRetry()`. Keep `getEndKey()` when callers expect an `Optional`. The record's `endKey()` may be null. |
| Events and responses | Use `event.eventType()`, `event.keyValue()` and `event.prevKV()`. Keep `event.keyValue().getValue()`, `response.getKvs()` and `grant.getID()`. Check `LeaderKey` and `AlarmMember` record accessors too. |
| Timed grants | Change `lease.grant(60, 500, TimeUnit.MILLISECONDS)` to `lease.grant(60, Duration.ofMillis(500))`. Keep the TTL in seconds and preserve timeout units and precision. |
| Streaming | Replace jetcd uses of `StreamObserver` with `Lease.Listener`, `Maintenance.Listener` or their callback overloads. Preserve error and completion callbacks. Keep the handles from keepalive, snapshot and `Election.observe` until the stream ends or the owner closes it. |

Compile again after updating the factories and callers. Check custom
implementations for new methods such as `Client.closeAsync()`,
`Watch.watchAsync(...)` and `Watch.Watcher.closeAsync()`, and changed return types.

## Check behavior that compilation misses

Apply only the checks relevant to the consumer. When semantics are unclear,
retain the affected behavior for review and continue independent changes.

- **TLS and credentials.** Configure TLS explicitly through `httpClientOptions`
  and `io.etcd.jetcd.common.vertx.Ssl`. An HTTPS URL alone is insufficient.
  Preserve CA trust, hostname verification and client certificates. Keep
  builder credentials as `SecureByteSequence` through client shutdown for token
  refresh. A factory returning a client must also arrange credential cleanup.
  The Auth service's user and role operations still take `ByteSequence`.
- **Metadata.** Use string headers for fixed text metadata. Automatic token
  requests omit those headers. Flag interceptors, authority overrides, binary
  metadata and auth-specific headers without a faithful replacement.
- **Transport.** Remove `useVertx()`. Review `waitForReady`, `keepaliveTime`
  and `keepaliveWithoutCalls`, which no longer affect the transport.
  `leaseKeepAliveTimeout` replaces only the initial lease response timeout
  part of the old `keepaliveTimeout`. It does not configure channel pings.
- **Lifecycle.** Replace `executorService(pool)` with explicit asynchronous
  continuations where needed. Keep blocking work off event loops. Close jetcd
  before shutting down an application-owned Vert.x instance.
- **Watches.** When a write depends on readiness, chain it from `watchAsync`
  or await readiness on an application thread. Keep the watcher open through
  event delivery. Recoverable errors can precede further events.
- **Timeouts and retries.** Keep `future.get(n, unit)` for a caller wait limit.
  Use `kv.get(key, duration)` or `kv.get(key, options, duration)` for an RPC
  deadline. Preserve write retry settings. An ambiguous failure can follow a
  committed write. Cancel abandoned lock or campaign futures. Review status
  handling for `EtcdException.getErrorCode()` and `InvalidStatusException.actualStatus()`.

## Verify the consumer

Use the applicable commands in the affected module, adjusting paths for
multi-module builds and the project's integration test tasks.

```sh
./mvnw dependency:tree '-Dincludes=io.etcd:*,io.vertx:*,io.netty:*,io.grpc:*'
./mvnw verify
```

```sh
./gradlew dependencies --configuration runtimeClasspath
./gradlew check
```

Exercise changed paths against a disposable cluster. For example, verify that
a prefix watch receives a write after readiness, an attached lease renews and
the registration closes. With `EtcdClusterExtension`, read `clientEndpoints()`
after startup. Test authentication, TLS and reconnects where used.

Report what changed, what passed, what remains unverified and any unresolved
decisions with file locations. If the target cannot be resolved, identify the
missing artifact or repository without substituting a different release.
