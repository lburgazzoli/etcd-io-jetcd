# Upgrade to the Vert.x gRPC client

When upgrading from 0.8.x, use Java 21 or later for both the build and runtime.
Keep the Maven coordinate `io.etcd:jetcd-core` and **recompile** your application.
Use the same version for any other jetcd modules, including `jetcd-test`.
See the [transport migration issue](https://github.com/etcd-io/jetcd/issues/1372)
for background.

For an assisted migration, copy the [jetcd-migrate skill directory](../.agents/skills/jetcd-migrate)
into the consuming project's `.agents/skills/` directory. In Codex, try
`$jetcd-migrate Review this application's jetcd usage and list changes that need manual decisions.`

## Align the runtime dependencies

jetcd uses Vert.x 5, which brings Netty 4.2. If your application manages these versions through a framework, BOM, or explicit constraints, align its Vert.x and Netty modules with the versions resolved for jetcd. In particular, a Netty 4.1 constraint can cause linkage errors when Vert.x starts. Remove grpc-java dependencies that you added solely for jetcd and keep the ones required by other parts of your application. [Netty compatibility issue](https://github.com/etcd-io/jetcd/issues/1542) · [Vert.x 5 migration guide](https://vertx.io/docs/guides/vertx-5-migration-guide/)

jetcd no longer declares Guava as an API dependency. If your application imports
`com.google.common` classes, add `com.google.guava:guava` to your own dependencies.

Inspect your application's resolved runtime dependencies with Maven or Gradle.

```sh
mvn dependency:tree -Dscope=runtime '-Dincludes=io.vertx:*,io.netty:*'
./gradlew dependencyInsight --dependency io.netty --configuration runtimeClasspath
./gradlew dependencyInsight --dependency io.vertx --configuration runtimeClasspath
```

## Configure the client

| Previous API | Upgrade |
| --- | --- |
| `Client.builder().endpoints(...)` | Pass endpoint URLs such as `http://localhost:2379`, or an iterable of `URI` values, to `Client.builder(...)`. A bare `host:port` lacks the required URI host. |
| `Client.builder().target(...)` | Pass explicit endpoints or a `ServiceResolver` to `Client.builder(...)`. Use `ServiceResolvers.dnsSrv(...)` if your deployment publishes SRV records. |
| `loadBalancerPolicy("round_robin")` | Pass a Vert.x `LoadBalancer` to `loadBalancer(...)`. The default is `LoadBalancer.ROUND_ROBIN`. |
| `sslContext(...)` | Set Vert.x `HttpClientOptions` with `httpClientOptions(...)`. The `Ssl` helpers configure PEM certificates and ALPN. |
| `authority(...)` | Use an endpoint hostname that matches the server certificate. The builder no longer overrides the authority. |
| `executorService(...)` | Pass an application executor to continuations such as `thenApplyAsync(fn, workers)`. Keep event-loop callbacks short. |
| `headers(Map<Metadata.Key<?>, Object>)` | Use `headers(Map<String, String>)` or `header(String, String)` for fixed text metadata. |
| `interceptor(...)`, `interceptors(...)`, `authInterceptors(...)`, `authHeaders(...)`, `authHeader(...)` | Instrument calls in your application. Fixed headers apply to client operations, while jetcd constructs automatic token requests separately. |
| `user(ByteSequence)`, `password(ByteSequence)` | Pass `SecureByteSequence` instances for credentials and close them after the client shuts down. |

For static endpoints, `https://` alone does not enable TLS. Configure TLS on
the client as shown below. This example combines mTLS, etcd authentication and
a fixed header. Supply `username` and `passwordChars` from your credential source.
[TLS configuration](design/ssl.md) · [DNS SRV configuration](design/dns-srv.md)

```java
import io.etcd.jetcd.Client;
import io.etcd.jetcd.SecureByteSequence;
import io.etcd.jetcd.common.vertx.Ssl;

try (SecureByteSequence user = SecureByteSequence.from(username);
     SecureByteSequence password = SecureByteSequence.from(passwordChars);
     Client client = Client.builder("https://etcd.example.com:2379")
         .httpClientOptions(Ssl.withTrustAndKeyManager(
             "/etc/etcd/pki/ca.crt", "/etc/etcd/pki/client.crt", "/etc/etcd/pki/client.key"))
         .header("x-client-name", "config-service")
         .user(user)
         .password(password)
         .build()) {
    // Use the client while the credentials are open.
}
```

On a Vert.x worker or event loop, including a listener callback, `client.close()`
starts shutdown and returns immediately. Use `client.closeAsync()` to observe
completion without blocking the callback. Cancelling a returned future does
not stop cleanup. Service getters reject calls once shutdown begins.

On a Vert.x event loop, `watcher.close()` also returns immediately. Use
`watcher.closeAsync()` to wait for the watch transport to close. Cancelling
that future affects only your own wait.

Remove calls to `useVertx()`. When jetcd creates Vert.x, it prefers native transport if available and otherwise uses NIO. If you pass a Vert.x instance with `vertx(vertx)`, the application owns that instance. Close the jetcd client before shutting down the shared Vert.x instance.

For direct maintenance calls such as `statusMember(target)`, use a member's
`host:port` or an HTTP(S) URL whose scheme matches the client's TLS setting.
These requests bypass cluster load balancing.

## Update client methods and record accessors

Several API types are now Java records. Update the affected calls when recompiling.
Response wrappers such as `GetResponse` still use methods such as `getKvs()`.

| Type | Previous call | Replacement |
| --- | --- | --- |
| `Cluster` | `cluster.listMember()` | `cluster.listMembers()` |
| `Maintenance` | `maintenance.alarmDisarm(member)` | `maintenance.disarmAlarm(member)` for a `NOSPACE` alarm |
| `AlarmMember` | `member.getMemberId()`, `member.getAlarmType()` | `member.memberId()`, `member.alarmType()` |
| `CompactOption`, `DeleteOption`, `GetOption`, `LeaseOption`, `PutOption`, `WatchOption` | `newBuilder()` | `builder()` |
| `GetOption` | `getLimit()`, `getSortOrder()`, `isKeysOnly()`, `isCountOnly()`, `isSerializable()` | `limit()`, `sortOrder()`, `keysOnly()`, `countOnly()`, `serializable()` |
| `GetOption` | `getMinCreateRevision()`, `getMaxCreateRevision()`, `getMinModRevision()`, `getMaxModRevision()` | `minCreateRevision()`, `maxCreateRevision()`, `minModRevision()`, `maxModRevision()` |
| `GetOption`, `WatchOption` | `getRevision()` | `revision()` |
| `GetOption`, `WatchOption`, `DeleteOption` | `isPrefix()` | `prefix()` |
| `WatchOption` | `isCreatedNotify()`, `isProgressNotify()`, `isNoPut()`, `isNoDelete()` | `createdNotify()`, `progressNotify()`, `noPut()`, `noDelete()` |
| `PutOption` | `option.getLeaseId()`, `option.getPrevKV()` | `option.leaseId()`, `option.prevKV()` |
| `PutOption`, `DeleteOption`, `TxnOption` | `option.isAutoRetry()` | `option.autoRetry()` |
| `WatchOption`, `DeleteOption` | `option.isPrevKV()` | `option.prevKV()` |
| `LeaseOption` | `option.isAttachedKeys()` | `option.attachedKeys()` |
| `CompactOption` | `option.isPhysical()` | `option.physical()` |
| `WatchEvent` | `event.getKeyValue()`, `event.getPrevKV()`, `event.getEventType()` | `event.keyValue()`, `event.prevKV()`, `event.eventType()` |
| `LeaderKey` | `leader.getName()`, `leader.getKey()`, `leader.getRevision()`, `leader.getLease()` | `leader.name()`, `leader.key()`, `leader.revision()`, `leader.lease()` |

For `GetOption`, `DeleteOption` and `WatchOption`, replace `builder.isPrefix(true)`
with `builder.withPrefix()` and `builder.isPrefix(flag)` with `builder.withPrefix(flag)`.
When replacing the deprecated `withPrefix(ByteSequence)`, pass the prefix as
the operation's key. For an explicit range, keep `withRange(endKey)` instead.
The `getEndKey()` accessor still returns an `Optional`, while `endKey()` may be
`null`. Both `getSortField()` and `sortTarget()` return the get option's sort target.

```java
ByteSequence prefix = ByteSequence.from("/config/", StandardCharsets.UTF_8);
GetOption options = GetOption.builder().withPrefix().withKeysOnly().build();
GetResponse keys = client.getKVClient().get(prefix, options, Duration.ofSeconds(5)).get();
```

If you imported `io.etcd.jetcd.Preconditions`, update the import to
`io.etcd.jetcd.common.Preconditions`. The `Constants.REQUIRE_LEADER_KEY`
constant is now a string. For watches, prefer `WatchOption.builder().withRequireLeader().build()`.

## Configure connection timing

Replace `lease.grant(60, 500, TimeUnit.MILLISECONDS)` with
`lease.grant(60, Duration.ofMillis(500))`. The lease TTL remains in seconds.
The new timed `KV.get` overloads also take a `Duration`. If you used a Vert.x
snapshot with a timeout and `TimeUnit` pair, convert that pair to a `Duration`.
Zero and negative durations expire immediately for both operations.

- `connectTimeout(Duration)` controls TCP connection establishment for cluster and direct member requests. It overrides the TCP timeout supplied through `httpClientOptions(...)`. Configure TLS handshake timing separately through `HttpClientOptions`. [Vert.x client options](https://vertx.io/docs/5.2.5/apidocs/io/vertx/core/http/HttpClientOptions.html)
- Remove `waitForReady(...)`. The deprecated setter has no effect. For retryable operations, `retryMaxAttempts` counts retries after the initial attempt and `retryMaxDuration` limits the retry window.
- Use `kv.get(key, Duration.ofSeconds(5))` for one key or `kv.get(key, option, timeout)` for a range. Both deadlines include authentication and retries. A timeout on `CompletableFuture.get` only limits how long the caller waits.
- The second argument to `kv.get` can now be a `Duration` or a `GetOption`. A bare `null` is ambiguous. Use `kv.get(key)` for default options without a deadline.
- KV writes retry after a confirmed invalid token, stale auth revision, or an explicit no-address or no-connection rejection. Use `withAutoRetry()` on the write options if your application can safely repeat the write after a connection failure or `UNAVAILABLE`. A generic `UNKNOWN` or `INVALID_ARGUMENT` response does not trigger a retry.
- Remove `keepaliveTime(...)` and `keepaliveWithoutCalls(...)`. The Vert.x client's `setHttp2KeepAliveTimeout(...)` controls how long an idle pooled connection stays open. Periodic gRPC HTTP/2 pings have separate semantics. [gRPC keepalive](https://grpc.io/docs/guides/keepalive/) · [Vert.x HTTP/2 pool timeout](https://vertx.io/docs/5.2.5/apidocs/io/vertx/core/http/HttpClientOptions.html#setHttp2KeepAliveTimeout(int))
- Use `leaseKeepAliveTimeout(Duration)` in place of `keepaliveTimeout(Duration)` to limit the wait for the first lease renewal response.
- Lease grants retry only after a confirmed token rejection. The timeout on `grant(ttl, Duration.ofSeconds(5))` covers authentication, retries, and the grant response.

## Locks and elections

Use `tryLock(name, leaseId)` with a positive lease to check for immediate
ownership. Contention fails with `LockAlreadyHeldException` and leaves waiters
in place. If a `tryLock` future is cancelled or times out, jetcd skips work
that has not been dispatched. A late reply triggers cleanup only for a newly
created lock whose revision has not changed. Lease expiry or revocation is
the fallback if the reply is lost or cleanup fails.

For a queued `lock` or `campaign`, cancel the returned future if you
stop waiting. A timed `get` alone leaves the request running. Calling
`orTimeout` or `completeOnTimeout` on the original future cancels the queued
RPC when the timeout fires. If a late grant
is received, jetcd attempts to unlock or resign. If the reply is lost, the
lease still controls ownership.

Use a separate lease for each independent acquisition. With password authentication,
jetcd also tries to remove an abandoned waiter using the caller's credentials.
This requires read access to the queue and delete access to the waiter key.
Cleanup leaves the lease intact and skips keys that may have become owners.

Keep the handle returned by `Election.observe(name, listener)` to close an
individual observation. Replace `observeWithCancel` from earlier Vert.x builds
with `observe`. Recompile existing callers and update custom implementations
to return `CloseableClient` instead of `void`.
Closing the handle or the client completes the listener normally.

## Migrate streaming callbacks

Replace `StreamObserver<LeaseKeepAliveResponse>` with `Lease.Listener` or the callback overload of `keepAlive`. Keep the registration handle and close it when you no longer need automatic renewal.

```java
import io.etcd.jetcd.support.CloseableClient;

CloseableClient keepAlive = client.getLeaseClient().keepAlive(
    leaseId,
    response -> System.out.println(response.getTTL()),
    error -> System.err.println(error.getMessage()),
    () -> System.out.println("Lease keepalive completed"));
```

Jetcd delivers callbacks serially for each lease registration on Vert.x workers. A slow listener may skip intermediate heartbeats and reconnect errors while the client continues renewing the lease. Terminal notifications follow the callbacks still pending for the registration. Use `keepAliveOnce(leaseId)` when you need a single renewal response.
These calls share a separate stream and never start periodic renewals.
Transient transport failures follow the retry policy. If etcd rejects a managed
token as invalid or stale, pending renewals share a refreshed token and retry
on a new stream within the same retry budget. A clean end without a
reply fails pending calls with `UNAVAILABLE`. Cancel the future to stop queued
work and retries. A renewal already sent can still take effect.

Other streaming APIs use the same listener pattern. Migrate `snapshot(StreamObserver<SnapshotResponse>)` to `snapshot(Maintenance.Listener)` or the callback overload. Listener and callback overloads now return a `CloseableClient`. Recompile callers and update custom implementations. Closing the handle before completion reports `CANCELLED` to the error callback. Discard any partial backup.

If you only need to write a backup, use `snapshot(OutputStream)` and close the caller-owned stream after the future completes. For a watch that must observe a subsequent write, use `watchAsync(...)` and chain the write after etcd confirms the watch. Keep the returned watcher so you can close it. [Watch behavior](design/watch.md)

Replace uses of `WatchResponseWithError` with the separate `onNext` and
`onError` callbacks on `Watch.Listener`. If you implement or mock the public
interfaces, include `Client.closeAsync()`, `Watch.watchAsync(...)` and
`Watch.Watcher.closeAsync()`.

### Changes since earlier Vert.x snapshots

Recompile watch listeners against the
`WatchState` enum. Replace record checks such as `state instanceof WatchState.Watching`
with `state == WatchState.WATCHING`.

Watch reconnection callbacks now report the retry number, retry limit and cause.
If you constructed retry contexts in an earlier snapshot, use
`new RetryContext(attemptCount, maxAttempts, cause)` in place of the builder.
Remove calls to `type()` and `nextDelay()`. Only reconnections trigger
`onRetry`, and the callback never supplied a delay.

## Handle operation failures

If your application inspected `io.grpc.Status`, check the cause of the
`ExecutionException` or `CompletionException` thrown by `get()` or `join()`.
For `EtcdException`, use `getErrorCode()`. Some calls, including KV writes and
lease grants, can propagate `io.vertx.grpc.client.InvalidStatusException`.
Use `actualStatus()` for those failures. A transport failure can leave the
outcome of a write unknown. Check the stored state before retrying it.

Election calls report `NoLeaderException` or `NotLeaderException` for the corresponding etcd response. Any other RPC failure carries its original status, server message, and cause in an `EtcdException`.

## Migrate integration tests

Replace the old gRPC test resolver with `Client.builder(cluster.clientEndpoints())`
after the JUnit extension starts. For tests that restart the cluster and change
ports, use `Client.builder(EtcdClusterEndpointResolver.create(cluster.cluster()))`
where `cluster` is the `EtcdClusterExtension`. See the [JUnit example](../README.md#testing).

Test clusters now keep etcd data inside each container by default. For tests that
need a host data directory, opt in with `Etcd.builder().withMountedDataDirectory(true)` or
`EtcdClusterExtension.builder().withMountDirectory(true)`. Standalone
`EtcdContainer` instances use the same default. Call
`withShouldMountDataDirectory(true)` before `start()` to mount a host directory.
