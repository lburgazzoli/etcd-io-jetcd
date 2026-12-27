# Watch Implementation

## Overview

Each watcher manages its own dedicated gRPC stream with automatic reconnection.

## Architecture

```
WatchClient
  └── WatchConnection (per watcher)
        ├── WatchStateMachine    - Lifecycle management
        ├── WatchStream          - gRPC bidirectional stream
        ├── WatchResponseProcessor - Response parsing
        └── WatchReconnectionManager - Retry with backoff
```

## State Machine

The state machine and `Watch.Listener.onStateChange` use the same `WatchState` enum.
A watch starts in `CONNECTING`, moves to `SUBSCRIBING` and enters `WATCHING`
when etcd confirms the subscription. A recoverable failure moves the watch to
`RECONNECTING`. Each retry starts again at `CONNECTING`. Closing the watch
from any state moves it to the terminal `CLOSED` state.

## Key Behaviors

1. **Watch creation** - Sends create request, waits for server confirmation
2. **Event processing** - Runs listener callbacks serially on Vert.x workers. The owning context requests one message at a time and waits for the listener after assembling a response.
3. **Auto-resume** - On disconnect, waits for an in-flight callback to return before choosing the resume revision.
4. **Cancellation** - Closes the transport independently of listener callbacks. The completion callback follows earlier notifications.
5. **Progress notifications** - `watcher.requestProgress()` requests an update for one stream. `watch.requestProgress()` requests one for each active watcher.

## Response headers

Each watch stream can be routed to a different etcd member when the client has
multiple endpoints. The response header's `member_id` identifies the member
that sent the response. Two watchers can therefore receive the same events at
the same store revision with different member IDs. When comparing their
notifications, compare the events and the revision fields your test needs.

## Usage

Use `watch(...)` to get a watcher immediately. Use `watchAsync(...)` when
the subscription must be active before a write. This example waits on an
application thread and closes the watcher after the first event or a timeout.

```java
ByteSequence key = ByteSequence.from("/config/example", StandardCharsets.UTF_8);
CompletableFuture<WatchEvent> first = new CompletableFuture<>();
try (Watch.Watcher watcher = client.getWatchClient()
    .watchAsync(key, response -> response.getEvents().forEach(first::complete),
        first::completeExceptionally)
    .orTimeout(5, TimeUnit.SECONDS).join()) {
    client.getKVClient().put(key, ByteSequence.from("ready", StandardCharsets.UTF_8))
        .get(5, TimeUnit.SECONDS);
    WatchEvent event = first.get(5, TimeUnit.SECONDS);
    System.out.println(event.keyValue().getKey().toString(StandardCharsets.UTF_8));
}
```

The example treats the first error as terminal for its own wait. For a
long-lived subscription, handle transient errors without closing the watcher.
To watch a prefix, pass `WatchOption.builder().withPrefix().build()` after the key.
Use `Watch.Listener` for `onRetry` and `onStateChange` notifications.

## Reconnection

A clean server end closes the watcher and delivers `onCompleted` once. A terminal
status such as `PERMISSION_DENIED` or an oversized response delivers `onError`
before completion. To resume after an oversized message, raise the inbound limit
or request fragmented responses and start a new watch from the pending revision.

After a transport failure, the watcher waits for pending callbacks before it
resubscribes. The retry budget covers failures up to the server's creation
acknowledgement. A successful acknowledgement resets that budget. The defaults
are 10 retries with exponential backoff from 500 ms to 30 seconds and 250 ms
of jitter. Set `withReconnectJitter(Duration.ZERO)` to disable jitter. Otherwise,
use a positive jitter smaller than the initial delay. Use `withMaxReconnectAttempts(-1)` for unlimited retries.

`watchAsync` stays pending through transient failures until the server confirms
the subscription. An error notification can therefore be followed by events.
Closing the watcher or the watch client cancels pending retries.

Set `withRequireLeader(true)` to send the etcd `hasleader` header on the
original and replacement streams. This lets etcd signal loss of leadership so
the client can retry instead of remaining attached to an isolated member.
When etcd cancels watch creation, the listener receives the server's reason.
An invalid managed token triggers a refresh and reconnect. A permission denial
closes the watch without invalidating the token.
