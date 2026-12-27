/*
 * Copyright 2016-2021 The jetcd authors
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.etcd.jetcd.impl;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import io.etcd.jetcd.ByteSequence;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.common.exception.Exceptions;
import io.etcd.jetcd.grpc.GrpcService;
import io.etcd.jetcd.options.WatchOption;
import io.vertx.core.Context;

import static io.etcd.jetcd.common.exception.EtcdExceptionFactory.newClosedWatchClientException;

/**
 * Watch implementation where each watcher manages its own dedicated gRPC stream.
 */
final class WatchClient implements Watch {
    private static final Duration CLOSE_TIMEOUT = Duration.ofSeconds(15);

    private volatile CompletableFuture<Void> closing;
    private final GrpcService grpc;
    private final List<WatchConnection> watchers;
    private final ByteSequence namespace;

    WatchClient(GrpcService grpcService) {
        this.grpc = grpcService;
        this.watchers = new CopyOnWriteArrayList<>();
        this.namespace = grpcService.getNamespace();
    }

    @Override
    public Watcher watch(ByteSequence key, WatchOption option, Listener listener) {
        return createWatcher(key, option, listener);
    }

    @Override
    public CompletableFuture<Watcher> watchAsync(ByteSequence key, WatchOption option, Listener listener) {
        var watcher = createWatcher(key, option, listener);
        CompletableFuture<Watcher> ready = watcher.getReadyFuture().thenApply(v -> watcher);
        // If cancellation or a timeout wins, the caller never gets a handle to close.
        var unused = ready.whenComplete((delivered, error) -> {
            if (delivered != watcher && !watcher.isClosed()) {
                var unusedClose = watcher.closeAsync();
            }
        });
        return ready;
    }

    private synchronized WatchConnection createWatcher(ByteSequence key, WatchOption option, Listener listener) {
        if (closing != null) {
            throw newClosedWatchClientException();
        }

        WatchConnection watcher = new WatchConnection(
            key,
            namespace,
            option,
            listener,
            grpc,
            watchers::remove);

        watchers.add(watcher);
        watcher.start();
        return watcher;
    }

    synchronized CompletableFuture<Void> closeAsync() {
        if (closing == null) {
            closing = CompletableFuture.allOf(watchers.stream()
                .map(watcher -> watcher.closeAsync().thenCompose(ignored -> watcher.callbacksClosed()))
                .toArray(CompletableFuture[]::new));
        }
        return closing;
    }

    @Override
    public void close() {
        var drained = closeAsync();
        if (Context.isOnVertxThread()) {
            return;
        }
        try {
            drained.get(CLOSE_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            // Swallow - we're closing
        }
    }

    @Override
    public void requestProgress() {
        if (closing != null) {
            return;
        }

        for (Watcher watcher : watchers) {
            Exceptions.quietly(watcher::requestProgress);
        }
    }
}
