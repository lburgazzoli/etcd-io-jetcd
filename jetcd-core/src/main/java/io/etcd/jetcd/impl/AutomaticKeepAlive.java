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

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Consumer;

import io.etcd.jetcd.Lease;
import io.etcd.jetcd.common.exception.ErrorCode;
import io.etcd.jetcd.common.exception.EtcdExceptionFactory;
import io.etcd.jetcd.grpc.GrpcService;
import io.etcd.jetcd.lease.LeaseKeepAliveResponse;
import io.etcd.jetcd.support.CloseableClient;
import io.vertx.core.Context;
import io.vertx.core.streams.WriteStream;

/** Renews registered leases on a shared stream and delivers updates to their listeners. */
final class AutomaticKeepAlive {
    private static final int DEFAULT_FIRST_KEEPALIVE_TIMEOUT_MS = 5000;

    private final GrpcService grpc;
    private final io.etcd.jetcd.api.LeaseGrpcClient client;
    private final Map<Long, KeepAliveObserver> observers = new HashMap<>();
    private final Set<LeaseKeepAliveListener> pendingTerminations = ConcurrentHashMap.newKeySet();
    private KeepAliveStream activeStream;
    private Long restartTimer;
    private Long deadlineTimer;
    private CompletableFuture<Void> closeFuture;
    private boolean closed;

    AutomaticKeepAlive(GrpcService grpc) {
        this.grpc = grpc;
        this.client = io.etcd.jetcd.api.LeaseGrpcClient.create(
            grpc.getAuthenticatedGrpcClient(),
            grpc.getServiceResolver().getTarget());
    }

    synchronized CloseableClient register(long leaseId, Lease.Listener listener) {
        if (closed) {
            throw EtcdExceptionFactory.newClosedLeaseClientException();
        }
        var registration = new LeaseKeepAliveListener(grpc.vertx(), Objects.requireNonNull(listener, "listener"));
        observers.computeIfAbsent(leaseId, KeepAliveObserver::new).listeners.add(registration);
        if (activeStream == null && restartTimer == null) {
            startOnEventLoop();
        }
        return new CloseableClient() {
            @Override
            public void close() {
                unregister(leaseId, registration);
            }
        };
    }

    private synchronized void unregister(long leaseId, LeaseKeepAliveListener registration) {
        KeepAliveObserver observer = observers.get(leaseId);
        if (observer != null && observer.listeners.remove(registration) && observer.listeners.isEmpty()) {
            observers.remove(leaseId);
            stopIfIdle();
        }
        registration.cancel();
    }

    private void startOnEventLoop() {
        var vertx = grpc.vertx();
        Context context = vertx.getOrCreateContext();
        if (context.isEventLoopContext()) {
            context.runOnContext(ignored -> startForRegisteredListeners());
        } else {
            // Worker callers can share the same pool as blocked listeners.
            var unused = CompletableFuture.runAsync(() -> vertx.runOnContext(ignored -> startForRegisteredListeners()));
        }
    }

    private synchronized void startForRegisteredListeners() {
        if (!closed && !observers.isEmpty()) {
            start();
            if (deadlineTimer == null) {
                deadlineTimer = grpc.vertx().setPeriodic(0, 1000, ignored -> expireLeases());
            }
        }
    }

    private void start() {
        if (closed || activeStream != null || restartTimer != null) {
            return;
        }

        KeepAliveStream stream = new KeepAliveStream();
        activeStream = stream;
        client.leaseKeepAlive((writeStream, error) -> {
            if (error == null) {
                startSending(stream, writeStream);
            }
        })
            .onSuccess(readStream -> {
                readStream.pause();
                readStream.endHandler(ignored -> handleStreamEnd(stream, null));
                readStream.exceptionHandler(error -> handleStreamEnd(stream, error));
                readStream.handler(response -> handleResponse(stream, response));
                readStream.resume();
            })
            .onFailure(error -> handleStreamEnd(stream, error));
    }

    synchronized CompletableFuture<Void> close() {
        if (closed) {
            return closeFuture;
        }
        closed = true;
        var error = EtcdExceptionFactory.newClosedLeaseClientException();
        observers.values().forEach(observer -> terminate(observer, listener -> listener.onError(error)));
        observers.clear();
        stopIfIdle();
        closeFuture = CompletableFuture.allOf(pendingTerminations.stream()
            .map(LeaseKeepAliveListener::drained)
            .toArray(CompletableFuture[]::new));
        return closeFuture;
    }

    private void stopIfIdle() {
        if (!observers.isEmpty()) {
            return;
        }
        if (restartTimer != null) {
            grpc.vertx().cancelTimer(restartTimer);
            restartTimer = null;
        }
        if (activeStream != null) {
            closeStream(activeStream);
        }
        if (deadlineTimer != null) {
            grpc.vertx().cancelTimer(deadlineTimer);
            deadlineTimer = null;
        }
    }

    private synchronized void startSending(KeepAliveStream stream,
        WriteStream<io.etcd.jetcd.api.LeaseKeepAliveRequest> requestStream) {
        if (closed || activeStream != stream) {
            requestStream.end();
            return;
        }

        stream.requestStream = requestStream;
        stream.sendTimer = grpc.vertx().setPeriodic(0, 500, ignored -> sendKeepAlives(stream));
    }

    private synchronized void sendKeepAlives(KeepAliveStream stream) {
        if (!closed && activeStream == stream) {
            observers.values().forEach(observer -> sendKeepAlive(observer, stream.requestStream));
        }
    }

    private void sendKeepAlive(KeepAliveObserver observer, WriteStream<io.etcd.jetcd.api.LeaseKeepAliveRequest> stream) {
        if (observer.nextKeepAlive < System.currentTimeMillis()) {
            stream.write(
                io.etcd.jetcd.api.LeaseKeepAliveRequest.newBuilder().setID(observer.leaseId).build());
        }
    }

    private synchronized void handleResponse(KeepAliveStream stream,
        io.etcd.jetcd.api.LeaseKeepAliveResponse leaseKeepAliveResponse) {
        if (closed || activeStream != stream) {
            return;
        }
        final long leaseID = leaseKeepAliveResponse.getID();
        final long ttl = leaseKeepAliveResponse.getTTL();
        KeepAliveObserver observer = observers.get(leaseID);
        if (observer == null) {
            return;
        }

        if (ttl > 0) {
            long now = System.currentTimeMillis();
            observer.nextKeepAlive = now + ttl * 1000 / 3;
            observer.deadline = now + ttl * 1000;
            var response = new LeaseKeepAliveResponse(leaseKeepAliveResponse);
            observer.listeners.forEach(listener -> listener.onNext(response));
        } else {
            observers.remove(leaseID);
            stopIfIdle();
            var error = EtcdExceptionFactory.newEtcdException(ErrorCode.NOT_FOUND, "etcdserver: requested lease not found");
            terminate(observer, listener -> listener.onError(error));
        }
    }

    private synchronized void handleStreamEnd(KeepAliveStream stream, Throwable error) {
        if (closed || activeStream != stream) {
            return;
        }
        closeStream(stream);
        restartTimer = grpc.vertx().setTimer(500, this::reopen);

        if (error != null) {
            var failure = EtcdExceptionFactory.toEtcdException(error);
            observers.values()
                .forEach(observer -> observer.listeners.forEach(listener -> listener.onReconnectError(failure)));
        }
    }

    private synchronized void reopen(long timer) {
        if (restartTimer != null && restartTimer == timer) {
            restartTimer = null;
            if (!observers.isEmpty()) {
                start();
            }
        }
    }

    private void closeStream(KeepAliveStream stream) {
        activeStream = null;
        if (stream.sendTimer != null) {
            grpc.vertx().cancelTimer(stream.sendTimer);
        }
        if (stream.requestStream != null) {
            stream.requestStream.end();
        }
    }

    private synchronized void expireLeases() {
        long now = System.currentTimeMillis();
        observers.values().removeIf(observer -> {
            if (observer.deadline >= now) {
                return false;
            }
            terminate(observer, Lease.Listener::onCompleted);
            return true;
        });
        stopIfIdle();
    }

    private void terminate(KeepAliveObserver observer, Consumer<Lease.Listener> callback) {
        observer.listeners.forEach(listener -> {
            pendingTerminations.add(listener);
            listener.terminate(callback);
            var unused = listener.drained().whenComplete((ignored, error) -> pendingTerminations.remove(listener));
        });
    }

    private static final class KeepAliveStream {
        private WriteStream<io.etcd.jetcd.api.LeaseKeepAliveRequest> requestStream;
        private Long sendTimer;
    }

    private final class KeepAliveObserver {
        private final List<LeaseKeepAliveListener> listeners = new ArrayList<>();
        private final long leaseId;

        private long deadline;
        private long nextKeepAlive;

        KeepAliveObserver(long leaseId) {
            this.nextKeepAlive = System.currentTimeMillis();

            var timeout = grpc.builder().leaseKeepAliveTimeout();
            int initialKeepAliveTimeoutMs = timeout != null
                ? Math.toIntExact(timeout.toMillis())
                : DEFAULT_FIRST_KEEPALIVE_TIMEOUT_MS;
            this.deadline = nextKeepAlive + initialKeepAliveTimeoutMs;
            this.leaseId = leaseId;
        }
    }
}
