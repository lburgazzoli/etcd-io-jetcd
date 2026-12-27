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

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Function;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.etcd.jetcd.Auth;
import io.etcd.jetcd.ClientBuilder;
import io.etcd.jetcd.Cluster;
import io.etcd.jetcd.Election;
import io.etcd.jetcd.KV;
import io.etcd.jetcd.Lease;
import io.etcd.jetcd.Lock;
import io.etcd.jetcd.Maintenance;
import io.etcd.jetcd.Watch;
import io.etcd.jetcd.common.exception.ClosedClientException;
import io.etcd.jetcd.grpc.GrpcService;
import io.vertx.core.Context;

/**
 * Etcd Client implementation.
 */
public final class Client implements io.etcd.jetcd.Client {
    private static final Logger LOG = LoggerFactory.getLogger(Client.class);
    private static final long CLOSE_TIMEOUT_SECONDS = 15;

    private final GrpcService grpcService;
    private final Service<AuthClient> authClient = new Service<>(AuthClient::new);
    private final Service<KVClient> kvClient = new Service<>(KVClient::new);
    private final Service<ClusterClient> clusterClient = new Service<>(ClusterClient::new);
    private final Service<MaintenanceClient> maintenanceClient = new Service<>(MaintenanceClient::new);
    private final Service<LeaseClient> leaseClient = new Service<>(LeaseClient::new);
    private final Service<WatchClient> watchClient = new Service<>(WatchClient::new);
    private final Service<LockClient> lockClient = new Service<>(LockClient::new);
    private final Service<ElectionClient> electionClient = new Service<>(ElectionClient::new);
    private CompletableFuture<Void> shutdown;

    /**
     * Creates a new Client instance from the builder.
     *
     * @param clientBuilder the client builder configuration
     */
    public Client(ClientBuilder clientBuilder) {
        this.grpcService = new GrpcService(clientBuilder.copy());
    }

    @Override
    public Auth getAuthClient() {
        return authClient.get();
    }

    @Override
    public KV getKVClient() {
        return kvClient.get();
    }

    @Override
    public Cluster getClusterClient() {
        return clusterClient.get();
    }

    @Override
    public Maintenance getMaintenanceClient() {
        return maintenanceClient.get();
    }

    @Override
    public Lease getLeaseClient() {
        return leaseClient.get();
    }

    @Override
    public Watch getWatchClient() {
        return watchClient.get();
    }

    @Override
    public Lock getLockClient() {
        return lockClient.get();
    }

    @Override
    public Election getElectionClient() {
        return electionClient.get();
    }

    @Override
    public void close() {
        var closing = closeAsync();
        // Shutdown drains callbacks on Vert.x. Never wait for the caller's own callback or event loop.
        if (Context.isOnVertxThread()) {
            return;
        }
        try {
            closing.get(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } catch (TimeoutException e) {
            LOG.warn("Timeout waiting for Client to close");
        } catch (ExecutionException e) {
            LOG.error("Error closing Client", e.getCause());
        }
    }

    @Override
    public synchronized CompletableFuture<Void> closeAsync() {
        if (shutdown == null) {
            grpcService.beginShutdown();
            shutdown = CompletableFuture.allOf(
                watchClient.closeIfInitialized(WatchClient::closeAsync),
                leaseClient.closeIfInitialized(LeaseClient::closeAsync),
                electionClient.closeIfInitialized(election -> {
                    election.close();
                    return CompletableFuture.completedFuture(null);
                }))
                .orTimeout(CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                .exceptionally(error -> {
                    LOG.warn("Error draining client callbacks", error);
                    return null;
                })
                .thenComposeAsync(ignored -> grpcService.close());
        }
        // Each caller can cancel or time out its own wait without interrupting cleanup.
        return shutdown.copy();
    }

    /** First use and shutdown share the client lock, so a service cannot be created after shutdown starts. */
    private final class Service<T> {
        private final Function<GrpcService, T> factory;
        private T instance;

        Service(Function<GrpcService, T> factory) {
            this.factory = factory;
        }

        T get() {
            synchronized (Client.this) {
                if (shutdown != null) {
                    throw new ClosedClientException("Client is closing");
                }
                if (instance == null) {
                    instance = factory.apply(grpcService);
                }
                return instance;
            }
        }

        CompletableFuture<Void> closeIfInitialized(Function<T, CompletableFuture<Void>> close) {
            if (instance == null) {
                return CompletableFuture.completedFuture(null);
            }
            // A service may complete user futures during shutdown. Run it outside the client lock.
            return CompletableFuture.completedFuture(instance).thenComposeAsync(close);
        }
    }
}
