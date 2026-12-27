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
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.etcd.jetcd.Lease;
import io.etcd.jetcd.grpc.GrpcService;
import io.etcd.jetcd.lease.LeaseGrantResponse;
import io.etcd.jetcd.lease.LeaseKeepAliveResponse;
import io.etcd.jetcd.lease.LeaseRevokeResponse;
import io.etcd.jetcd.lease.LeaseTimeToLiveResponse;
import io.etcd.jetcd.options.LeaseOption;
import io.etcd.jetcd.support.CloseableClient;
import io.vertx.core.Context;

final class LeaseClient implements Lease {

    private static final Logger LOG = LoggerFactory.getLogger(LeaseClient.class);
    private static final long LISTENER_CLOSE_TIMEOUT_SECONDS = 10;

    private final UnaryRpc rpc;
    private final AutomaticKeepAlive automatic;
    private final ManualKeepAlive manual;

    LeaseClient(GrpcService grpcService) {
        this.rpc = new UnaryRpc(grpcService);
        this.automatic = new AutomaticKeepAlive(grpcService);
        this.manual = new ManualKeepAlive(grpcService, rpc.createRetryPolicy(RetryMode.IDEMPOTENT));
    }

    @Override
    public CompletableFuture<LeaseGrantResponse> grant(long ttl) {
        return rpc.execute(
            io.etcd.jetcd.api.LeaseGrpcClient.LeaseGrant,
            grantRequest(ttl),
            LeaseGrantResponse::new,
            RetryMode.AUTH_ONLY);
    }

    @Override
    public CompletableFuture<LeaseGrantResponse> grant(long ttl, Duration timeout) {
        return rpc.execute(
            io.etcd.jetcd.api.LeaseGrpcClient.LeaseGrant,
            grantRequest(ttl),
            LeaseGrantResponse::new,
            RetryMode.AUTH_ONLY,
            timeout);
    }

    private static io.etcd.jetcd.api.LeaseGrantRequest grantRequest(long ttl) {
        return io.etcd.jetcd.api.LeaseGrantRequest.newBuilder().setTTL(ttl).build();
    }

    @Override
    public CompletableFuture<LeaseRevokeResponse> revoke(long leaseId) {
        return rpc.execute(
            io.etcd.jetcd.api.LeaseGrpcClient.LeaseRevoke,
            io.etcd.jetcd.api.LeaseRevokeRequest.newBuilder()
                .setID(leaseId)
                .build(),
            LeaseRevokeResponse::new,
            RetryMode.REJECTED_ONLY);
    }

    @Override
    public CompletableFuture<LeaseTimeToLiveResponse> timeToLive(long leaseId, LeaseOption option) {
        Objects.requireNonNull(option, "LeaseOption should not be null");

        io.etcd.jetcd.api.LeaseTimeToLiveRequest leaseTimeToLiveRequest = io.etcd.jetcd.api.LeaseTimeToLiveRequest.newBuilder()
            .setID(leaseId)
            .setKeys(option.attachedKeys())
            .build();

        return rpc.execute(
            io.etcd.jetcd.api.LeaseGrpcClient.LeaseTimeToLive,
            leaseTimeToLiveRequest,
            LeaseTimeToLiveResponse::new,
            RetryMode.IDEMPOTENT);
    }

    @Override
    public CloseableClient keepAlive(long leaseId, Lease.Listener listener) {
        return automatic.register(leaseId, listener);
    }

    @Override
    public CompletableFuture<LeaseKeepAliveResponse> keepAliveOnce(long leaseId) {
        return manual.renew(leaseId);
    }

    CompletableFuture<Void> closeAsync() {
        manual.close();
        return automatic.close();
    }

    @Override
    public void close() {
        var notifications = closeAsync();
        // A listener may close the lease client from its own callback.
        if (Context.isOnVertxThread()) {
            return;
        }
        try {
            notifications.get(LISTENER_CLOSE_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (InterruptedException error) {
            Thread.currentThread().interrupt();
        } catch (ExecutionException | TimeoutException error) {
            LOG.warn("Error waiting for lease keepalive listeners to close", error);
        }
    }
}
