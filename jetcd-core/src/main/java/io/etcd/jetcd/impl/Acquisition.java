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
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import io.etcd.jetcd.grpc.GrpcAuth.AuthenticatedRequest;
import io.vertx.core.Future;

/** Handles cancellation and late grants for queued locks and election campaigns. */
final class Acquisition {
    private static final Logger LOG = LoggerFactory.getLogger(Acquisition.class);
    private final AbstractClient rpc;

    Acquisition(AbstractClient rpc) {
        this.rpc = rpc;
    }

    <Req, Resp, T> CompletableFuture<T> execute(
        Supplier<Future<AuthenticatedRequest<Req, Resp>>> requestSupplier,
        Req request,
        Function<Resp, T> resultConvert,
        Function<Throwable, Throwable> exceptionConvert,
        Function<T, CompletableFuture<?>> releaseGrant,
        Runnable removeWaiter) {

        var result = new CompletableFuture<T>();
        var responseReceived = new AtomicBoolean();
        // An ambiguous transport failure may have already granted ownership.
        var execution = rpc.<Void> retryExecutor(false)
            .getStageAsync(attempt -> rpc.prepareRequest(requestSupplier, result, attempt).compose(authenticated -> {
                var reply = AbstractClient.send(authenticated, request);
                if (rpc.grpc().auth().requiresAuth()) {
                    reply.onFailure(error -> {
                        if (attempt.isCancelled()) {
                            removeWaiter.run();
                        }
                    });
                }
                // Observe a late grant before Failsafe can discard a cancelled attempt.
                return reply.<Void> map(response -> {
                    responseReceived.set(true);
                    T grant = resultConvert.apply(response);
                    if (!result.complete(grant)) {
                        releaseLateGrant(releaseGrant, grant);
                    }
                    return null;
                });
            }).toCompletionStage());

        var unusedCancellation = result.whenComplete((value, error) -> {
            // completeOnTimeout can finish normally without receiving a grant.
            if (error != null || !responseReceived.get()) {
                execution.cancel(false);
            }
        });
        var unusedCompletion = execution.whenComplete((ignored, error) -> {
            if (error != null && !result.isDone()) {
                result.completeExceptionally(exceptionConvert.apply(AbstractClient.unwrapCompletion(error)));
            }
        });
        return result;
    }

    static <T> void releaseLateGrant(Function<T, CompletableFuture<?>> release, T value) {
        try {
            var unused = release.apply(value).whenComplete((ignored, error) -> {
                if (error != null) {
                    LOG.warn("Failed to release a grant after cancellation", error);
                }
            });
        } catch (RuntimeException error) {
            LOG.warn("Failed to release a grant after cancellation", error);
        }
    }
}
