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
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiPredicate;
import java.util.function.Function;
import java.util.function.Supplier;

import io.etcd.jetcd.common.exception.ErrorCode;
import io.etcd.jetcd.common.exception.EtcdException;
import io.etcd.jetcd.common.exception.EtcdExceptionFactory;
import io.etcd.jetcd.common.vertx.Failsafe;
import io.etcd.jetcd.grpc.GrpcAuth.AuthenticatedRequest;
import io.etcd.jetcd.grpc.GrpcService;
import io.etcd.jetcd.support.Errors;
import io.vertx.core.Future;
import io.vertx.core.Timer;
import io.vertx.grpc.client.InvalidStatusException;
import io.vertx.grpc.common.GrpcStatus;
import io.vertx.grpc.common.ServiceMethod;
import io.vertx.grpc.common.WireFormat;

import dev.failsafe.ExecutionContext;
import dev.failsafe.RetryPolicy;
import dev.failsafe.RetryPolicyBuilder;

/** Executes authenticated unary calls and maps transport failures at the service boundary. */
class UnaryRpc {
    private final GrpcService grpcService;
    private final Function<Throwable, Throwable> exceptionConvert;

    UnaryRpc(GrpcService grpcService) {
        this(grpcService, UnaryRpc::originalFailure);
    }

    UnaryRpc(GrpcService grpcService, Function<Throwable, Throwable> exceptionConvert) {
        this.grpcService = grpcService;
        this.exceptionConvert = exceptionConvert;
    }

    boolean requiresAuth() {
        return grpcService.auth().requiresAuth();
    }

    Throwable failure(Throwable error) {
        return exceptionConvert.apply(unwrapCompletion(error));
    }

    <S> RetryPolicy<S> createRetryPolicy(RetryMode mode) {
        RetryPolicyBuilder<S> policy = RetryPolicy.<S> builder()
            .handleIf(mode::allows)
            .withMaxRetries(grpcService.builder().retryMaxAttempts())
            .withBackoff(
                grpcService.builder().retryDelay(),
                grpcService.builder().retryMaxDelay(),
                grpcService.builder().retryChronoUnit());

        if (grpcService.builder().retryMaxDuration() != null) {
            policy = policy.withMaxDuration(grpcService.builder().retryMaxDuration());
        }

        return policy.build();
    }

    /**
     * Converts Future of Type S to CompletableFuture of Type T.
     *
     * @param  sourceFuture  the Future to wrap
     * @param  resultConvert the result converter
     * @return               a {@link CompletableFuture} wrapping the given {@link Future}
     */
    static <S, T> CompletableFuture<T> completable(Future<S> sourceFuture, Function<S, T> resultConvert) {
        return sourceFuture.compose(
            result -> Future.succeededFuture(resultConvert.apply(result)),
            error -> Future.<T> failedFuture(EtcdExceptionFactory.toEtcdException(error)))
            .toCompletionStage().toCompletableFuture();
    }

    <Req, Resp, T> CompletableFuture<T> execute(
        ServiceMethod<Resp, Req> method,
        Req message,
        Function<Resp, T> resultConvert,
        RetryMode mode) {

        return invoke(method, message, resultConvert, mode, null);
    }

    <Req, Resp, T> CompletableFuture<T> execute(
        ServiceMethod<Resp, Req> method,
        Req request,
        Function<Resp, T> resultConvert,
        RetryMode mode,
        Duration timeout) {

        long timeoutNanos = TimeUnit.NANOSECONDS.convert(timeout);
        if (timeoutNanos <= 0) {
            return CompletableFuture.failedFuture(deadlineExceeded());
        }
        final Deadline<T> deadline;
        try {
            deadline = new Deadline<>(grpcService.vertx().timer(timeoutNanos, TimeUnit.NANOSECONDS));
        } catch (RejectedExecutionException error) {
            return CompletableFuture.failedFuture(error);
        }

        return invoke(method, request, resultConvert, mode, deadline);
    }

    private <Req, Resp, T> CompletableFuture<T> invoke(
        ServiceMethod<Resp, Req> method,
        Req request,
        Function<Resp, T> resultConvert,
        RetryMode mode,
        Deadline<T> deadline) {

        Supplier<Future<AuthenticatedRequest<Req, Resp>>> open = () -> grpcService.auth().request(method);
        var execution = this.<Resp> retry(mode, attempt -> {
            var pending = deadline == null ? open.get() : deadline.prepare(open, attempt);
            return pending.compose(authenticated -> send(authenticated, request));
        });
        var response = convert(execution, resultConvert);
        return deadline == null ? response : deadline.enforce(execution, response);
    }

    <S, T> CompletableFuture<T> execute(Supplier<Future<S>> supplier, Function<S, T> resultConvert, RetryMode mode) {
        return convert(retry(mode, ignored -> supplier.get()), resultConvert);
    }

    private <S, T> CompletableFuture<T> convert(CompletableFuture<S> execution, Function<S, T> resultConvert) {
        return execution.thenApply(resultConvert)
            .exceptionallyCompose(error -> CompletableFuture.failedFuture(failure(error)));
    }

    <S> CompletableFuture<S> retry(RetryMode mode, Function<ExecutionContext<S>, Future<S>> operation) {
        return dev.failsafe.Failsafe.with(this.<S> createRetryPolicy(mode))
            .with(Failsafe.vertxScheduler(grpcService.vertx()))
            .getStageAsync(attempt -> operation.apply(attempt).toCompletionStage());
    }

    <Req, Resp> Future<AuthenticatedRequest<Req, Resp>> prepareRequest(
        Supplier<Future<AuthenticatedRequest<Req, Resp>>> requestSupplier,
        CompletableFuture<?> result,
        ExecutionContext<?> attempt) {

        // A retry can start with a fresh attempt context after the caller has cancelled.
        if (result.isDone() || attempt.isCancelled()) {
            return Future.failedFuture(new CancellationException());
        }
        return requestSupplier.get().map(authenticated -> {
            var rpc = authenticated.request();
            var context = grpcService.vertx().getOrCreateContext();
            attempt.onCancel(() -> context.runOnContext(ignored -> rpc.cancel()));
            // The caller may have cancelled while authentication was pending.
            if (result.isDone() || attempt.isCancelled()) {
                rpc.cancel();
                throw new CancellationException();
            }
            return authenticated;
        });
    }

    private static EtcdException deadlineExceeded() {
        return EtcdExceptionFactory.newEtcdException(ErrorCode.DEADLINE_EXCEEDED, "Request deadline exceeded");
    }

    /** One timer covers authentication, backoff and all attempts of a timed call. */
    private final class Deadline<T> {
        private final Timer timer;
        private final CompletableFuture<T> result = new CompletableFuture<>();

        Deadline(Timer timer) {
            this.timer = timer;
        }

        private long remaining() {
            return timer.getDelay(TimeUnit.NANOSECONDS);
        }

        <Req, Resp> Future<AuthenticatedRequest<Req, Resp>> prepare(
            Supplier<Future<AuthenticatedRequest<Req, Resp>>> open, ExecutionContext<?> attempt) {
            if (remaining() <= 0) {
                return Future.failedFuture(deadlineExceeded());
            }
            return prepareRequest(open, result, attempt).map(authenticated -> {
                long nanos = remaining();
                if (nanos <= 0) {
                    authenticated.request().cancel();
                    throw deadlineExceeded();
                }
                authenticated.request().timeout(nanos, TimeUnit.NANOSECONDS);
                return authenticated;
            });
        }

        CompletableFuture<T> enforce(CompletableFuture<?> execution, CompletableFuture<T> response) {
            var unusedCancellation = result.whenComplete((value, error) -> {
                if (error != null) {
                    // Cancel the Failsafe execution itself so the active request is cancelled too.
                    execution.cancel(false);
                }
                timer.cancel();
            });
            timer.onSuccess(ignored -> result.completeExceptionally(deadlineExceeded()))
                .onFailure(result::completeExceptionally);
            var unusedCompletion = response.whenComplete((value, error) -> {
                if (result.isDone()) {
                    return;
                }
                if (remaining() <= 0) {
                    result.completeExceptionally(deadlineExceeded());
                } else if (error != null) {
                    result.completeExceptionally(convertDeadlineFailure(unwrapCompletion(error)));
                } else {
                    result.complete(value);
                }
            });
            return result;
        }

        private Throwable convertDeadlineFailure(Throwable error) {
            if (error instanceof InvalidStatusException status && status.actualStatus() == GrpcStatus.DEADLINE_EXCEEDED) {
                return EtcdExceptionFactory.newEtcdException(ErrorCode.DEADLINE_EXCEEDED, "Request deadline exceeded", status);
            }
            return error;
        }
    }

    static <Req, Resp> Future<Resp> send(AuthenticatedRequest<Req, Resp> authenticated, Req message) {
        return send(authenticated, message, Errors::isRefreshableAuthError);
    }

    static <Req, Resp> Future<Resp> send(AuthenticatedRequest<Req, Resp> authenticated, Req message,
        BiPredicate<GrpcStatus, String> isAuthRejection) {
        var rpc = authenticated.request();
        return rpc.format(WireFormat.PROTOBUF).end(message)
            .compose(ignored -> rpc.response())
            .compose(response -> response.last().recover(error -> {
                // Vert.x exceptions carry the status code. The response carries the server's message.
                if (error instanceof InvalidStatusException status) {
                    String messageFromServer = response.statusMessage();
                    boolean tokenRejected = isAuthRejection.test(status.actualStatus(), messageFromServer)
                        && authenticated.invalidateToken();
                    return Future.failedFuture(new GrpcResponseException(status, messageFromServer, tokenRejected));
                }
                return Future.failedFuture(error);
            }));
    }

    static Throwable originalFailure(Throwable error) {
        return error instanceof GrpcResponseException ? error.getCause() : error;
    }

    private static Throwable unwrapCompletion(Throwable error) {
        while (error instanceof CompletionException && error.getCause() != null) {
            error = error.getCause();
        }
        return error;
    }

    /** Retains the response details while the retry policy evaluates the failure. */
    static final class GrpcResponseException extends RuntimeException {
        /** The status reported by the server. */
        private final GrpcStatus status;
        private final boolean tokenRejected;

        GrpcResponseException(InvalidStatusException cause, String message, boolean tokenRejected) {
            super(message, cause, false, false);
            this.status = cause.actualStatus();
            this.tokenRejected = tokenRejected;
        }

        boolean tokenRejected() {
            return tokenRejected;
        }

        GrpcStatus status() {
            return status;
        }
    }
}
