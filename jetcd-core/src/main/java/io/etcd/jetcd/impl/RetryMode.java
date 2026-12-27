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

import java.net.ConnectException;
import java.nio.channels.ClosedChannelException;

import io.vertx.core.VertxException;
import io.vertx.core.http.HttpClosedException;
import io.vertx.grpc.client.InvalidStatusException;
import io.vertx.grpc.common.GrpcStatus;

/** Determines when an RPC can safely be replayed. */
enum RetryMode {
    /** Reads and writes for which the caller explicitly permits replay. */
    IDEMPOTENT,
    /** Retry only a rejected token or a request that could not reach an endpoint. */
    REJECTED_ONLY,
    /** A lease grant may allocate a second lease even after an apparent routing failure. */
    AUTH_ONLY;

    static RetryMode forWrite(boolean autoRetry) {
        return autoRetry ? IDEMPOTENT : REJECTED_ONLY;
    }

    boolean allows(Throwable error) {
        if (error instanceof UnaryRpc.GrpcResponseException response) {
            if (response.tokenRejected()) {
                return true;
            }
            if (this == REJECTED_ONLY && response.status() == GrpcStatus.UNAVAILABLE) {
                return "there is no address available".equals(response.getMessage())
                    || "there is no connection available".equals(response.getMessage());
            }
        }
        return this == IDEMPOTENT && isTransportFailure(UnaryRpc.originalFailure(error));
    }

    private static boolean isTransportFailure(Throwable error) {
        if (error instanceof InvalidStatusException status) {
            return status.actualStatus() == GrpcStatus.UNAVAILABLE;
        }
        if (error instanceof HttpClosedException || error instanceof ConnectException
            || error instanceof ClosedChannelException) {
            return true;
        }
        // Vert.x can report a socket closed during HTTP/2 setup as a plain VertxException.
        return error instanceof VertxException && "Connection was closed".equals(error.getMessage());
    }
}
