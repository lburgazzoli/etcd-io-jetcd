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

package io.etcd.jetcd.options;

import java.time.Duration;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatIllegalArgumentException;

class OptionBuilderTest {
    @Test
    void flagsCanBeEnabledAndResetOnTheSameBuilder() {
        var put = PutOption.builder().withPrevKV().withAutoRetry().withIgnoreLease().withIgnoreValue();
        assertThat(put.build()).isEqualTo(new PutOption(0, true, true, true, true));
        assertThat(put.withPrevKV(false).withAutoRetry(false).withIgnoreLease(false).withIgnoreValue(false).build())
            .isEqualTo(PutOption.DEFAULT);

        var delete = DeleteOption.builder().withPrevKV().withAutoRetry();
        assertThat(delete.build()).isEqualTo(new DeleteOption(null, true, false, true));
        assertThat(delete.withPrevKV(false).withAutoRetry(false).build()).isEqualTo(DeleteOption.DEFAULT);

        var txn = TxnOption.builder().withAutoRetry();
        assertThat(txn.build().autoRetry()).isTrue();
        assertThat(txn.withAutoRetry(false).build()).isEqualTo(TxnOption.DEFAULT);

        var lease = LeaseOption.builder().withAttachedKeys();
        assertThat(lease.build().attachedKeys()).isTrue();
        assertThat(lease.withAttachedKeys(false).build()).isEqualTo(LeaseOption.DEFAULT);
    }

    @Test
    void rejectsInvalidReconnectSettingsBeforeStartingAWatch() {
        assertThatIllegalArgumentException().isThrownBy(() -> WatchOption.builder().withMaxReconnectAttempts(-2).build());
        assertThatIllegalArgumentException()
            .isThrownBy(() -> WatchOption.builder().withInitialReconnectDelay(Duration.ZERO).build());
        assertThatIllegalArgumentException().isThrownBy(() -> WatchOption.builder()
            .withMaxReconnectDelay(WatchOption.DEFAULT_INITIAL_RECONNECT_DELAY).build());
        assertThatIllegalArgumentException()
            .isThrownBy(() -> WatchOption.builder().withReconnectJitter(Duration.ofMillis(-1)).build());
        assertThatIllegalArgumentException().isThrownBy(() -> WatchOption.builder()
            .withReconnectJitter(WatchOption.DEFAULT_INITIAL_RECONNECT_DELAY).build());
    }

    @Test
    void prefixMatchingCanBeEnabledAndReset() {
        var get = GetOption.builder().withPrefix();
        var delete = DeleteOption.builder().withPrefix();
        var watch = WatchOption.builder().withPrefix();
        assertThat(get.build().prefix()).isTrue();
        assertThat(delete.build().prefix()).isTrue();
        assertThat(watch.build().prefix()).isTrue();
        assertThat(get.withPrefix(false).build()).isEqualTo(GetOption.DEFAULT);
        assertThat(delete.withPrefix(false).build()).isEqualTo(DeleteOption.DEFAULT);
        assertThat(watch.withPrefix(false).build()).isEqualTo(WatchOption.DEFAULT);
    }

    @Test
    void shortcutsEnableTheCorrespondingFlags() {
        assertThat(CompactOption.builder().withCompactPhysical().build().physical()).isTrue();
        assertThat(GetOption.builder().withSerializable().withKeysOnly().build())
            .isEqualTo(GetOption.builder().withSerializable(true).withKeysOnly(true).build());
        assertThat(GetOption.builder().withCountOnly().build().countOnly()).isTrue();
        assertThat(WatchOption.builder().withProgressNotify().withCreateNotify().withRequireLeader().withFragment()
            .withPrevKV().withNoPut().build())
            .isEqualTo(WatchOption.builder().withProgressNotify(true).withCreateNotify(true).withRequireLeader(true)
                .withFragment(true).withPrevKV(true).withNoPut(true).build());
        assertThat(WatchOption.builder().withNoDelete().build().noDelete()).isTrue();
    }
}
