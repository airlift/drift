/*
 * Copyright (C) 2018 Facebook, Inc.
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
package io.airlift.drift.client;

import io.airlift.drift.transport.client.DriftApplicationException;
import io.airlift.drift.transport.client.DriftClientConfig;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static io.airlift.drift.client.ExceptionClassification.HostStatus.NORMAL;
import static io.airlift.drift.client.ExceptionClassification.HostStatus.OVERLOADED;
import static io.airlift.drift.client.ExceptionClassification.NORMAL_EXCEPTION;
import static org.assertj.core.api.Assertions.assertThat;

public class TestRetryPolicy
{
    @Test
    public void testRetryUserException()
    {
        ExceptionClassification overloaded = new ExceptionClassification(Optional.of(true), OVERLOADED);
        RetryPolicy policy = new RetryPolicy(new DriftClientConfig(), classifier -> {
            if (classifier instanceof TestingUserException) {
                return overloaded;
            }
            return NORMAL_EXCEPTION;
        });
        assertThat(policy.classifyException(new DriftApplicationException(new TestingUserException(), Optional.empty()), true)).isSameAs(overloaded);
        assertThat(policy.classifyException(new TestingUserException(), true)).isSameAs(overloaded);
    }

    @Test
    public void testProvidedResult()
    {
        // classifier has precedence over provided result
        assertThat(classify(Optional.of(true), Optional.of(false))).isEqualTo(Optional.of(true));
        assertThat(classify(Optional.of(false), Optional.of(true))).isEqualTo(Optional.of(false));

        // both set to same
        assertThat(classify(Optional.of(true), Optional.of(true))).isEqualTo(Optional.of(true));
        assertThat(classify(Optional.of(false), Optional.of(false))).isEqualTo(Optional.of(false));

        // only one set
        assertThat(classify(Optional.empty(), Optional.of(true))).isEqualTo(Optional.of(true));
        assertThat(classify(Optional.empty(), Optional.of(false))).isEqualTo(Optional.of(false));
        assertThat(classify(Optional.of(true), Optional.empty())).isEqualTo(Optional.of(true));
        assertThat(classify(Optional.of(false), Optional.empty())).isEqualTo(Optional.of(false));

        // neither set
        assertThat(classify(Optional.empty(), Optional.empty())).isEqualTo(Optional.empty());
    }

    private static Optional<Boolean> classify(Optional<Boolean> classifierResult, Optional<Boolean> providedResult)
    {
        return new RetryPolicy(new DriftClientConfig(), _ -> new ExceptionClassification(classifierResult, NORMAL))
                .classifyException(new DriftApplicationException(new TestingUserException(), providedResult), true).isRetry();
    }

    private static class TestingUserException
            extends Exception {}
}
