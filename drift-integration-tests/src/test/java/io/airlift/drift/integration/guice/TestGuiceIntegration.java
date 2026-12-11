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
package io.airlift.drift.integration.guice;

import com.google.common.net.HostAndPort;
import com.google.common.util.concurrent.ListenableFuture;
import com.google.inject.Injector;
import com.google.inject.Scopes;
import io.airlift.bootstrap.Bootstrap;
import io.airlift.bootstrap.LifeCycleManager;
import io.airlift.drift.TApplicationException;
import io.airlift.drift.TException;
import io.airlift.drift.client.ExceptionClassification;
import io.airlift.drift.client.RetriesFailedException;
import io.airlift.drift.integration.guice.EchoService.EmptyOptionalException;
import io.airlift.drift.integration.guice.EchoService.NullValueException;
import io.airlift.drift.integration.scribe.drift.DriftLogEntry;
import io.airlift.drift.transport.client.MessageTooLargeException;
import io.airlift.drift.transport.netty.buffer.TestingPooledByteBufAllocator;
import io.airlift.drift.transport.netty.client.DriftNettyClientModule;
import io.airlift.drift.transport.netty.server.DriftNettyServerModule;
import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.net.ServerSocket;
import java.util.Optional;
import java.util.OptionalDouble;
import java.util.OptionalInt;
import java.util.OptionalLong;

import static com.google.common.util.concurrent.Futures.getUnchecked;
import static io.airlift.drift.client.ExceptionClassification.HostStatus.NORMAL;
import static io.airlift.drift.client.ExceptionClassification.NORMAL_EXCEPTION;
import static io.airlift.drift.client.address.SimpleAddressSelectorBinder.simpleAddressSelector;
import static io.airlift.drift.client.guice.DriftClientBinder.driftClientBinder;
import static io.airlift.drift.integration.guice.ThrowingService.MAX_FRAME_SIZE;
import static io.airlift.drift.server.guice.DriftServerBinder.driftServerBinder;
import static java.lang.Math.toIntExact;
import static java.net.InetAddress.getLoopbackAddress;
import static java.nio.charset.StandardCharsets.UTF_8;
import static java.util.Arrays.asList;
import static java.util.Arrays.fill;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.fail;

public class TestGuiceIntegration
{
    @Test
    public void testWithoutPooling()
            throws Exception
    {
        test(false);
    }

    @Test
    public void testWithPooling()
            throws Exception
    {
        test(true);
    }

    private static void test(boolean pooling)
            throws Exception
    {
        String bindAddress = getLoopbackAddress().getHostAddress();
        int port = findUnusedPort();
        // Connect to the server's bound loopback address instead of "localhost" to avoid resolving a different loopback address
        String address = HostAndPort.fromParts(bindAddress, port).toString();

        TestingPooledByteBufAllocator testingAllocator = new TestingPooledByteBufAllocator();
        Bootstrap bootstrap = new Bootstrap(
                new DriftNettyServerModule(testingAllocator),
                new DriftNettyClientModule(testingAllocator),
                binder -> {
                    binder.bind(ThrowingServiceHandler.class).in(Scopes.SINGLETON);
                    driftServerBinder(binder).bindService(EchoServiceHandler.class);
                    driftServerBinder(binder).bindService(MismatchServiceHandler.class);
                    driftServerBinder(binder).bindService(ThrowingServiceHandler.class);
                    driftClientBinder(binder).bindDriftClient(EchoService.class).withAddressSelector(simpleAddressSelector());
                    driftClientBinder(binder).bindDriftClient(MismatchService.class).withAddressSelector(simpleAddressSelector());
                    driftClientBinder(binder).bindDriftClient(ThrowingService.class).withAddressSelector(simpleAddressSelector())
                            .withExceptionClassifier(t -> {
                                if (t instanceof ExampleException) {
                                    boolean retryable = ((ExampleException) t).isRetryable();
                                    return new ExceptionClassification(Optional.of(retryable), NORMAL);
                                }
                                return NORMAL_EXCEPTION;
                            });
                });

        Injector injector = bootstrap
                .setRequiredConfigurationProperty("thrift.server.bind-address", bindAddress)
                .setRequiredConfigurationProperty("thrift.server.port", String.valueOf(port))
                .setRequiredConfigurationProperty("thrift.server.max-frame-size", MAX_FRAME_SIZE.toString())
                .setRequiredConfigurationProperty("thrift.client.connection-pool.enabled", String.valueOf(pooling))
                .setRequiredConfigurationProperty("echo.thrift.client.addresses", address)
                .setRequiredConfigurationProperty("mismatch.thrift.client.addresses", address)
                .setRequiredConfigurationProperty("throwing.thrift.client.addresses", address)
                .setRequiredConfigurationProperty("throwing.thrift.client.min-backoff-delay", "1ms")
                .setRequiredConfigurationProperty("throwing.thrift.client.backoff-scale-factor", "1.0")
                .setRequiredConfigurationProperty("throwing.thrift.client.max-frame-size", MAX_FRAME_SIZE.toString())
                .doNotInitializeLogging()
                .initialize();

        LifeCycleManager lifeCycleManager = injector.getInstance(LifeCycleManager.class);
        EchoService echoService = injector.getInstance(EchoService.class);
        MismatchService mismatchService = injector.getInstance(MismatchService.class);
        ThrowingService throwingService = injector.getInstance(ThrowingService.class);
        ThrowingServiceHandler throwingServiceHandler = injector.getInstance(ThrowingServiceHandler.class);

        try {
            assertEchoService(echoService);

            assertThat(mismatchService.extraClientArgs(123, 456)).isEqualTo(123);
            assertThat(mismatchService.extraServerArgs()).isEqualTo(42);

            assertExceptionClassifier(throwingService);

            assertAnnotatedException(throwingService);

            assertLargeMessage(throwingService, throwingServiceHandler);
        }
        finally {
            lifeCycleManager.stop();
            testingAllocator.close();
        }
    }

    @SuppressWarnings("OptionalAssignedToNull")
    private static void assertEchoService(EchoService service)
            throws NullValueException, EmptyOptionalException
    {
        service.echoVoid();

        assertThat(service.echoBoolean(false)).isFalse();
        assertThat(service.echoBoolean(true)).isTrue();

        assertThat(service.echoByte((byte) 42)).isEqualTo((byte) 42);
        assertThat(service.echoByte((byte) 0xAB)).isEqualTo((byte) 0xAB);
        assertThat(service.echoByte(Byte.MIN_VALUE)).isEqualTo(Byte.MIN_VALUE);
        assertThat(service.echoByte(Byte.MAX_VALUE)).isEqualTo(Byte.MAX_VALUE);

        assertThat(service.echoShort((short) 1234)).isEqualTo((short) 1234);
        assertThat(service.echoShort((short) 0xDEAD)).isEqualTo((short) 0xDEAD);
        assertThat(service.echoShort(Short.MIN_VALUE)).isEqualTo(Short.MIN_VALUE);
        assertThat(service.echoShort(Short.MAX_VALUE)).isEqualTo(Short.MAX_VALUE);

        assertThat(service.echoInt(123_456)).isEqualTo(123_456);
        assertThat(service.echoInt(0xDEADBEEF)).isEqualTo(0xDEADBEEF);
        assertThat(service.echoInt(Integer.MIN_VALUE)).isEqualTo(Integer.MIN_VALUE);
        assertThat(service.echoInt(Integer.MAX_VALUE)).isEqualTo(Integer.MAX_VALUE);

        assertThat(service.echoLong(9_876_543_210L)).isEqualTo(9_876_543_210L);
        assertThat(service.echoLong(0xDEADBEEF_CAFEBABEL)).isEqualTo(0xDEADBEEF_CAFEBABEL);
        assertThat(service.echoLong(Long.MIN_VALUE)).isEqualTo(Long.MIN_VALUE);
        assertThat(service.echoLong(Long.MAX_VALUE)).isEqualTo(Long.MAX_VALUE);

        assertThat(service.echoDouble(123.456)).isEqualTo(123.456);
        assertThat(service.echoDouble(-456.123)).isEqualTo(-456.123);
        assertThat(service.echoDouble(0.0)).isEqualTo(0.0);
        assertThat(service.echoDouble(-0.0)).isEqualTo(-0.0);
        assertThat(service.echoDouble(Double.NEGATIVE_INFINITY)).isEqualTo(Double.NEGATIVE_INFINITY);
        assertThat(service.echoDouble(Double.POSITIVE_INFINITY)).isEqualTo(Double.POSITIVE_INFINITY);
        assertThat(service.echoDouble(Double.NaN)).isNaN();

        assertThat(service.echoString("hello")).isEqualTo("hello");
        assertThatThrownBy(() -> service.echoString(null)).isInstanceOf(NullValueException.class);

        assertThat(service.echoBinary("hello".getBytes(UTF_8))).isEqualTo("hello".getBytes(UTF_8));
        assertThatThrownBy(() -> service.echoBinary(null)).isInstanceOf(NullValueException.class);

        DriftLogEntry logEntry = new DriftLogEntry("abc", "xyz");
        assertThat(service.echoStruct(logEntry)).isEqualTo(logEntry);
        assertThatThrownBy(() -> service.echoStruct(null)).isInstanceOf(NullValueException.class);

        assertThat(service.echoInteger(123_456)).isEqualTo((Integer) 123_456);
        assertThatThrownBy(() -> service.echoInteger(null)).isInstanceOf(NullValueException.class);

        assertThat(service.echoListInteger(asList(123_456, 42))).isEqualTo(asList(123_456, 42));
        assertThatThrownBy(() -> service.echoListInteger(null)).isInstanceOf(NullValueException.class);

        assertThat(service.echoListString(asList("hello", "world"))).isEqualTo(asList("hello", "world"));
        assertThatThrownBy(() -> service.echoListInteger(null)).isInstanceOf(NullValueException.class);

        assertThat(service.echoOptionalInt(OptionalInt.of(123_456))).isEqualTo(123_456);
        assertThatThrownBy(() -> service.echoOptionalInt(OptionalInt.empty())).isInstanceOf(EmptyOptionalException.class);
        assertThatThrownBy(() -> service.echoOptionalInt(null)).isInstanceOf(EmptyOptionalException.class);

        assertThat(service.echoOptionalLong(OptionalLong.of(9_876_543_210L))).isEqualTo(9_876_543_210L);
        assertThatThrownBy(() -> service.echoOptionalLong(OptionalLong.empty())).isInstanceOf(EmptyOptionalException.class);
        assertThatThrownBy(() -> service.echoOptionalLong(null)).isInstanceOf(EmptyOptionalException.class);

        assertThat(service.echoOptionalDouble(OptionalDouble.of(123.456))).isEqualTo(123.456);
        assertThatThrownBy(() -> service.echoOptionalDouble(OptionalDouble.empty())).isInstanceOf(EmptyOptionalException.class);
        assertThatThrownBy(() -> service.echoOptionalDouble(null)).isInstanceOf(EmptyOptionalException.class);

        assertThat(service.echoOptionalString(Optional.of("hello"))).isEqualTo("hello");
        assertThatThrownBy(() -> service.echoOptionalString(Optional.empty())).isInstanceOf(EmptyOptionalException.class);
        assertThatThrownBy(() -> service.echoOptionalString(null)).isInstanceOf(EmptyOptionalException.class);

        assertThat(service.echoOptionalStruct(Optional.of(logEntry))).isEqualTo(logEntry);
        assertThatThrownBy(() -> service.echoOptionalStruct(Optional.empty())).isInstanceOf(EmptyOptionalException.class);
        assertThatThrownBy(() -> service.echoOptionalStruct(null)).isInstanceOf(EmptyOptionalException.class);

        assertThat(service.echoOptionalListInteger(Optional.of(asList(123_456, 42))))
                .isEqualTo(asList(123_456, 42));
        assertThatThrownBy(() -> service.echoOptionalListInteger(Optional.empty())).isInstanceOf(EmptyOptionalException.class);
        assertThatThrownBy(() -> service.echoOptionalListInteger(null)).isInstanceOf(EmptyOptionalException.class);

        assertThat(service.echoOptionalListString(Optional.of(asList("hello", "world"))))
                .isEqualTo(asList("hello", "world"));
        assertThatThrownBy(() -> service.echoOptionalListString(Optional.empty())).isInstanceOf(EmptyOptionalException.class);
        assertThatThrownBy(() -> service.echoOptionalListString(null)).isInstanceOf(EmptyOptionalException.class);
    }

    private static void assertExceptionClassifier(ThrowingService service)
    {
        assertThatThrownBy(() -> service.fail("no-retry", false))
                .hasMessage("no-retry")
                .isInstanceOfSatisfying(ExampleException.class, e -> {
                    assertThat(e.isRetryable()).isFalse();
                    assertThat(e.getSuppressed()).hasOnlyOneElementSatisfying(s ->
                            assertThat(s).isInstanceOf(RetriesFailedException.class)
                                    .hasMessageContaining("Non-retryable exception")
                                    .hasMessageContaining("invocationAttempts: 1,"));
                });

        assertThatThrownBy(() -> service.fail("can-retry", true))
                .hasMessage("can-retry")
                .isInstanceOfSatisfying(ExampleException.class, e -> {
                    assertThat(e.isRetryable()).isTrue();
                    assertThat(e.getSuppressed()).hasOnlyOneElementSatisfying(s ->
                            assertThat(s).isInstanceOf(RetriesFailedException.class)
                                    .hasMessageContaining("Max retry attempts (5) exceeded")
                                    .hasMessageContaining("invocationAttempts: 6,"));
                });
    }

    private static void assertAnnotatedException(ThrowingService service)
    {
        assertThatThrownBy(() -> service.failWithException(true))
                .hasMessage("RETRY")
                .isInstanceOfSatisfying(RetryableException.class, e ->
                        assertThat(e.getSuppressed()).hasOnlyOneElementSatisfying(s ->
                                assertThat(s).isInstanceOf(RetriesFailedException.class)
                                        .hasMessageContaining("Max retry attempts (5) exceeded")
                                        .hasMessageContaining("invocationAttempts: 6,")));

        assertThatThrownBy(() -> service.failWithException(false))
                .hasMessage("NO RETRY")
                .isInstanceOfSatisfying(NonRetryableException.class, e ->
                        assertThat(e.getSuppressed()).hasOnlyOneElementSatisfying(s ->
                                assertThat(s).isInstanceOf(RetriesFailedException.class)
                                        .hasMessageContaining("Non-retryable exception")
                                        .hasMessageContaining("invocationAttempts: 1,")));
    }

    private static void assertLargeMessage(ThrowingService service, ThrowingServiceHandler handler)
    {
        // make sure requests work after sending and receiving too large frame
        receiveTooLargeMessage(service);
        sendTooLargeMessage(service);

        // test that too large frame failures doesn't cause the failure of other requests on the same channel
        ListenableFuture<String> awaitFuture = service.await();
        getUnchecked(handler.waitForAwait());
        assertThat(awaitFuture.isDone()).isFalse();
        receiveTooLargeMessage(service);
        assertThat(awaitFuture.isDone()).isFalse();
        assertThat(service.release()).isEqualTo("OK");
        assertThat(getUnchecked(awaitFuture)).isEqualTo("OK");

        awaitFuture = service.await();
        getUnchecked(handler.waitForAwait());
        assertThat(awaitFuture.isDone()).isFalse();
        sendTooLargeMessage(service);
        assertThat(awaitFuture.isDone()).isFalse();
        assertThat(service.release()).isEqualTo("OK");
        assertThat(getUnchecked(awaitFuture)).isEqualTo("OK");
    }

    private static void receiveTooLargeMessage(ThrowingService service)
    {
        try {
            service.generateTooLargeFrame();
            fail("expected exception");
        }
        catch (TException e) {
            assertThat(e).isInstanceOf(MessageTooLargeException.class)
                    .hasMessageMatching("Frame size .+ exceeded max size .+");
            assertThat(e.getSuppressed().length).isEqualTo(1);
            Throwable t = e.getSuppressed()[0];
            assertThat(t).isInstanceOf(RetriesFailedException.class)
                    .hasMessageContaining("Non-retryable exception")
                    .hasMessageContaining("invocationAttempts: 1,");
        }
    }

    private static void sendTooLargeMessage(ThrowingService service)
    {
        byte[] data = new byte[toIntExact(MAX_FRAME_SIZE.toBytes()) + 1];
        fill(data, (byte) 0xAB);
        try {
            service.acceptBytes(data);
            fail("expected exception");
        }
        catch (TException e) {
            assertThat(e).isInstanceOf(TApplicationException.class)
                    .hasMessageMatching("Frame size .+ exceeded max size .+");
        }
    }

    private static int findUnusedPort()
            throws IOException
    {
        try (ServerSocket socket = new ServerSocket(0, 0, getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }
}
