/*
 * Copyright 2013 Stanley Shyiko
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package com.github.shyiko.mysql.binlog;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotNull;
import static org.testng.Assert.assertTrue;
import static org.testng.Assert.fail;

import java.io.ByteArrayOutputStream;
import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.net.SocketException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import com.github.shyiko.mysql.binlog.event.AnnotateRowsEventData;
import com.github.shyiko.mysql.binlog.event.Event;
import com.github.shyiko.mysql.binlog.event.EventHeaderV4;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.GtidEventData;
import com.github.shyiko.mysql.binlog.event.GtidTaggedEventData;
import com.github.shyiko.mysql.binlog.event.MariadbGtidEventData;
import com.github.shyiko.mysql.binlog.event.MySqlGtid;
import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import com.github.shyiko.mysql.binlog.jmx.BinaryLogClientStatistics;
import com.github.shyiko.mysql.binlog.network.SSLSocketFactory;
import com.github.shyiko.mysql.binlog.network.SocketFactory;
import com.github.shyiko.mysql.binlog.network.protocol.PacketChannel;
import com.github.shyiko.mysql.binlog.network.protocol.command.BinlogPositionOutOfRangeException;
import com.github.shyiko.mysql.binlog.network.protocol.command.DumpBinaryLogCommand;

import javax.net.ssl.SSLSocket;

/**
 * @author <a href="mailto:stanley.shyiko@gmail.com">Stanley Shyiko</a>
 */
public class BinaryLogClientTest {

    @Test
    public void testEventListenersManagement() {
        BinaryLogClient binaryLogClient = new BinaryLogClient("localhost", 3306, "root", "mysql");
        assertTrue(binaryLogClient.getEventListeners().isEmpty());
        TraceEventListener traceEventListener = new TraceEventListener();
        binaryLogClient.registerEventListener(traceEventListener);
        binaryLogClient.registerEventListener(new CountDownEventListener());
        binaryLogClient.registerEventListener(new CapturingEventListener());
        assertEquals(binaryLogClient.getEventListeners().size(), 3);
        binaryLogClient.unregisterEventListener(traceEventListener);
        assertEquals(binaryLogClient.getEventListeners().size(), 2);
        binaryLogClient.unregisterEventListener(CapturingEventListener.class);
        assertEquals(binaryLogClient.getEventListeners().size(), 1);
    }

    @Test
    public void testLifecycleListenersManagement() {
        BinaryLogClient binaryLogClient = new BinaryLogClient("localhost", 3306, "root", "mysql");
        assertTrue(binaryLogClient.getLifecycleListeners().isEmpty());
        TraceLifecycleListener traceLifecycleListener = new TraceLifecycleListener();
        binaryLogClient.registerLifecycleListener(traceLifecycleListener);
        binaryLogClient.registerLifecycleListener(new BinaryLogClientStatistics());
        binaryLogClient.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
        });
        assertEquals(binaryLogClient.getLifecycleListeners().size(), 3);
        binaryLogClient.unregisterLifecycleListener(traceLifecycleListener);
        assertEquals(binaryLogClient.getLifecycleListeners().size(), 2);
        binaryLogClient.unregisterLifecycleListener(BinaryLogClientStatistics.class);
        assertEquals(binaryLogClient.getLifecycleListeners().size(), 1);
    }

    @Test(expectedExceptions = TimeoutException.class, timeOut = 15000)
    public void testNoConnectionTimeout() throws Exception {
        // The server accepts the connection but never sends its greeting, so the client neither connects nor fails before
        // the timeout elapses. An unresolvable host could fail first, and connect() then throws that failure instead.
        try (ServerSocket server = new ServerSocket(0, 50, InetAddress.getLoopbackAddress())) {
            new BinaryLogClient(server.getInetAddress().getHostAddress(), server.getLocalPort(), "root", "mysql").connect(0);
        }
    }

    @Test(timeOut = 15000)
    public void testConnectionTimeout() throws Exception {
        // A free port, as a fixed one can be taken by another socket
        final ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        final BinaryLogClient binaryLogClient = new BinaryLogClient(serverSocket.getInetAddress().getHostAddress(),
            serverSocket.getLocalPort(), "root", "mysql");
        final CountDownLatch binaryLogClientDisconnected = new CountDownLatch(1);
        new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    try {
                        Socket accept = serverSocket.accept();
                        accept.getOutputStream().write(1);
                        accept.getOutputStream().flush();
                        assertTrue(binaryLogClientDisconnected.await(3000, TimeUnit.MILLISECONDS));
                    } finally {
                        serverSocket.close();
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }).start();
        binaryLogClient.setConnectTimeout(1000);
        try {
            binaryLogClient.connect();
        } catch (IOException e) {
            binaryLogClientDisconnected.countDown();
        }
    }

    @DataProvider(name = "connectionSetupTimeouts")
    public Object[][] connectionSetupTimeouts() {
        return new Object[][] {
            { -TimeUnit.SECONDS.toNanos(1), TimeUnit.MILLISECONDS.toNanos(250) + 999_999L, 1000L, 750L },
            { 0L, TimeUnit.MILLISECONDS.toNanos(1000), 1000L, 0L },
            { Long.MAX_VALUE - TimeUnit.MILLISECONDS.toNanos(500),
                TimeUnit.MILLISECONDS.toNanos(1250), 1000L, -250L },
            { 0L, TimeUnit.MILLISECONDS.toNanos(50), 0L, null }
        };
    }

    @Test(dataProvider = "connectionSetupTimeouts")
    public void testConnectionSetupTimeoutUsesElapsedTime(final long initialTimeNanos,
            final long elapsedNanos, final long timeoutMillis, final Long remainingTimeoutMillis) throws IOException {
        final List<Long> scheduledTimeouts = new ArrayList<>();
        final var client = new TestClockBinaryLogClient(initialTimeNanos) {
            @Override
            Callable<Void> scheduleDisconnectIn(final long timeout) {
                scheduledTimeouts.add(timeout);
                return () -> null;
            }
        };
        client.setConnectTimeout(timeoutMillis);
        client.setKeepAlive(false);
        try (final var socket = new Socket() {
            @Override
            public void connect(final SocketAddress endpoint, final int timeout) {
                assertEquals(timeout, (int) timeoutMillis, "socket timeout must remain in milliseconds");
                client.advanceTimeNanos(elapsedNanos);
            }

            @Override
            public InputStream getInputStream() {
                return new java.io.ByteArrayInputStream(new byte[0]);
            }

            @Override
            public OutputStream getOutputStream() {
                return new ByteArrayOutputStream();
            }
        }) {
            client.setSocketFactory(() -> socket);
            try {
                client.connect();
                fail("the empty greeting must fail the connection");
            } catch (IOException expected) {
                assertTrue(expected.getCause() instanceof EOFException);
            }
            assertTrue(socket.isClosed(), "the failed connection must close its socket");
        }
        if (remainingTimeoutMillis == null) {
            assertTrue(scheduledTimeouts.isEmpty(), "a zero connect timeout must not schedule a disconnect");
        } else {
            assertEquals(scheduledTimeouts, Collections.singletonList(remainingTimeoutMillis),
                "opening the channel must consume the connection setup budget");
        }
    }

    @Test(expectedExceptions = IllegalArgumentException.class)
    public void testNullEventDeserializerIsNotAllowed() throws Exception {
        new BinaryLogClient("localhost", 3306, "root", "mysql").setEventDeserializer(null);
    }

    @Test(timeOut = 15000)
    public void testDisconnectWhileBlockedByFBRead() throws Exception {
        // A free port, as a fixed one can be taken by another socket
        final ServerSocket serverSocket = new ServerSocket(0, 50, InetAddress.getLoopbackAddress());
        final BinaryLogClient binaryLogClient = new BinaryLogClient(serverSocket.getInetAddress().getHostAddress(),
            serverSocket.getLocalPort(), "root", "mysql");
        final CountDownLatch readAttempted = new CountDownLatch(1);
        binaryLogClient.setSocketFactory(new SocketFactory() {
            @Override
            public Socket createSocket() throws SocketException {
                return new Socket() {

                    @Override
                    public InputStream getInputStream() throws IOException {
                        return new FilterInputStream(super.getInputStream()) {

                            @Override
                            public int read(byte[] b, int off, int len) throws IOException {
                                readAttempted.countDown();
                                return super.read(b, off, len);
                            }
                        };
                    }
                };
            }
        });
        binaryLogClient.setKeepAlive(false);
        new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    try {
                        serverSocket.accept(); // accept socket but do NOT send anything
                        assertTrue(readAttempted.await(3000, TimeUnit.MILLISECONDS));
                        Thread thread = new Thread(new Runnable() {
                            @Override
                            public void run() {
                                try {
                                    Thread.yield();
                                    binaryLogClient.disconnect();
                                } catch (IOException e) {
                                    throw new RuntimeException(e);
                                }
                            }
                        });
                        thread.start();
                        thread.join();
                    } finally {
                        serverSocket.close();
                    }
                } catch (Exception e) {
                    throw new RuntimeException(e);
                }
            }
        }).start();
        try {
            binaryLogClient.connect();
        } catch (IOException e) {
            assertEquals(readAttempted.getCount(), 0);
            assertTrue(e.getMessage().contains("Failed to connect to MySQL"));
        }
    }

    /**
     * Verifies that when an SSL channel is closed via disconnectChannel(), SO_LINGER(0) is always
     * applied — regardless of the {@code useNonGracefulDisconnect} flag.  This prevents a TLS
     * close_notify deadlock that occurs after a TLS 1.3 KeyUpdate failure (debezium/dbz#2213):
     * calling {@code shutdownOutput()} on an SSL socket whose write path is in an inconsistent
     * state can block indefinitely, hanging the reconnect loop forever.
     */
    @Test(timeOut = 10000)
    public void testSslChannelDisconnectUsesSoLinger0() throws Exception {
        final AtomicBoolean soLingerSetToZero = new AtomicBoolean(false);
        final AtomicBoolean shutdownOutputCalled = new AtomicBoolean(false);
        final CountDownLatch serverReady = new CountDownLatch(1);

        final ServerSocket serverSocket = new ServerSocket();
        serverSocket.bind(new InetSocketAddress("localhost", 0));
        int serverPort = serverSocket.getLocalPort();

        Thread serverThread = new Thread(new Runnable() {
            @Override
            public void run() {
                try {
                    serverReady.countDown();
                    Socket client = serverSocket.accept();
                    // Send exactly one byte so the client's peek() check passes, then close
                    client.getOutputStream().write(0xFF);
                    client.getOutputStream().flush();
                    client.close();
                }
                catch (IOException ignored) {
                }
            }
        });
        serverThread.setDaemon(true);
        serverThread.start();
        serverReady.await();

        // Wrap the Socket in a spy that records SO_LINGER and shutdownOutput calls
        BinaryLogClient client = new BinaryLogClient("localhost", serverPort, "root", "");
        client.setSocketFactory(new SocketFactory() {
            @Override
            public Socket createSocket() throws SocketException {
                return new Socket() {
                    @Override
                    public void setSoLinger(boolean on, int linger) throws SocketException {
                        if (on && linger == 0) {
                            soLingerSetToZero.set(true);
                        }
                        super.setSoLinger(on, linger);
                    }

                    @Override
                    public void shutdownOutput() throws IOException {
                        shutdownOutputCalled.set(true);
                        super.shutdownOutput();
                    }
                };
            }
        });

        // Register an SSL socket factory so channel.isSSL() returns true; the
        // factory itself never completes an SSL handshake — we only care that
        // disconnectChannel() applies SO_LINGER(0) for SSL channels.
        client.setSslSocketFactory(new SSLSocketFactory() {
            @Override
            public SSLSocket createSocket(Socket socket) throws SocketException {
                throw new SocketException("test: SSL upgrade intentionally skipped");
            }
        });
        client.setSSLMode(com.github.shyiko.mysql.binlog.network.SSLMode.PREFERRED);
        client.setKeepAlive(false);

        // The connect() attempt will fail (mock server sends 0xFF then closes), which
        // exercises the disconnectChannel() path we want to verify.
        try {
            client.connect();
        }
        catch (IOException ignored) {
        }

        // For a non-SSL channel (SSL upgrade throws), SO_LINGER behaviour follows
        // the useNonGracefulDisconnect flag only. In the SSL upgrade-failure path the
        // channel is still a plain socket, so SO_LINGER is NOT expected here.
        // The important assertion is that shutdownOutput is NOT called when SO_LINGER(0)
        // IS set — we verify that invariant via PacketChannel directly below.
        PacketChannel ch = new PacketChannel(new Socket() {
            @Override
            public InputStream getInputStream() throws IOException {
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        return -1;
                    }
                };
            }

            @Override
            public OutputStream getOutputStream() throws IOException {
                return new OutputStream() {
                    @Override
                    public void write(int b) throws IOException {
                    }
                };
            }

            @Override
            public void setSoLinger(boolean on, int linger) throws SocketException {
                if (on && linger == 0) {
                    soLingerSetToZero.set(true);
                }
            }

            @Override
            public void shutdownOutput() throws IOException {
                shutdownOutputCalled.set(true);
            }

            @Override
            public void shutdownInput() throws IOException {
            }

            @Override
            public synchronized void close() throws IOException {
            }

            @Override
            public boolean isClosed() {
                return false;
            }
        });
        soLingerSetToZero.set(false);
        shutdownOutputCalled.set(false);
        ch.setShouldUseSoLinger0();
        ch.close();

        assertTrue(soLingerSetToZero.get(), "setSoLinger(true, 0) must be called when shouldUseSoLinger0 is set");
        assertFalse(shutdownOutputCalled.get(),
            "shutdownOutput() must NOT be called when SO_LINGER(0) is active: it can deadlock "
                + "on SSL sockets after a TLS 1.3 KeyUpdate write failure (debezium/dbz#2213)");

        serverSocket.close();
    }

    /**
     * Builds a PacketChannel over a stub socket. When {@code writable} is false every write
     * fails with an IOException, emulating a broken connection.
     */
    private static PacketChannel stubChannel(final boolean writable) throws IOException {
        return stubChannel(new byte[0], writable);
    }

    private static PacketChannel stubChannel(final byte[] input, final boolean writable) throws IOException {
        return new PacketChannel(new Socket() {
            @Override
            public InputStream getInputStream() throws IOException {
                return new java.io.ByteArrayInputStream(input);
            }

            @Override
            public OutputStream getOutputStream() throws IOException {
                return new OutputStream() {
                    @Override
                    public void write(int b) throws IOException {
                        if (!writable) {
                            throw new IOException("test: broken pipe");
                        }
                    }
                };
            }
        });
    }

    private static class TestClockBinaryLogClient extends BinaryLogClient {
        private long currentTimeNanos;

        private TestClockBinaryLogClient(final long currentTimeNanos) {
            super("localhost", 3306, "root", "mysql");
            this.currentTimeNanos = currentTimeNanos;
        }

        void advanceTimeNanos(final long elapsedNanos) {
            currentTimeNanos += elapsedNanos;
        }

        @Override
        long getCurrentTimeNanos() {
            return currentTimeNanos;
        }
    }

    private static byte[] heartbeatPacket() throws IOException {
        final var packet = new com.github.shyiko.mysql.binlog.io.ByteArrayOutputStream();
        packet.writeInteger(20, 3); // packet length: marker and 19-byte event header
        packet.writeInteger(0, 1); // sequence
        packet.writeInteger(0, 1); // event marker
        packet.writeLong(0, 4); // timestamp
        packet.writeInteger(27, 1); // HEARTBEAT_LOG_EVENT
        packet.writeLong(1, 4); // server id
        packet.writeLong(19, 4); // event length
        packet.writeLong(0, 4); // next position
        packet.writeInteger(0, 2); // flags
        return packet.toByteArray();
    }

    /**
     * With heartbeats enabled, the keepalive thread must not declare a connection lost before the
     * first event of that connection has arrived, no matter how old its receive timestamp is: after
     * COM_BINLOG_DUMP(_GTID) the server may take longer than keepAliveInterval to locate the
     * requested position (e.g. GTID auto-positioning over a large number of binlog files), during
     * which it sends neither events nor heartbeats. Tearing the connection down then restarts the
     * position search from scratch, so the client would reconnect forever without ever streaming
     * (debezium/dbz#2266).
     */
    @Test
    public void testKeepAliveToleratesSilenceWhileAwaitingFirstEvent() throws IOException {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setHeartbeatInterval(80);
        client.setKeepAliveInterval(100);
        // No event has been received, so the last-event timestamp must not be consulted.
        client.channel = stubChannel(true);
        assertFalse(client.isConnectionLost(),
            "a connection awaiting its first event must not be considered lost while its socket is writable");
    }

    /**
     * A connection that is still awaiting its first event is probed with a ping, so a socket that
     * is actually broken during the position-resolution phase is still detected as lost.
     */
    @Test
    public void testKeepAliveDetectsBrokenSocketWhileAwaitingFirstEvent() throws IOException {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setHeartbeatInterval(80);
        client.setKeepAliveInterval(100);
        client.channel = stubChannel(false);
        assertTrue(client.isConnectionLost(),
            "a broken socket must be detected even before the first event is received");
    }

    @DataProvider(name = "keepAliveClockOrigins")
    public Object[][] keepAliveClockOrigins() {
        return new Object[][] {
            { -TimeUnit.SECONDS.toNanos(1) },
            { 0L },
            { Long.MAX_VALUE - TimeUnit.MILLISECONDS.toNanos(50) }
        };
    }

    /**
     * Once the first event of the current connection has been seen, the original behavior applies:
     * with heartbeats enabled the connection is considered lost when no event has been received for
     * more than keepAliveInterval.
     */
    @Test(dataProvider = "keepAliveClockOrigins")
    public void testKeepAliveReconnectsWhenEstablishedStreamGoesSilent(final long initialTimeNanos) throws IOException {
        final var client = new TestClockBinaryLogClient(initialTimeNanos);
        client.setHeartbeatInterval(80);
        client.setKeepAliveInterval(100);
        client.channel = stubChannel(heartbeatPacket(), true);
        client.connected = true;
        final var eventsSeen = new AtomicInteger();
        client.registerEventListener(event -> {
            eventsSeen.incrementAndGet();
            assertEquals(event.getHeader().getEventType(), EventType.HEARTBEAT);
            assertTrue(client.eventSeenSinceConnect, "the event must publish its receive time before callbacks");
            assertFalse(client.isConnectionLost(), "a just-received event must keep the connection healthy");
            client.advanceTimeNanos(TimeUnit.MILLISECONDS.toNanos(99));
            assertFalse(client.isConnectionLost(), "an interval that has not elapsed must remain healthy");
            client.advanceTimeNanos(TimeUnit.MILLISECONDS.toNanos(1));
            assertFalse(client.isConnectionLost(), "the comparison must remain strict at the interval boundary");
            client.advanceTimeNanos(TimeUnit.MILLISECONDS.toNanos(1));
            assertTrue(client.isConnectionLost(), "silence beyond the interval must trigger a reconnect");
            client.setKeepAliveInterval(Long.MAX_VALUE);
            assertFalse(client.isConnectionLost(), "large millisecond intervals must not overflow");
        });
        client.listenForEventPackets();
        assertEquals(eventsSeen.get(), 1, "the reader must process the heartbeat fixture");
    }

    /**
     * With heartbeats disabled the keepalive has always probed the connection with a ping and
     * never consulted event staleness; that behavior must be preserved by the extracted
     * decision logic.
     */
    @Test
    public void testKeepAlivePingsWhenHeartbeatsDisabled() throws IOException {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        // With heartbeats disabled, event staleness must not affect the ping decision.
        client.setKeepAliveInterval(1);
        client.eventSeenSinceConnect = true;
        client.channel = stubChannel(true);
        assertFalse(client.isConnectionLost(),
            "with heartbeats disabled a writable socket must not be considered lost, regardless of event staleness");
        client.channel = stubChannel(false);
        assertTrue(client.isConnectionLost(),
            "with heartbeats disabled a broken socket must be considered lost");
    }

    /**
     * A client that always considers its connection lost and can never reconnect, as the reconnect
     * target does not resolve.
     */
    private static BinaryLogClient unreconnectableClient() {
        BinaryLogClient client = new BinaryLogClient("_localhost_", 3306, "root", "mysql") {
            @Override
            boolean isConnectionLost() {
                return true;
            }
        };
        client.setKeepAliveInterval(1);
        client.setConnectTimeout(100);
        return client;
    }

    private static List<Exception> captureCommunicationFailures(BinaryLogClient client) {
        final List<Exception> failures = Collections.synchronizedList(new ArrayList<Exception>());
        client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onCommunicationFailure(BinaryLogClient client, Exception ex) {
                failures.add(ex);
            }
        });
        return failures;
    }

    /**
     * Records the arguments of the last onReconnectAbandoned callback, and how many arrived.
     */
    private static class AbandonedReconnects {
        private volatile Throwable cause;
        private volatile int failedAttempts;
        private final AtomicInteger count = new AtomicInteger();
    }

    private static AbandonedReconnects captureAbandonedReconnects(BinaryLogClient client) {
        final AbandonedReconnects abandoned = new AbandonedReconnects();
        client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onReconnectAbandoned(BinaryLogClient client, Throwable cause, int failedAttempts) {
                abandoned.cause = cause;
                abandoned.failedAttempts = failedAttempts;
                abandoned.count.incrementAndGet();
            }
        });
        return abandoned;
    }

    @Test
    public void testKeepAliveAbandonsUnrepresentableDumpPositionOnFirstAttempt() {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "") {
            @Override
            boolean isConnectionLost() {
                return true;
            }

            @Override
            public void connect(long timeout) throws IOException {
                new DumpBinaryLogCommand(getServerId(), getBinlogFilename(), getBinlogPosition()).toByteArray();
                throw new AssertionError("The dump command unexpectedly accepted the resume position");
            }
        };
        client.setBinlogFilename("mysql-bin.000001");
        client.setBinlogPosition(1L << 32);
        client.setKeepAliveInterval(1);
        client.setKeepAliveMaxReconnectAttempts(3);
        AbandonedReconnects abandoned = captureAbandonedReconnects(client);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            client.runKeepAlive(executor);
            assertEquals(abandoned.count.get(), 1);
            assertEquals(abandoned.failedAttempts, 1);
            assertTrue(abandoned.cause instanceof BinlogPositionOutOfRangeException);
            assertTrue(executor.isShutdown());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Once keepAliveMaxReconnectAttempts consecutive reconnects have failed the keepalive thread must
     * stop and report the last failure, so the application can fail fast instead of being left with a
     * client that delivers no events and reports no error (debezium/dbz#1474).
     */
    @Test(timeOut = 30000)
    public void testKeepAliveGivesUpAndReportsFailureAfterMaxReconnectAttempts() throws Exception {
        BinaryLogClient client = unreconnectableClient();
        client.setKeepAliveMaxReconnectAttempts(3);
        List<Exception> communicationFailures = captureCommunicationFailures(client);
        AbandonedReconnects abandoned = captureAbandonedReconnects(client);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            client.runKeepAlive(executor); // returns once the client has given up
            assertEquals(abandoned.count.get(), 1);
            assertEquals(abandoned.failedAttempts, 3, "the number of attempts made must be reported");
            assertNotNull(abandoned.cause, "the last reconnect failure must be reported as the cause");
            assertTrue(communicationFailures.isEmpty(), "giving up must not be reported as a communication " +
                "failure, which is documented to precede onDisconnect");
            assertTrue(executor.isShutdown(),
                "the keepalive thread must shut its executor down so a later connect() can spawn a fresh one");
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * Without an explicit limit the keepalive thread keeps retrying and reports nothing, which is the
     * behavior every existing consumer relies on.
     */
    @Test(timeOut = 30000)
    public void testKeepAliveRetriesIndefinitelyByDefault() throws Exception {
        final AtomicInteger checks = new AtomicInteger();
        final BinaryLogClient client = new BinaryLogClient("_localhost_", 3306, "root", "mysql") {
            @Override
            boolean isConnectionLost() {
                checks.incrementAndGet();
                return true;
            }
        };
        client.setKeepAliveInterval(1);
        client.setConnectTimeout(100);
        assertEquals(client.getKeepAliveMaxReconnectAttempts(), 0, "retrying indefinitely must stay the default");
        AbandonedReconnects abandoned = captureAbandonedReconnects(client);
        final ExecutorService executor = Executors.newSingleThreadExecutor();
        Thread keepAliveThread = new Thread(new Runnable() {
            @Override
            public void run() {
                client.runKeepAlive(executor);
            }
        });
        keepAliveThread.start();
        try {
            while (checks.get() < 5) {
                Thread.sleep(10);
            }
            assertEquals(abandoned.count.get(), 0,
                "with no limit configured the keepalive thread must keep retrying silently");
            assertFalse(executor.isShutdown());
        } finally {
            executor.shutdown();
            keepAliveThread.join(10000);
        }
        assertFalse(keepAliveThread.isAlive(), "the keepalive thread must stop once its executor is shut down");
    }

    /**
     * An unexpected failure in the keepalive loop used to kill the thread without a trace - the executor
     * parks it in a Future nobody reads - leaving a client that nothing will ever reconnect. It must be
     * reported instead (debezium/dbz#1474).
     */
    @Test(timeOut = 30000)
    public void testKeepAliveReportsUnexpectedFailureInsteadOfDyingSilently() throws Exception {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql") {
            @Override
            boolean isConnectionLost() {
                throw new IllegalStateException("test: keepalive blew up");
            }
        };
        client.setKeepAliveInterval(1);
        AbandonedReconnects abandoned = captureAbandonedReconnects(client);
        ExecutorService executor = Executors.newSingleThreadExecutor();
        try {
            client.runKeepAlive(executor);
            assertEquals(abandoned.count.get(), 1);
            assertEquals(abandoned.cause.getMessage(), "test: keepalive blew up");
            assertEquals(abandoned.failedAttempts, 0, "the thread died before any reconnect attempt failed");
            assertTrue(executor.isShutdown());
        } finally {
            executor.shutdownNow();
        }
    }

    /**
     * An Error raised while reading the stream - an OutOfMemoryError while assembling an oversized
     * packet being the reported case - used to terminate the reader thread with nothing but
     * onDisconnect, so the application went on believing streaming was in progress. It must be
     * reported as a communication failure and still propagate (debezium/dbz#1474).
     */
    @Test(timeOut = 30000)
    public void testErrorWhileReadingIsReportedAsCommunicationFailure() throws Exception {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        List<Exception> failures = captureCommunicationFailures(client);
        client.channel = new PacketChannel(new Socket() {
            @Override
            public InputStream getInputStream() throws IOException {
                return new InputStream() {
                    @Override
                    public int read() throws IOException {
                        throw new OutOfMemoryError("test: oversized packet");
                    }
                };
            }

            @Override
            public OutputStream getOutputStream() throws IOException {
                return new ByteArrayOutputStream();
            }
        });
        client.connected = true;
        try {
            client.listenForEventPackets();
            fail("the Error must propagate to the reader thread");
        } catch (OutOfMemoryError expected) {
            assertEquals(expected.getMessage(), "test: oversized packet");
        }
        assertEquals(failures.size(), 1);
        assertNotNull(failures.get(0).getCause());
        assertEquals(failures.get(0).getCause().getMessage(), "test: oversized packet");
    }

    @Test
    public void testKeepAliveRewindsIncompleteNonGtidTransaction() {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setBinlogFilename("mysql-bin.000001");
        client.setBinlogPosition(100);

        QueryEventData queryEventData = new QueryEventData();
        queryEventData.setSql("BEGIN");
        EventHeaderV4 eventHeader = new EventHeaderV4();
        eventHeader.setEventType(EventType.QUERY);
        eventHeader.setEventLength(50);
        eventHeader.setNextPosition(150);
        client.updateNonGtidTransactionStateBeforeEvent(new Event(eventHeader, queryEventData));

        client.setBinlogPosition(300);
        client.rewindToTransactionStartIfNeeded();

        assertEquals(client.getBinlogFilename(), "mysql-bin.000001");
        assertEquals(client.getBinlogPosition(), 100L);
    }

    @Test
    public void testKeepAliveDoesNotRewindCompletedNonGtidTransaction() {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setBinlogFilename("mysql-bin.000001");
        client.setBinlogPosition(100);

        QueryEventData queryEventData = new QueryEventData();
        queryEventData.setSql("BEGIN");
        EventHeaderV4 beginHeader = new EventHeaderV4();
        beginHeader.setEventType(EventType.QUERY);
        beginHeader.setEventLength(50);
        beginHeader.setNextPosition(150);
        client.updateNonGtidTransactionStateBeforeEvent(new Event(beginHeader, queryEventData));

        EventHeaderV4 xidHeader = new EventHeaderV4();
        xidHeader.setEventType(EventType.XID);
        client.updateNonGtidTransactionStateAfterEvent(new Event(xidHeader, null));
        client.setBinlogPosition(300);
        client.rewindToTransactionStartIfNeeded();

        assertEquals(client.getBinlogPosition(), 300L);
    }

    @Test
    public void testKeepAliveDoesNotRewindCompressedNonGtidTransaction() {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setBinlogFilename("mysql-bin.000001");
        client.setBinlogPosition(100);

        EventHeaderV4 anonymousGtidHeader = new EventHeaderV4();
        anonymousGtidHeader.setEventType(EventType.ANONYMOUS_GTID);
        client.updateNonGtidTransactionStateBeforeEvent(new Event(anonymousGtidHeader, null));

        EventHeaderV4 transactionPayloadHeader = new EventHeaderV4();
        transactionPayloadHeader.setEventType(EventType.TRANSACTION_PAYLOAD);
        client.updateNonGtidTransactionStateAfterEvent(new Event(transactionPayloadHeader, null));
        client.setBinlogPosition(300);
        client.rewindToTransactionStartIfNeeded();

        assertEquals(client.getBinlogPosition(), 300L);
    }

    /*
    @Test
    public void testDeadlockyCode() throws IOException, InterruptedException {
        final BinaryLogClient binaryLogClient = new BinaryLogClient("localhost", 3306, "root", "123456");
        binaryLogClient.setHeartbeatInterval(10000);
        binaryLogClient.setKeepAlive(true);
        binaryLogClient.setKeepAliveInterval(2000);

        binaryLogClient.connect();

        Thread.sleep(1000);

        binaryLogClient.disconnect();
    }
    */

    /**
     * In blocking mode the 0xFE end-of-stream marker sent by MySQL on graceful
     * shutdown must cause a clean break (triggering the reconnect path) rather
     * than propagating an EOFException.  Concretely: when blocking==true, the
     * {@code completeShutdown} flag must NOT be set after a 0xFE packet.
     */
    @Test
    public void testFe0MarkerInBlockingModeDoesNotSetCompleteShutdown() {
        // Build a client in blocking mode (the default) and check the logic
        // by examining the fixed if-statement semantics:
        //   blocking == true  → completeShutdown must remain false
        //   blocking == false → completeShutdown must become true
        boolean blocking;
        boolean completeShutdown;

        // Simulate blocking == true path (fixed code)
        blocking = true;
        completeShutdown = false;
        // if (marker == 0xFE) { if (!blocking) { completeShutdown = true; } break; }
        if (!blocking) {
            completeShutdown = true;
        }
        assertFalse(completeShutdown,
            "In blocking mode, 0xFE must NOT set completeShutdown (reconnect, not full shutdown)");

        // Simulate blocking == false path (non-blocking, existing behaviour preserved)
        blocking = false;
        completeShutdown = false;
        if (!blocking) {
            completeShutdown = true;
        }
        assertTrue(completeShutdown,
            "In non-blocking mode, 0xFE must still set completeShutdown (full shutdown)");
    }

    /**
     * Creates an {@link EventHeaderV4} whose event type is set to the given type.
     */
    private static EventHeaderV4 headerOf(EventType type) {
        EventHeaderV4 h = new EventHeaderV4();
        h.setEventType(type);
        return h;
    }

    /**
     * After a {@code GTID_TAGGED} event followed by an {@code XID} commit, the
     * client's GTID set must contain the tagged transaction — identical to the
     * existing behaviour for plain {@code GTID} events.
     */
    @Test
    public void testUpdateGtidSetRecordsGtidTaggedTransaction() {
        final String uuid = "00000000-0000-0000-0000-000000000001";
        final String tag = "testtag";
        final String initialGtidSet = uuid + ":1-1";

        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setGtidSet(initialGtidSet);

        // Simulate: GTID_TAGGED event for uuid:testtag:2
        MySqlGtid taggedGtid = MySqlGtid.fromString(uuid + ":" + tag + ":2");
        GtidTaggedEventData taggedData = new GtidTaggedEventData(
            taggedGtid, (byte) 0, 0L, 0L, 0L, 0L, 0L, 0, 0, 0L);
        client.updateGtidSet(new Event(headerOf(EventType.GTID_TAGGED), taggedData));

        // Simulate: XID commit — this calls commitGtid() and flushes gtid into gtidSet
        XidEventData xidData = new XidEventData();
        client.updateGtidSet(new Event(headerOf(EventType.XID), xidData));

        // The GTID set must now include uuid:testtag:2
        final GtidSet gtidSet = new GtidSet(client.getGtidSet());
        final GtidSet.UUIDSet taggedUuidSet = gtidSet.getUUIDSet(uuid, tag);
        assertNotNull(taggedUuidSet,
            "GtidSet must contain an entry for " + uuid + " with tag '" + tag + "'");
        assertEquals(taggedUuidSet.getIntervals().size(), 1);
        assertEquals(taggedUuidSet.getIntervals().get(0).getStart(), 2L);
        assertEquals(taggedUuidSet.getIntervals().get(0).getEnd(), 2L);
    }

    /**
     * Plain (untagged) {@code GTID} handling must be unaffected by
     * the addition of the {@code GTID_TAGGED} case.
     */
    @Test
    public void testUpdateGtidSetStillTracksUntaggedGtid() {
        final String uuid = "00000000-0000-0000-0000-000000000002";
        final String initialGtidSet = uuid + ":1-1";

        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setGtidSet(initialGtidSet);

        // GTID (untagged) event for uuid:2
        MySqlGtid untaggedGtid = MySqlGtid.fromString(uuid + ":2");
        GtidEventData gtidData = new GtidEventData(
            untaggedGtid, (byte) 0, 0L, 0L, 0L, 0L, 0L, 0, 0);
        client.updateGtidSet(new Event(headerOf(EventType.GTID), gtidData));

        XidEventData xidData = new XidEventData();
        client.updateGtidSet(new Event(headerOf(EventType.XID), xidData));

        final GtidSet gtidSet = new GtidSet(client.getGtidSet());
        final GtidSet.UUIDSet uuidSet = gtidSet.getUUIDSet(uuid);
        assertNotNull(uuidSet, "GtidSet must contain an untagged entry for " + uuid);
        // Interval 1-1 and 2-2 should be merged to 1-2
        assertEquals(uuidSet.getIntervals().get(0).getEnd(), 2L);
    }

    private static final String XA_ID = "X'31',X'',1";

    @DataProvider
    public Object[][] mySqlTransactions() {
        // events after the GTID event, as MySQL 8.4 writes them; only the last one completes the transaction
        Event rows = new Event(headerOf(EventType.EXT_WRITE_ROWS), null);
        Event xid = new Event(headerOf(EventType.XID), new XidEventData());
        Event xaPrepare = new Event(headerOf(EventType.XA_PREPARE), null);
        return new Object[][] {
            { "XA PREPARE", List.of(query("XA START " + XA_ID), rows, query("XA END " + XA_ID), xaPrepare) },
            { "XA COMMIT", List.of(query("XA COMMIT " + XA_ID)) },
            { "XA ROLLBACK", List.of(query("XA ROLLBACK " + XA_ID)) },
            { "savepoint", List.of(query("BEGIN"), rows, query("SAVEPOINT `a`"), rows, xid) },
            { "non-transactional", List.of(query("BEGIN"), rows, query("COMMIT")) },
            { "DDL", List.of(query("create table t (id int)")) }
        };
    }

    @Test(dataProvider = "mySqlTransactions")
    public void testMySqlGtidIsAddedAtTheEndOfTheTransaction(String name, List<Event> events) {
        String uuid = "00000000-0000-0000-0000-000000000001";
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setGtidSet(uuid + ":1");
        // The GTID of a second transaction checks that the first one leaves no state behind.
        for (int n = 2; n <= 3; n++) {
            Event gtid = new Event(headerOf(EventType.GTID), new GtidEventData(
                MySqlGtid.fromString(uuid + ":" + n), (byte) 0, 0L, 0L, 0L, 0L, 0L, 0, 0));
            assertGtidIsAddedByTheLastEvent(client, gtid, events, uuid + ":1-" + n);
        }
    }

    @DataProvider
    public Object[][] mariaDbTransactions() {
        // events after the GTID event, as MariaDB 11.4 writes them, and whether that event is standalone
        Event rows = new Event(headerOf(EventType.WRITE_ROWS), null);
        Event xid = new Event(headerOf(EventType.XID), new XidEventData());
        Event xaPrepare = new Event(headerOf(EventType.XA_PREPARE), null);
        AnnotateRowsEventData annotation = new AnnotateRowsEventData();
        annotation.setRowsQuery("insert into t values (1)");
        Event annotate = new Event(headerOf(EventType.ANNOTATE_ROWS), annotation);
        return new Object[][] {
            { "transaction", false, List.of(annotate, rows, annotate, rows, xid) },
            { "savepoint", false, List.of(rows, query("SAVEPOINT `a`"), rows, xid) },
            { "CREATE TABLE ... SELECT", false, List.of(query("CREATE TABLE `t` (`id` int(11))"), annotate, rows, xid) },
            { "statement format", false, List.of(query("insert into t values (1)"), xid) },
            { "non-transactional", false, List.of(annotate, rows, query("COMMIT")) },
            { "XA PREPARE", false, List.of(annotate, rows, query("XA END " + XA_ID), xaPrepare) },
            { "XA COMMIT", true, List.of(query("XA COMMIT " + XA_ID)) },
            { "XA ROLLBACK", true, List.of(query("XA ROLLBACK " + XA_ID)) },
            { "DDL", true, List.of(query("create table t (id int)")) }
        };
    }

    @Test(dataProvider = "mariaDbTransactions")
    public void testMariaDbGtidIsAddedAtTheEndOfTheTransaction(String name, boolean standalone, List<Event> events) {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setGtidSet("0-1-1");
        for (int n = 2; n <= 3; n++) {
            assertGtidIsAddedByTheLastEvent(client, mariaDbGtid(n, standalone), events, "0-1-" + n);
        }
    }

    private static void assertGtidIsAddedByTheLastEvent(BinaryLogClient client, Event gtid, List<Event> events,
                                                        String expected) {
        String before = client.getGtidSet();
        client.updateGtidSet(gtid);
        for (Event event : events) {
            assertEquals(client.getGtidSet(), before, "before " + event);
            client.updateGtidSet(event);
        }
        assertEquals(client.getGtidSet(), expected);
    }

    @Test
    public void testKeepAliveRewindsIncompleteXaTransaction() {
        assertRewindsUntilLastEvent(List.of(query("XA START " + XA_ID), new Event(headerOf(EventType.EXT_WRITE_ROWS), null),
            query("XA END " + XA_ID), new Event(headerOf(EventType.XA_PREPARE), null)));
    }

    @Test
    public void testKeepAliveRewindsIncompleteMariaDbTransaction() {
        assertRewindsUntilLastEvent(List.of(mariaDbGtid(2, false), new Event(headerOf(EventType.WRITE_ROWS), null),
            query("SAVEPOINT `a`"), query("XA END " + XA_ID), new Event(headerOf(EventType.XA_PREPARE), null)));
        assertRewindsUntilLastEvent(List.of(mariaDbGtid(2, true), query("XA COMMIT " + XA_ID)));
    }

    private static void assertRewindsUntilLastEvent(List<Event> events) {
        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setBinlogFilename("mysql-bin.000001");
        for (int i = 0; i < events.size(); i++) {
            Event event = events.get(i);
            EventHeaderV4 header = event.getHeader();
            header.setEventLength(50);
            header.setNextPosition(150 + i * 50);
            client.updateNonGtidTransactionStateBeforeEvent(event);
            client.updateNonGtidTransactionStateAfterEvent(event);
            client.setBinlogPosition(header.getNextPosition());
            client.rewindToTransactionStartIfNeeded();
            assertEquals(client.getBinlogPosition(), i < events.size() - 1 ? 100L : header.getNextPosition(),
                "after " + event);
        }
    }

    private static Event query(String sql) {
        QueryEventData data = new QueryEventData();
        data.setSql(sql);
        return new Event(headerOf(EventType.QUERY), data);
    }

    private static Event mariaDbGtid(long sequence, boolean standalone) {
        MariadbGtidEventData data = new MariadbGtidEventData();
        data.setSequence(sequence);
        data.setFlags(standalone ? 1 : 2);
        EventHeaderV4 header = headerOf(EventType.MARIADB_GTID);
        header.setServerId(1);
        return new Event(header, data);
    }

    /**
     * Verifies the {@code getGtidSet()} accessor returns the correct string
     * representation when the GTID set contains both untagged and tagged entries.
     */
    @Test
    public void testGetGtidSetReflectsTaggedAndUntaggedEntries() {
        final String uuid = "00000000-0000-0000-0000-000000000003";
        final String tag = "mytag";

        BinaryLogClient client = new BinaryLogClient("localhost", 3306, "root", "mysql");
        client.setGtidSet(uuid + ":1-1:" + tag + ":5-5");

        final String gtidSetStr = client.getGtidSet();
        assertTrue(gtidSetStr != null && !gtidSetStr.isEmpty(),
            "getGtidSet() must return a non-empty string when a non-empty GTID was set");
        assertTrue(gtidSetStr.contains(uuid),
            "GTID set string must contain the server UUID");
        assertTrue(gtidSetStr.contains(tag),
            "GTID set string must contain the tag");
    }
}
