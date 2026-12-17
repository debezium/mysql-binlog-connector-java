package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventChecksumMismatchException;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.network.SocketFactory;
import org.testng.annotations.Test;

import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.Serializable;
import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertFalse;
import static org.testng.Assert.assertNotEquals;
import static org.testng.Assert.assertTrue;

/**
 * The client reads binary logs written with and without checksums when {@code binlog_checksum} changes, as a replica
 * does. The server sends the binary logs the client reads from as they were written, and refuses those with checksums
 * to a client that has not told it that it reads checksums. A client that verifies the checksums does not deliver an
 * event whose bytes changed on the way, and reads it again after reconnecting.
 */
public class BinlogChecksumIntegrationTest extends AbstractIntegrationTest {

    private static final long DEFAULT_TIMEOUT = BinaryLogClientIntegrationTest.DEFAULT_TIMEOUT;
    private static final long RECONNECT_TIMEOUT = TimeUnit.SECONDS.toMillis(10);
    private static final String MARKER = "bitflip-target";

    @Test
    public void testResumeInBinaryLogWithChecksumsAfterChecksumsAreTurnedOff() throws Exception {
        client.disconnect();
        try {
            master.execute("create table checksum_off_test (id int primary key)",
                "insert into checksum_off_test values (1)");
            slaveContainer.waitForSlaveToBeCurrent(masterContainer);
            // rotates the binary log; the client resumes in the one written with checksums
            slave.execute("set global binlog_checksum = 'NONE'");
            master.execute("insert into checksum_off_test values (2)");
            slaveContainer.waitForSlaveToBeCurrent(masterContainer);

            assertEquals(readWrittenIds(2), List.of(1, 2));
        } finally {
            slave.execute("set global binlog_checksum = 'CRC32'");
        }
    }

    @Test
    public void testKeepReadingAfterChecksumsAreTurnedOn() throws Exception {
        client.disconnect();
        master.execute("create table checksum_on_test (id int primary key)");
        slaveContainer.waitForSlaveToBeCurrent(masterContainer);
        slave.execute("set global binlog_checksum = 'NONE'");
        try {
            CapturingEventListener capturingEventListener = new CapturingEventListener();
            client.registerEventListener(capturingEventListener);
            try {
                // connected while the server writes no checksums
                client.connect(DEFAULT_TIMEOUT);
                slave.execute("set global binlog_checksum = 'CRC32'");
                master.execute("insert into checksum_on_test values (3)");
                capturingEventListener.waitFor(WriteRowsEventData.class, 1, DEFAULT_TIMEOUT);
            } finally {
                client.unregisterEventListener(capturingEventListener);
            }
            assertEquals(ids(capturingEventListener.getEvents(WriteRowsEventData.class)), List.of(3));
        } finally {
            slave.execute("set global binlog_checksum = 'CRC32'");
            if (!client.isConnected()) {
                client.connect(DEFAULT_TIMEOUT);
            }
        }
    }

    @Test
    public void testEventChangedOnTheWayIsReadAgainAfterReconnecting() throws Exception {
        BitFlippingSocketFactory sockets = new BitFlippingSocketFactory(MARKER);
        List<Exception> failures = new CopyOnWriteArrayList<>();
        List<String> values = readMarkerThrough(sockets, true, failures);

        assertTrue(sockets.flipped.get());
        assertEquals(failures.size(), 1, failures.toString());
        assertTrue(failures.get(0) instanceof EventChecksumMismatchException, failures.toString());
        assertFalse(values.isEmpty());
        for (String value : values) {
            assertEquals(value, MARKER);
        }
    }

    @Test
    public void testEventChangedOnTheWayIsDeliveredWithoutVerification() throws Exception {
        BitFlippingSocketFactory sockets = new BitFlippingSocketFactory(MARKER);
        List<Exception> failures = new CopyOnWriteArrayList<>();
        List<String> values = readMarkerThrough(sockets, false, failures);

        assertTrue(sockets.flipped.get());
        assertTrue(failures.isEmpty(), failures.toString());
        assertEquals(values.size(), 1);
        assertNotEquals(values.get(0), MARKER);
    }

    /**
     * Inserts a row with the marker through the master and reads it from the slave with a client of its own, whose
     * connections go through the sockets.
     */
    private List<String> readMarkerThrough(BitFlippingSocketFactory sockets, boolean verifyChecksums,
            List<Exception> failures) throws Exception {
        String table = verifyChecksums ? "checksum_verified_test" : "checksum_unverified_test";
        master.execute("create table " + table + " (id int primary key, value varchar(32))");
        slaveContainer.waitForSlaveToBeCurrent(masterContainer);

        BinaryLogClient bitFlippingClient = new BinaryLogClient(slave.hostname, slave.port, slave.username,
            slave.password);
        EventDeserializer eventDeserializer = new EventDeserializer();
        eventDeserializer.setChecksumVerificationEnabled(verifyChecksums);
        bitFlippingClient.setEventDeserializer(eventDeserializer);
        bitFlippingClient.setServerId(client.getServerId() - 1);
        bitFlippingClient.setSocketFactory(sockets);
        bitFlippingClient.setKeepAliveInterval(100);
        bitFlippingClient.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onCommunicationFailure(BinaryLogClient client, Exception ex) {
                failures.add(ex);
            }
        });
        CapturingEventListener capturingEventListener = new CapturingEventListener();
        bitFlippingClient.registerEventListener(capturingEventListener);
        try {
            bitFlippingClient.connect(DEFAULT_TIMEOUT);
            eventListener.reset();
            // the statement does not contain the marker, only the row does
            master.execute("insert into " + table + " values (1, concat('bitflip-', 'target'))");
            capturingEventListener.waitFor(WriteRowsEventData.class, 1, RECONNECT_TIMEOUT);
            // the client of the other tests reads past the row too, so that they do not find it when they resume
            eventListener.waitFor(EventType.XID, 1, DEFAULT_TIMEOUT);
        } finally {
            bitFlippingClient.disconnect();
        }
        List<String> values = new ArrayList<>();
        for (WriteRowsEventData event : capturingEventListener.getEvents(WriteRowsEventData.class)) {
            for (Serializable[] row : event.getRows()) {
                values.add((String) row[1]);
            }
        }
        return values;
    }

    private List<Integer> readWrittenIds(int count) throws Exception {
        CapturingEventListener capturingEventListener = new CapturingEventListener();
        client.registerEventListener(capturingEventListener);
        try {
            client.connect(DEFAULT_TIMEOUT);
            capturingEventListener.waitFor(WriteRowsEventData.class, count, DEFAULT_TIMEOUT);
        } finally {
            client.unregisterEventListener(capturingEventListener);
        }
        return ids(capturingEventListener.getEvents(WriteRowsEventData.class));
    }

    private static List<Integer> ids(List<WriteRowsEventData> events) {
        List<Integer> ids = new ArrayList<>();
        for (WriteRowsEventData event : events) {
            for (Serializable[] row : event.getRows()) {
                ids.add((Integer) row[0]);
            }
        }
        return ids;
    }

    /**
     * Creates sockets that change one bit of what the server sends the first time that a marker goes through any of
     * them, as a fault on the network could.
     */
    private static final class BitFlippingSocketFactory implements SocketFactory {

        private final byte[] marker;
        private final AtomicBoolean flipped = new AtomicBoolean();

        private BitFlippingSocketFactory(String marker) {
            this.marker = marker.getBytes(StandardCharsets.UTF_8);
        }

        @Override
        public Socket createSocket() {
            return new Socket() {
                @Override
                public InputStream getInputStream() throws IOException {
                    return new BitFlippingInputStream(super.getInputStream());
                }
            };
        }

        private final class BitFlippingInputStream extends FilterInputStream {

            // the number of bytes of the marker that the stream has just gone through
            private int matched;

            private BitFlippingInputStream(InputStream in) {
                super(in);
            }

            @Override
            public int read() throws IOException {
                byte[] b = new byte[1];
                return read(b, 0, 1) == -1 ? -1 : b[0] & 0xFF;
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                int read = super.read(b, off, len);
                for (int i = off; i < off + read && !flipped.get(); i++) {
                    matched = b[i] == marker[matched] ? matched + 1 : b[i] == marker[0] ? 1 : 0;
                    if (matched == marker.length && flipped.compareAndSet(false, true)) {
                        // the last letter of the marker becomes upper case
                        b[i] ^= 0x20;
                    }
                }
                return read;
            }
        }
    }
}
