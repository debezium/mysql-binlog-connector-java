package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import org.testng.annotations.Test;

import java.io.Serializable;
import java.util.ArrayList;
import java.util.List;

import static org.testng.Assert.assertEquals;

/**
 * The client reads binary logs written with and without checksums when {@code binlog_checksum} changes, as a replica
 * does. The server sends the binary logs the client reads from as they were written, and refuses those with checksums
 * to a client that has not told it that it reads checksums.
 */
public class BinlogChecksumIntegrationTest extends AbstractIntegrationTest {

    private static final long DEFAULT_TIMEOUT = BinaryLogClientIntegrationTest.DEFAULT_TIMEOUT;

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
}
