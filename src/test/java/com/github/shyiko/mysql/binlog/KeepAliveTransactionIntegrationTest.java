/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import com.github.shyiko.mysql.binlog.event.deserialization.NullEventDataDeserializer;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.io.IOException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

/**
 * Restores the connection in the middle of a transaction and checks that it is read again from its start.
 */
public class KeepAliveTransactionIntegrationTest extends AbstractIntegrationTest {

    private static final int LAST = 9;
    private static final List<String> SAVEPOINT = List.of("begin", "insert into %s values (1)", "savepoint a",
        "insert into %s values (2)", "insert into %s values (3)", "commit");

    @Override
    protected TestDatabaseContainerOptions getOptions() {
        TestDatabaseContainerOptions options = super.getOptions();
        options.gtid = !mysqlVersion.isMaria;
        return options;
    }

    @DataProvider
    public Object[][] transactions() {
        List<String> xaPrepared = List.of("xa start 'a'", "insert into %s values (1)", "insert into %s values (2)",
            "insert into %s values (3)", "xa end 'a'", "xa prepare 'a'", "xa commit 'a'");
        List<String> xaOnePhase = List.of("xa start 'b'", "insert into %s values (1)", "insert into %s values (2)",
            "insert into %s values (3)", "xa end 'b'", "xa commit 'b' one phase");
        return new Object[][] {
            { "plain_gtid", SAVEPOINT, true }, { "plain_position", SAVEPOINT, false },
            { "xa_gtid", xaPrepared, true }, { "xa_position", xaPrepared, false },
            { "xa_one_phase_gtid", xaOnePhase, true }, { "xa_one_phase_position", xaOnePhase, false }
        };
    }

    @Test(dataProvider = "transactions")
    public void testReconnectWithinTransactionDeliversAllRows(String table, List<String> statements, boolean gtid)
        throws Exception {
        if (!mysqlVersion.isMaria && !mysqlVersion.atLeast(5, 7)) {
            throw new SkipException("MySQL writes XA PREPARE to the binary log since 5.7");
        }
        master.execute("create table " + table + " (id int)");
        BinaryLogClient client = client();
        if (gtid) {
            client.setGtidSet(executedGtids());
        }
        assertTransactionIsReplayed(client, table, statements);
        if (gtid) {
            assertGtidSetIsComplete(client);
        }
    }

    /**
     * While no GTID is known, MariaDB streams from the binlog position although GTID is enabled.
     */
    @Test
    public void testReconnectWithinFirstTransactionOfEmptyGtidSet() throws Exception {
        skipUnlessMariaDb();
        master.execute("create table first_gtid (id int)");
        String[] start = masterPosition();
        BinaryLogClient client = new BinaryLogClient(master.hostname(), master.port(), master.username(),
            master.password()) {
            @Override
            protected void setupGtidSet() throws IOException {
                super.setupGtidSet();
                // Skip the transactions before this test, so that the next one is the first of the GTID set.
                setBinlogFilename(start[0]);
                setBinlogPosition(Long.parseLong(start[1]));
            }
        };
        configure(client);
        client.setGtidSet("");
        // Another domain, so that the GTID of the last row does not cover the first transaction.
        try {
            assertTransactionIsReplayed(client, "first_gtid", List.of("begin", "insert into %s values (1)",
                "insert into %s values (2)", "insert into %s values (3)", "commit", "set gtid_domain_id = 7"));
        } finally {
            master.execute("set gtid_domain_id = 0");
        }
        assertGtidSetIsComplete(client);
    }

    @Test
    public void testReconnectWithEmptyGtidSetAndBinlogPosition() throws Exception {
        skipUnlessMariaDb();
        master.execute("create table no_gtid (id int)");
        String[] start = masterPosition();
        BinaryLogClient client = client();
        client.setBinlogFilename(start[0]);
        client.setBinlogPosition(Long.parseLong(start[1]));
        client.setGtidSet("");
        assertTransactionIsReplayed(client, "no_gtid", SAVEPOINT);
    }

    @Test
    public void testReconnectWithCustomMariaDbGtidDeserializer() throws Exception {
        skipUnlessMariaDb();
        master.execute("create table custom_deserializer (id int)");
        BinaryLogClient client = client();
        EventDeserializer eventDeserializer = new EventDeserializer();
        eventDeserializer.setEventDataDeserializer(EventType.MARIADB_GTID, new NullEventDataDeserializer());
        client.setEventDeserializer(eventDeserializer);
        assertTransactionIsReplayed(client, "custom_deserializer", SAVEPOINT);
    }

    /**
     * Runs the statements, which insert the rows 1, 2 and 3, and lets the keepalive thread reconnect at row 2.
     */
    private void assertTransactionIsReplayed(BinaryLogClient client, String table, List<String> statements)
        throws Exception {
        List<Integer> ids = new CopyOnWriteArrayList<>();
        CountDownLatch last = new CountDownLatch(1);
        client.registerEventListener(event -> {
            if (event.getData() instanceof WriteRowsEventData rows) {
                boolean pause = !ids.contains(2);
                rows.getRows().forEach(row -> ids.add((Integer) row[0]));
                if (pause && ids.contains(2)) {
                    // The keepalive thread takes a listener that is slower than its interval for a lost connection.
                    sleep(3000);
                }
            } else if (event.getHeader().getEventType() == EventType.XID && ids.contains(LAST)) {
                last.countDown();
            }
        });
        try {
            client.connect(TimeUnit.SECONDS.toMillis(10));
            master.execute(Stream.concat(statements.stream(), Stream.of("insert into %s values (" + LAST + ")"))
                .map(sql -> sql.formatted(table)).toArray(String[]::new));

            assertTrue(last.await(30, TimeUnit.SECONDS), "the next transaction did not arrive");
            // Row 1 was read before the connection was restored, so it arrives again only from the start.
            assertEquals(ids, List.of(1, 2, 1, 2, 3, LAST));
        } finally {
            client.disconnect();
        }
    }

    private void assertGtidSetIsComplete(BinaryLogClient client) throws Exception {
        assertEquals(client.getGtidSet(), executedGtids());
    }

    private BinaryLogClient client() {
        BinaryLogClient client = new BinaryLogClient(master.hostname(), master.port(), master.username(),
            master.password());
        configure(client);
        return client;
    }

    private static void configure(BinaryLogClient client) {
        client.setServerId(client.getServerId() - 2);
        client.setKeepAliveInterval(1000);
        client.setHeartbeatInterval(400);
        client.setUseSendAnnotateRowsEvent(true);
    }

    private void skipUnlessMariaDb() {
        if (!mysqlVersion.isMaria) {
            throw new SkipException("MariaDB only");
        }
    }

    private String[] masterPosition() throws Exception {
        String[] position = new String[2];
        master.query("show master status", rs -> {
            rs.next();
            position[0] = rs.getString(1);
            position[1] = rs.getString(2);
        });
        return position;
    }

    private String executedGtids() throws Exception {
        String[] gtids = new String[1];
        master.query(mysqlVersion.isMaria ? "select @@global.gtid_binlog_pos" : "select @@global.gtid_executed", rs -> {
            rs.next();
            gtids[0] = rs.getString(1).replace("\n", "");
        });
        return gtids[0];
    }

    private static void sleep(long millis) {
        try {
            Thread.sleep(millis);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
    }
}
