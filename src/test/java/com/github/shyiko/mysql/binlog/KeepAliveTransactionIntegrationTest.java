/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import org.testng.SkipException;
import org.testng.annotations.DataProvider;
import org.testng.annotations.Test;

import java.util.List;
import java.util.Set;
import java.util.concurrent.ConcurrentSkipListSet;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

/**
 * Restores the connection in the middle of a transaction and checks that all of its rows arrive.
 */
public class KeepAliveTransactionIntegrationTest extends AbstractIntegrationTest {

    private static final int LAST = 9;

    @Override
    protected TestDatabaseContainerOptions getOptions() {
        TestDatabaseContainerOptions options = super.getOptions();
        options.gtid = !mysqlVersion.isMaria;
        return options;
    }

    @DataProvider
    public Object[][] transactions() {
        List<String> plain = List.of("begin", "insert into %s values (1)", "savepoint a", "insert into %s values (2)",
            "insert into %s values (3)", "commit");
        List<String> xaPrepared = List.of("xa start 'a'", "insert into %s values (1)", "insert into %s values (2)",
            "insert into %s values (3)", "xa end 'a'", "xa prepare 'a'", "xa commit 'a'");
        List<String> xaOnePhase = List.of("xa start 'b'", "insert into %s values (1)", "insert into %s values (2)",
            "insert into %s values (3)", "xa end 'b'", "xa commit 'b' one phase");
        return new Object[][] {
            { "plain_gtid", plain, true }, { "plain_position", plain, false },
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
        BinaryLogClient client = new BinaryLogClient(master.hostname(), master.port(), master.username(),
            master.password());
        client.setServerId(client.getServerId() - 2);
        client.setKeepAliveInterval(1000);
        client.setHeartbeatInterval(400);
        client.setUseSendAnnotateRowsEvent(true);
        if (gtid) {
            client.setGtidSet(executedGtids());
        }
        Set<Integer> ids = new ConcurrentSkipListSet<>();
        AtomicInteger connections = new AtomicInteger();
        CountDownLatch last = new CountDownLatch(1);
        client.registerLifecycleListener(new BinaryLogClient.AbstractLifecycleListener() {
            @Override
            public void onConnect(BinaryLogClient client) {
                connections.incrementAndGet();
            }
        });
        client.registerEventListener(event -> {
            if (event.getData() instanceof WriteRowsEventData rows) {
                boolean first = ids.isEmpty();
                rows.getRows().forEach(row -> ids.add((Integer) row[0]));
                if (first) {
                    // The keepalive thread takes a listener that is slower than its interval for a lost connection.
                    sleep(3000);
                }
                if (ids.contains(LAST)) {
                    last.countDown();
                }
            }
        });
        try {
            client.connect(TimeUnit.SECONDS.toMillis(10));
            master.execute(statements.stream().map(sql -> sql.formatted(table)).toArray(String[]::new));
            master.execute("insert into " + table + " values (" + LAST + ")");

            assertTrue(last.await(30, TimeUnit.SECONDS), "the next transaction did not arrive");
            assertTrue(connections.get() > 1, "the connection was not restored within the transaction");
            assertEquals(ids, Set.of(1, 2, 3, LAST));
        } finally {
            client.disconnect();
        }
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
