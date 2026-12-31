package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.AnnotateRowsEventData;
import com.github.shyiko.mysql.binlog.event.EventType;
import com.github.shyiko.mysql.binlog.event.WriteRowsEventData;
import com.github.shyiko.mysql.binlog.event.deserialization.EventDeserializer;
import org.testng.SkipException;
import org.testng.annotations.BeforeMethod;
import org.testng.annotations.Test;

import java.io.Serializable;
import java.nio.charset.StandardCharsets;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNotEquals;
import static org.testng.AssertJUnit.assertNotNull;

/**
 * @author <a href="mailto:winger2049@gmail.com">Winger</a>
 */
public class MariadbBinaryLogClientIntegrationTest extends AbstractIntegrationTest {
    @Override
    protected TestDatabaseContainerOptions getOptions() {
        TestDatabaseContainerOptions options = super.getOptions();

        // Force MariaDB image when this test is run
        String mariadbImage = System.getProperty("mysql.image");
        if (mariadbImage != null && mariadbImage.toLowerCase().contains("mariadb")) {
            options.version = mariadbImage;
        }

        if ( !mysqlVersion.isMaria )
            return options;

        if ( options.extraParams == null )
            options.extraParams = "";
        else
            options.extraParams += " ";

        options.extraParams += "--binlog-annotate-row-events";
        return options;
    }

    @BeforeMethod
    public void checkMariaDB() throws Exception {
        if ( !mysqlVersion.isMaria )
            throw new SkipException("not maria");
    }

    @Test
    public void testMariadbUseGTIDAndAnnotateRowsEvent() throws Exception {
        master.execute(new BinaryLogClientIntegrationTest.Callback<Statement>() {
            @Override
            public void execute(Statement statement) throws SQLException {
                statement.execute("drop database if exists mbcj_test");
                statement.execute("create database mbcj_test");
                statement.execute("use mbcj_test");
                statement.execute("CREATE TABLE if not exists foo (i int)");
                statement.execute("CREATE TABLE if not exists bar (i int)");
            }
        });
        // get current gtid
        final String[] currentGtidPos = new String[1];
        master.query("show global variables like 'gtid_current_pos%'", new BinaryLogClientIntegrationTest.Callback<ResultSet>() {

            @Override
            public void execute(ResultSet rs) throws SQLException {
                rs.next();
                currentGtidPos[0] = rs.getString(2);
            }
        });

        CountDownEventListener eventListener;
        BinaryLogClient client = new BinaryLogClient(master.hostname(), master.port(), master.username(), master.password());
        client.setGtidSet(currentGtidPos[0]);
        client.setUseSendAnnotateRowsEvent(true);

        EventDeserializer eventDeserializer = new EventDeserializer();
        eventDeserializer.setCompatibilityMode(EventDeserializer.CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY,
            EventDeserializer.CompatibilityMode.DATE_AND_TIME_AS_LONG);
        client.setEventDeserializer(eventDeserializer);
        client.registerEventListener(new TraceEventListener());
        client.registerLifecycleListener(new TraceLifecycleListener());
        List<String> gtidSetsAtAnnotateRows = new CopyOnWriteArrayList<>();
        client.registerEventListener(event -> {
            if (event.getHeader().getEventType() == EventType.ANNOTATE_ROWS) {
                gtidSetsAtAnnotateRows.add(client.getGtidSet());
            }
        });
        client.registerEventListener(eventListener = new CountDownEventListener());

        master.execute(new BinaryLogClientIntegrationTest.Callback<Statement>() {
            @Override
            public void execute(Statement statement) throws SQLException {
                statement.execute("INSERT INTO foo set i = 2");
                statement.execute("DROP TABLE IF EXISTS bar");
            }
        });

        try {
            eventListener.reset();
            client.connect(5000);

            eventListener.waitForAtLeast(EventType.MARIADB_GTID, 1, TimeUnit.SECONDS.toMillis(4));
            String gtidSet = client.getGtidSet();
            assertNotNull(gtidSet);

            eventListener.waitFor(AnnotateRowsEventData.class, 1, TimeUnit.SECONDS.toMillis(4));
            // the GTID is added at the end of the transaction
            assertEquals(gtidSetsAtAnnotateRows, List.of(currentGtidPos[0]));
            eventListener.waitForAtLeast(EventType.XID, 1, TimeUnit.SECONDS.toMillis(4));
            assertNotEquals(client.getGtidSet(), currentGtidPos[0]);
        } finally {
            client.disconnect();
        }
    }

    @Test
    public void testCompressedColumns() throws Exception {
        final String[] binlogRowMetadata = new String[1];
        master.query("select @@global.binlog_row_metadata", new BinaryLogClientIntegrationTest.Callback<ResultSet>() {

            @Override
            public void execute(ResultSet rs) throws SQLException {
                rs.next();
                binlogRowMetadata[0] = rs.getString(1);
            }
        });
        master.execute(new BinaryLogClientIntegrationTest.Callback<Statement>() {
            @Override
            public void execute(Statement statement) throws SQLException {
                statement.execute("drop database if exists mbcj_test");
                statement.execute("create database mbcj_test");
                statement.execute("use mbcj_test");
                // the original length of the MEDIUMTEXT value takes three bytes
                statement.execute("create table compressed_columns (id int primary key, t text compressed, " +
                    "v varchar(1000) compressed, b blob compressed, m mediumtext compressed) character set utf8mb4");
                // the optional metadata of TABLE_MAP events also depends on the column types
                statement.execute("set global binlog_row_metadata = 'FULL'");
            }
        });

        BinaryLogClient client = new BinaryLogClient(master.hostname(), master.port(), master.username(), master.password());
        EventDeserializer eventDeserializer = new EventDeserializer();
        eventDeserializer.setCompatibilityMode(EventDeserializer.CompatibilityMode.CHAR_AND_BINARY_AS_BYTE_ARRAY);
        client.setEventDeserializer(eventDeserializer);
        client.registerLifecycleListener(new TraceLifecycleListener());
        CapturingEventListener capturingEventListener = new CapturingEventListener();
        client.registerEventListener(capturingEventListener);
        CountDownEventListener eventListener = new CountDownEventListener();
        client.registerEventListener(eventListener);
        try {
            client.connect(SETUP_TIMEOUT);
            master.execute(new BinaryLogClientIntegrationTest.Callback<Statement>() {
                @Override
                public void execute(Statement statement) throws SQLException {
                    statement.execute("use mbcj_test");
                    // values shorter than column_compression_threshold and empty values are not compressed
                    statement.execute("insert into compressed_columns values " +
                        "(1, repeat('a', 1000), repeat('b', 1000), repeat('c', 1000), repeat('d', 70000)), " +
                        "(2, 'short', 'short', 'short', 'short'), (3, '', '', '', ''), (4, null, null, null, null)");
                    statement.execute("set session column_compression_zlib_wrap = on");
                    statement.execute("insert into compressed_columns values " +
                        "(5, repeat('a', 1000), repeat('b', 1000), repeat('c', 1000), repeat('d', 70000))");
                }
            });
            eventListener.waitFor(WriteRowsEventData.class, 2, SETUP_TIMEOUT);
        } finally {
            client.disconnect();
            master.execute("set global binlog_row_metadata = '" + binlogRowMetadata[0] + "'");
        }

        List<Serializable[]> rows = new ArrayList<>();
        for (WriteRowsEventData eventData : capturingEventListener.getEvents(WriteRowsEventData.class)) {
            rows.addAll(eventData.getRows());
        }
        assertEquals(rows.size(), 5);
        assertEquals(rows.get(0), new Serializable[] {1, repeat('a', 1000), repeat('b', 1000), repeat('c', 1000),
            repeat('d', 70000)});
        assertEquals(rows.get(1), new Serializable[] {2, bytes("short"), bytes("short"), bytes("short"),
            bytes("short")});
        assertEquals(rows.get(2), new Serializable[] {3, new byte[0], new byte[0], new byte[0], new byte[0]});
        assertEquals(rows.get(3), new Serializable[] {4, null, null, null, null});
        assertEquals(rows.get(4), new Serializable[] {5, repeat('a', 1000), repeat('b', 1000), repeat('c', 1000),
            repeat('d', 70000)});
    }

    private static byte[] repeat(char c, int count) {
        return bytes(String.join("", Collections.nCopies(count, String.valueOf(c))));
    }

    private static byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
