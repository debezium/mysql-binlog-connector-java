/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.QueryEventData;
import org.testng.annotations.Test;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.testng.Assert.assertEquals;

public class QueryEventCharsetIntegrationTest extends AbstractIntegrationTest {

    @Test
    public void testSqlUsesTheCharsetOfEachSession() throws Exception {
        CapturingEventListener listener = new CapturingEventListener();
        client.registerEventListener(listener);
        try {
            String latin1 = "create table charset_latin1 (id int) default charset utf8mb4 comment 'café'";
            String utf8 = "create table charset_utf8 (id int) default charset utf8mb4 comment 'café'";
            execute("windows-1252", latin1);
            execute("UTF-8", utf8);
            listener.waitFor(QueryEventData.class, 2, BinaryLogClientIntegrationTest.DEFAULT_TIMEOUT);

            List<String> statements = listener.getEvents(QueryEventData.class).stream()
                .map(QueryEventData::getSql)
                .filter(sql -> sql.startsWith("create table charset_"))
                .toList();
            assertEquals(statements, List.of(latin1, utf8));
        } finally {
            client.unregisterEventListener(listener);
        }
    }

    private void execute(String encoding, String sql) throws SQLException {
        // Set the driver's encoding too. SET NAMES alone would leave the JDBC client sending UTF-8 bytes.
        String url = "jdbc:mysql://" + master.hostname() + ":" + master.port() +
            "/mbcj_test?serverTimezone=UTC&characterEncoding=" + encoding;
        try (Connection connection = DriverManager.getConnection(url, master.username(), master.password());
             Statement statement = connection.createStatement()) {
            statement.execute(sql);
        }
    }
}
