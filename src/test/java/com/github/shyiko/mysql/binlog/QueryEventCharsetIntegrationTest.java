/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.shyiko.mysql.binlog;

import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.event.XidEventData;
import org.testng.annotations.Test;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertTrue;

public class QueryEventCharsetIntegrationTest extends AbstractIntegrationTest {

    @Test
    public void testIntroducedLiteralInLatin1Session() throws Exception {
        String prefix = "create table mixed_charset (`café` varchar(20) default _utf8mb4'";
        String suffix = "') default charset utf8mb4";
        // Send UTF-8 bytes for just the literal through the driver's Windows-1252 encoder.
        String literal = new String("한글".getBytes(StandardCharsets.UTF_8), Charset.forName("windows-1252"));
        CapturingEventListener listener = new CapturingEventListener();
        client.registerEventListener(listener);
        try {
            execute(master, "windows-1252", prefix + literal + suffix);
            listener.waitFor(QueryEventData.class, 1, BinaryLogClientIntegrationTest.DEFAULT_TIMEOUT);
            assertEquals(listener.getEvents(QueryEventData.class).get(0).getSql(), prefix + "한글" + suffix);
        } finally {
            client.unregisterEventListener(listener);
        }
    }

    @Test
    public void testServerWrittenStatementWithIntroducedLiteral() throws Exception {
        CapturingEventListener listener = new CapturingEventListener();
        client.registerEventListener(listener);
        try {
            // MySQL writes the literal in the charset of the connection and the identifiers in UTF-8. A replica
            // cannot apply such a statement from an EUC-KR session, so run it on the replica itself.
            for (String collation : List.of("euckr_korean_ci", "utf8mb4_general_ci")) {
                execute(slave, "EUC-KR", "set collation_connection = " + collation,
                    "drop table if exists `복사일`",
                    "create table `복사일` (c varchar(20) character set utf8mb4, check (c <> '서울')) select 1 as `번호`");
            }
            listener.waitFor(XidEventData.class, 2, BinaryLogClientIntegrationTest.DEFAULT_TIMEOUT);

            List<String> statements = listener.getEvents(QueryEventData.class).stream()
                .map(QueryEventData::getSql)
                .filter(sql -> sql.startsWith("CREATE TABLE"))
                .toList();
            assertEquals(statements.size(), 2);
            for (String sql : statements) {
                assertTrue(sql.contains("`복사일`") && sql.contains("`번호`"), sql);
                // MySQL before 8.0.16 ignores CHECK.
                assertTrue(!sql.contains("CHECK") || sql.contains("'서울'"), sql);
            }
        } finally {
            client.unregisterEventListener(listener);
        }
    }

    @Test
    public void testSqlUsesTheCharsetOfEachSession() throws Exception {
        CapturingEventListener listener = new CapturingEventListener();
        client.registerEventListener(listener);
        try {
            String latin1 = "create table charset_latin1 (id int) default charset utf8mb4 comment 'café'";
            String utf8 = "create table charset_utf8 (id int) default charset utf8mb4 comment 'café'";
            execute(master, "windows-1252", latin1);
            execute(master, "UTF-8", utf8);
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

    private void execute(MySQLConnection server, String encoding, String... statements) throws SQLException {
        // Set the driver's encoding too. SET NAMES alone would leave the JDBC client sending UTF-8 bytes.
        String url = "jdbc:mysql://" + server.hostname() + ":" + server.port() +
            "/mbcj_test?serverTimezone=UTC&characterEncoding=" + encoding;
        try (Connection connection = DriverManager.getConnection(url, server.username(), server.password());
             Statement statement = connection.createStatement()) {
            for (String sql : statements) {
                statement.execute(sql);
            }
        }
    }
}
