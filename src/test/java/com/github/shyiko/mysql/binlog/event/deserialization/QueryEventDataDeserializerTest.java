package com.github.shyiko.mysql.binlog.event.deserialization;

import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import org.testng.annotations.Test;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

public class QueryEventDataDeserializerTest {

    private final QueryEventDataDeserializer deserializer = new QueryEventDataDeserializer();

    @Test
    public void testDeserializeWithTimeZone() throws IOException {
        // in the order in which the server writes them: flags, sql_mode, catalog, auto_increment, charset, time zone,
        // and a later variable
        byte[] statusVariables = concat(
            bytes(0, 0, 0, 0, 0),
            bytes(1, 0, 0, 0, 0, 0, 0, 0, 0),
            variable(6, "std"),
            bytes(3, 1, 0, 1, 0),
            bytes(4, 33, 0, 33, 0, 255, 0),
            variable(5, "+09:00"),
            bytes(17, 1, 2, 3, 4, 5, 6, 7, 8));

        QueryEventData data = deserializer.deserialize(event(statusVariables, "test",
            "create table t (ts timestamp default '2026-09-28 12:34:56')"));

        assertEquals(data.getThreadId(), 7);
        assertEquals(data.getErrorCode(), 0);
        assertEquals(data.getDatabase(), "test");
        assertEquals(data.getSql(), "create table t (ts timestamp default '2026-09-28 12:34:56')");
        assertEquals(data.getTimeZone(), "+09:00");
        assertEquals(data.toString(), "QueryEventData{threadId=7, executionTime=0, errorCode=0, database='test', " +
            "sql='create table t (ts timestamp default '2026-09-28 12:34:56')', timeZone='+09:00'}");
    }

    @Test
    public void testDeserializeNonAsciiDatabaseAndSql() throws IOException {
        QueryEventData data = deserializer.deserialize(event(bytes(0, 0, 0, 0, 0), "주문",
            "alter table t comment '주문 테이블'"));

        assertEquals(data.getDatabase(), "주문");
        assertEquals(data.getSql(), "alter table t comment '주문 테이블'");
    }

    @Test
    public void testSqlUsesClientCharsetEvenWhenConnectionAndServerUseUtf8() throws IOException {
        // MySQL latin1 uses Windows-1252. The database name is independent of the SQL bytes.
        byte[] status = concat(bytes(4, 8, 0, 255, 0, 255, 0), variable(5, "+09:00"));
        byte[] sql = concat("alter table t comment 'caf".getBytes(StandardCharsets.US_ASCII),
            bytes(0xe9, ' ', 0x80, 0x27));

        QueryEventData data = deserializer.deserialize(event(status, "주문", sql));

        assertEquals(data.getSql(), "alter table t comment 'café €'");
        assertEquals(data.getDatabase(), "주문");
        assertEquals(data.getTimeZone(), "+09:00");
    }

    @Test
    public void testEucKrIdentifierAndUnknownVariableAfterCharset() throws IOException {
        byte[] status = bytes(4, 19, 0, 19, 0, 255, 0, 99, 1);
        byte[] sql = concat("alter table t add `".getBytes(StandardCharsets.US_ASCII),
            bytes(0xc7, 0xd1, 0xb1, 0xdb), "` int".getBytes(StandardCharsets.US_ASCII));

        QueryEventData data = deserializer.deserialize(event(status, "test", sql));

        assertEquals(data.getSql(), "alter table t add `한글` int");
        assertNull(data.getTimeZone());
    }

    @Test
    public void testEucKrReadsCp949ExtensionLikeTheServer() throws IOException {
        // MySQL and MariaDB accept the CP949 extension in euckr, which holds 8,822 of the 11,172 Hangul syllables,
        // such as 똠 (8c 63) and 갂 (81 41), next to the 2,350 syllables of KS X 1001, such as 양 (be e7)
        byte[] sql = concat("create table `".getBytes(StandardCharsets.US_ASCII), bytes(0x8c, 0x63, 0xbe, 0xe7),
            "` (`".getBytes(StandardCharsets.US_ASCII), bytes(0x81, 0x41), "` int)".getBytes(StandardCharsets.US_ASCII));

        assertEquals(deserializer.deserialize(event(bytes(4, 19, 0, 19, 0, 255, 0), "test", sql)).getSql(),
            "create table `똠양` (`갂` int)");
    }

    @Test
    public void testUnsignedLittleEndianCollationIds() throws IOException {
        // gb18030_chinese_ci (248) and MariaDB euckr_korean_nopad_ci (1043).
        byte[] gb18030 = bytes(4, 248, 0, 248, 0, 255, 0);
        byte[] eucKr = bytes(4, 19, 4, 19, 4, 255, 0);
        assertEquals(deserializer.deserialize(event(gb18030, "", bytes(0xd6, 0xd0))).getSql(), "中");
        assertEquals(deserializer.deserialize(event(eucKr, "", bytes(0xc7, 0xd1))).getSql(), "한");
    }

    @Test
    public void testMissingTruncatedAndUnknownClientCollationKeepUtf8() throws IOException {
        String sql = "alter table t comment '주문'";
        for (byte[] status : new byte[][] {
            bytes(), bytes(4, 8, 0, 8, 0, 8), bytes(99, 4, 8, 0, 8, 0, 8, 0),
            bytes(4, 8, 1, 8, 0, 8, 0), // 264 is utf8mb4, not latin1 (8)
            bytes(4, 255, 255, 8, 0, 8, 0)
        }) {
            assertEquals(deserializer.deserialize(event(status, "test", sql)).getSql(), sql);
        }
    }

    @Test
    public void testCharsetIsLocalToEachEvent() throws IOException {
        byte[] latin1 = bytes(4, 8, 0, 8, 0, 8, 0);
        // The same bytes are valid in both encodings, so guessing from UTF-8 validity is not sufficient.
        byte[] sql = bytes(0xc3, 0xa9);
        assertEquals(deserializer.deserialize(event(latin1, "", sql)).getSql(), "Ã©");
        assertEquals(deserializer.deserialize(event(bytes(), "", sql)).getSql(), "é");
    }

    @Test
    public void testIntroducerAppliesOnlyToTheFollowingQuotedLiteral() throws IOException {
        byte[] latin1 = bytes(4, 8, 0, 255, 0, 255, 0);
        String prefix = "create table t (`café` varchar(40) default _UtF8Mb4 '";
        String suffix = "' comment 'café')";
        byte[] sql = concat(prefix.getBytes(StandardCharsets.ISO_8859_1), "한글".getBytes(StandardCharsets.UTF_8),
            suffix.getBytes(StandardCharsets.ISO_8859_1));
        assertEquals(deserializer.deserialize(event(latin1, "test", sql)).getSql(), prefix + "한글" + suffix);

        Charset cp949 = Charset.forName("x-windows-949");
        byte[] euckr = bytes(4, 19, 0, 19, 0, 255, 0);
        byte[] mixed = concat("select `번호`, _utf8mb4'".getBytes(cp949), "한글".getBytes(StandardCharsets.UTF_8),
            "', '번호'".getBytes(cp949));
        assertEquals(deserializer.deserialize(event(euckr, "test", mixed)).getSql(),
            "select `번호`, _utf8mb4'한글', '번호'");
    }

    @Test
    public void testSeveralIntroducersInUtf8Session() throws IOException {
        byte[] sql = concat("select _latin1'".getBytes(StandardCharsets.US_ASCII), bytes(0xe9, 0x80, 0x81),
            "', _euckr \"".getBytes(StandardCharsets.US_ASCII), bytes(0x8c, 0x63, 0xbe, 0xe7),
            "\", '한글'".getBytes(StandardCharsets.UTF_8));
        assertEquals(deserializer.deserialize(event(bytes(4, 255, 0, 255, 0, 255, 0), "test", sql)).getSql(),
            "select _latin1'é€\u0081', _euckr \"똠양\", '한글'");
    }

    @Test
    public void testIntroducerLookalikesAreNotLiterals() throws IOException {
        String sql = "select 'a\\' _latin1\"é\"', 'a''_latin1\"é\"', `_latin1'é'`, \"_latin1'é'\", " +
            "/* _latin1'é' */ x_latin1'é', t._latin1 'é', @_latin1 'é', _unknown'é', " +
            "_latin1 X'E9', # _latin1'é'\n" +
            "-- _latin1'é'\n'é', _utf8mb4'한글'";
        assertEquals(deserializer.deserialize(event(bytes(), "test", sql)).getSql(), sql);
    }

    @Test
    public void testIntroducedLiteralPreservesQuotesAndEscapes() throws IOException {
        byte[] latin1 = bytes(4, 8, 0, 8, 0, 255, 0);
        String sql = "select _utf8mb4 /* comment */ '한''글\\'한글', _utf8\"한글\", _utf8'한글'";
        assertEquals(deserializer.deserialize(event(latin1, "test", sql)).getSql(), sql);
    }

    @Test
    public void testIncompleteSqlModeAndUnterminatedLiteral() throws IOException {
        byte[] truncated = bytes(1, 4, 8, 0, 8, 0, 8, 0);
        assertEquals(deserializer.deserialize(event(truncated, "test", "select 'é'")).getSql(), "select 'é'");
        String sql = "select _latin1'é', _latin1'é\\";
        assertEquals(deserializer.deserialize(event(bytes(), "test", sql)).getSql(),
            "select _latin1'Ã©', _latin1'é\\");
    }

    @Test
    public void testSqlModeControlsLiteralBoundariesAndIsLocalToTheEvent() throws IOException {
        // ANSI_QUOTES and NO_BACKSLASH_ESCAPES, followed by the client character set and time zone.
        byte[] status = concat(bytes(1, 4, 0, 16, 0, 0, 0, 0, 0), bytes(4, 8, 0, 8, 0, 255, 0),
            variable(5, "+09:00"));
        String sql = "select '\\', _utf8'한글', _utf8\"é\"";
        QueryEventData data = deserializer.deserialize(event(status, "test", sql));
        assertEquals(data.getSql(), "select '\\', _utf8'한글', _utf8\"Ã©\"");
        assertEquals(data.getTimeZone(), "+09:00");
        assertEquals(deserializer.deserialize(event(bytes(4, 8, 0, 8, 0, 255, 0), "test",
            "select _utf8\"é\"")).getSql(), "select _utf8\"é\"");
    }

    @Test
    public void testShiftJisTrailByteDoesNotEscapeTheClosingQuote() throws IOException {
        // 表 ends in 0x5c in Shift_JIS.
        byte[] sql = concat("select '表', _utf8mb3'".getBytes(Charset.forName("Shift_JIS")),
            "한글'".getBytes(StandardCharsets.UTF_8));
        assertEquals(deserializer.deserialize(event(bytes(4, 13, 0, 13, 0, 255, 0), "test", sql)).getSql(),
            "select '表', _utf8mb3'한글'");
    }

    @Test
    public void testServerWrittenUtf8StatementInMultibyteClientCharset() throws IOException {
        // CREATE TABLE ... SELECT in an EUC-KR session: the server writes the statement with UTF-8 identifiers.
        byte[] eucKr = bytes(4, 19, 0, 19, 0, 255, 0);
        String sql = "CREATE TABLE `복사` (\n  `이름` varchar(10) DEFAULT NULL COMMENT '설명'\n)";

        assertEquals(deserializer.deserialize(event(eucKr, "d", sql)).getSql(), sql);
        String asciiDefault = "CREATE TABLE `복사` (`이름` varchar(10) DEFAULT _utf8mb4'foo' COMMENT '설명')";
        assertEquals(deserializer.deserialize(event(eucKr, "d", asciiDefault)).getSql(), asciiDefault);
        // big5, ujis, sjis, gb2312, cp932 and eucjpms sessions
        for (int collation : new int[] { 1, 12, 13, 24, 95, 97 }) {
            assertEquals(deserializer.deserialize(event(bytes(4, collation, 0, 33, 0, 255, 0), "d", sql)).getSql(), sql);
        }
    }

    @Test
    public void testServerWrittenUtf8StatementWithIntroducedLiterals() throws IOException {
        // MySQL 8.4 writes identifiers in UTF-8 and literals of a CHECK constraint or an expression default in
        // the character set of the connection, with an introducer.
        String prefix = "CREATE TABLE `복사일` (`c` varchar(20), `번호` int, CHECK ((`c` <> ";
        String suffix = "'))) START TRANSACTION";
        for (int collation : new int[] { 1, 12, 13, 19, 24, 95, 97 }) {
            byte[] status = bytes(4, collation, 0, 45, 0, 255, 0);
            byte[] utf8 = (prefix + "_utf8mb4'서울" + suffix).getBytes(StandardCharsets.UTF_8);
            assertEquals(deserializer.deserialize(event(status, "d", utf8)).getSql(), prefix + "_utf8mb4'서울" + suffix);

            byte[] euckr = concat((prefix + "_euckr'").getBytes(StandardCharsets.UTF_8),
                "서울".getBytes(Charset.forName("x-windows-949")), suffix.getBytes(StandardCharsets.UTF_8));
            assertEquals(deserializer.deserialize(event(status, "d", euckr)).getSql(), prefix + "_euckr'서울" + suffix);
        }
    }

    @Test
    public void testLiteralThatIsNotDecodedDoesNotHideServerWrittenStatement() throws IOException {
        for (String name : new String[] { "binary", "utf16" }) {
            byte[] sql = concat(("CREATE TABLE `복사일` (c blob DEFAULT (_" + name + "'").getBytes(StandardCharsets.UTF_8),
                bytes(0xff, 0xfe), "'), `번호` int)".getBytes(StandardCharsets.UTF_8));
            assertEquals(deserializer.deserialize(event(bytes(4, 19, 0, 19, 0, 255, 0), "d", sql)).getSql(),
                "CREATE TABLE `복사일` (c blob DEFAULT (_" + name + "'\uFFFD\uFFFD'), `번호` int)");
        }
    }

    @Test
    public void testIntroducerInExecutableComment() throws IOException {
        String sql = "create table t (c int /*!80016 check ('é' <> _utf8mb4'한글') */, /*M!100301 " +
            "d varchar(9) default _utf8mb4'한글' */ /* _utf8mb4'é' */ e int comment 'é')";
        byte[] bytes = concat("create table t (c int /*!80016 check ('é' <> _utf8mb4'".getBytes(StandardCharsets.ISO_8859_1),
            "한글".getBytes(StandardCharsets.UTF_8),
            "') */, /*M!100301 d varchar(9) default _utf8mb4'".getBytes(StandardCharsets.ISO_8859_1),
            "한글".getBytes(StandardCharsets.UTF_8),
            "' */ /* _utf8mb4'é' */ e int comment 'é')".getBytes(StandardCharsets.ISO_8859_1));
        assertEquals(deserializer.deserialize(event(bytes(4, 8, 0, 8, 0, 255, 0), "d", bytes)).getSql(), sql);
    }

    @Test
    public void testCharsetsThatAcceptUtf8BytesKeepClientCharset() throws IOException {
        // gbk accepts almost any byte pair, and a single-byte charset accepts every byte
        String sql = "CREATE TABLE `복사` (id int)";
        byte[] utf8 = sql.getBytes(StandardCharsets.UTF_8);
        assertEquals(deserializer.deserialize(event(bytes(4, 28, 0, 33, 0, 255, 0), "d", utf8)).getSql(),
            new String(utf8, java.nio.charset.Charset.forName("GBK")));
        assertEquals(deserializer.deserialize(event(bytes(4, 51, 0, 33, 0, 255, 0), "d", utf8)).getSql(),
            new String(utf8, java.nio.charset.Charset.forName("windows-1251")));
    }

    @Test
    public void testStatementThatMixesClientCharsetAndUtf8KeepsClientCharset() throws IOException {
        // MySQL writes the name of a view in UTF-8 and keeps the SELECT as the client sent it.
        byte[] eucKr = bytes(4, 19, 0, 19, 0, 255, 0);
        byte[] sql = concat("CREATE VIEW `".getBytes(StandardCharsets.US_ASCII), "뷰".getBytes(StandardCharsets.UTF_8),
            "` AS select `".getBytes(StandardCharsets.US_ASCII), bytes(0xc0, 0xcc, 0xb8, 0xa7),
            "` from t".getBytes(StandardCharsets.US_ASCII));

        String decoded = deserializer.deserialize(event(eucKr, "d", sql)).getSql();

        assertEquals(decoded.substring(decoded.indexOf(" AS ")), " AS select `이름` from t");
    }

    @Test
    public void testLatin1MapsBytesUndefinedInWindows1252ToControlCharacters() throws IOException {
        byte[] latin1 = bytes(4, 8, 0, 8, 0, 8, 0);
        byte[] sql = bytes('a', 0x81, 0x8d, 0x8f, 0x90, 0x9d, 0x80, 0xe9);

        assertEquals(deserializer.deserialize(event(latin1, "", sql)).getSql(), "a\u0081\u008d\u008f\u0090\u009d€é");
        // UTF-8 bytes sent by a client that declares latin1 are stored by the server in the same way
        assertEquals(deserializer.deserialize(event(latin1, "", "이".getBytes(StandardCharsets.UTF_8))).getSql(),
            "ì\u009d´");
    }

    @Test
    public void testDeserializeWithTimeZoneAfterCharacterSetCollations() throws IOException {
        // as MariaDB 11.8 writes them for "create table ... default charset = utf8mb4"
        byte[] statusVariables = concat(
            bytes(0, 0, 0, 0, 0),
            bytes(1, 0, 0, 0, 0, 0, 0, 0, 0),
            variable(6, "std"),
            bytes(131, 5, 8, 0, 8, 0, 33, 0, 33, 0, 28, 0, 28, 0, 1, 0, 1, 0, 45, 0, 45, 0),
            bytes(4, 33, 0, 33, 0, 45, 0),
            variable(5, "Asia/Seoul"),
            bytes(129, 1, 0, 0, 0, 0, 0, 0, 0));

        QueryEventData data = deserializer.deserialize(event(statusVariables, "test",
            "create table t (ts timestamp default '2026-09-28 12:34:56') default charset = utf8mb4"));

        assertEquals(data.getTimeZone(), "Asia/Seoul");
        assertEquals(data.getSql(), "create table t (ts timestamp default '2026-09-28 12:34:56') default charset = utf8mb4");
    }

    @Test
    public void testDeserializeWithoutTimeZone() throws IOException {
        QueryEventData data = deserializer.deserialize(event(concat(
            bytes(0, 0, 0, 0, 0),
            bytes(4, 33, 0, 33, 0, 255, 0)), "", "BEGIN"));

        assertNull(data.getTimeZone());
        assertEquals(data.toString(),
            "QueryEventData{threadId=7, executionTime=0, errorCode=0, database='', sql='BEGIN'}");
    }

    @Test
    public void testUnknownStatusVariableEndsTheSearch() throws IOException {
        // the length of an unknown variable is not known, so the time zone after it cannot be found
        QueryEventData data = deserializer.deserialize(event(concat(
            bytes(99, 1, 2, 3),
            variable(5, "SYSTEM")), "test", "drop table t"));

        assertNull(data.getTimeZone());
        assertEquals(data.getDatabase(), "test");
        assertEquals(data.getSql(), "drop table t");
    }

    @Test
    public void testReadTimeZone() throws IOException {
        // the catalog variable of MySQL 5.0.0 to 5.0.3 is followed by a terminating zero
        assertEquals(readTimeZone(concat(
            variable(2, "std"), bytes(0),
            variable(5, "SYSTEM"))), "SYSTEM");
        assertEquals(readTimeZone(concat(
            bytes(7, 0, 0),
            variable(5, "Asia/Seoul"))), "Asia/Seoul");
        // MariaDB's collations with one pair and with none
        assertEquals(readTimeZone(concat(
            bytes(131, 1, 45, 0, 46, 1),
            variable(5, "+01:00"))), "+01:00");
        assertEquals(readTimeZone(concat(
            bytes(131, 0),
            variable(5, "-03:30"))), "-03:30");
        assertNull(readTimeZone(new byte[0]));
        // truncated
        assertNull(readTimeZone(bytes(5, 6, '+', '0', '9')));
        assertNull(readTimeZone(bytes(5)));
        assertNull(readTimeZone(bytes(131)));
        assertNull(readTimeZone(bytes(131, 9, 8, 0, 8, 0)));
    }

    private String readTimeZone(byte[] statusVariables) throws IOException {
        return deserializer.deserialize(event(statusVariables, "test", "BEGIN")).getTimeZone();
    }

    private static ByteArrayInputStream event(byte[] statusVariables, String database, String sql) {
        return event(statusVariables, database, sql.getBytes(StandardCharsets.UTF_8));
    }

    private static ByteArrayInputStream event(byte[] statusVariables, String database, byte[] sql) {
        byte[] databaseName = database.getBytes(StandardCharsets.UTF_8);
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        write(output, bytes(7, 0, 0, 0)); // thread id
        write(output, bytes(0, 0, 0, 0)); // execution time
        output.write(databaseName.length);
        write(output, bytes(0, 0)); // error code
        write(output, bytes(statusVariables.length & 0xFF, statusVariables.length >> 8));
        write(output, statusVariables);
        write(output, databaseName);
        output.write(0);
        write(output, sql);
        return new ByteArrayInputStream(output.toByteArray());
    }

    private static byte[] variable(int code, String value) {
        byte[] text = value.getBytes(StandardCharsets.US_ASCII);
        return concat(bytes(code, text.length), text);
    }

    private static byte[] concat(byte[]... parts) {
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        for (byte[] part : parts) {
            write(output, part);
        }
        return output.toByteArray();
    }

    private static void write(ByteArrayOutputStream output, byte[] bytes) {
        output.write(bytes, 0, bytes.length);
    }

    private static byte[] bytes(int... values) {
        byte[] bytes = new byte[values.length];
        for (int i = 0; i < values.length; i++) {
            bytes[i] = (byte) values[i];
        }
        return bytes;
    }
}
