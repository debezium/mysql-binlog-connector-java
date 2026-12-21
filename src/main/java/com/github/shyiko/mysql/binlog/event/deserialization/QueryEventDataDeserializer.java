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
package com.github.shyiko.mysql.binlog.event.deserialization;

import com.github.shyiko.mysql.binlog.event.QueryEventData;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * @author <a href="mailto:stanley.shyiko@gmail.com">Stanley Shyiko</a>
 */
public class QueryEventDataDeserializer implements EventDataDeserializer<QueryEventData> {

    // status variables, as defined by Query_log_event of MySQL and MariaDB
    private static final int Q_FLAGS2_CODE = 0;
    private static final int Q_SQL_MODE_CODE = 1;
    private static final int Q_CATALOG_CODE = 2;
    private static final int Q_AUTO_INCREMENT = 3;
    private static final int Q_CHARSET_CODE = 4;
    private static final int Q_TIME_ZONE_CODE = 5;
    private static final int Q_CATALOG_NZ_CODE = 6;
    private static final int Q_LC_TIME_NAMES_CODE = 7;
    private static final int Q_CHARSET_DATABASE_CODE = 8;
    private static final int Q_TABLE_MAP_FOR_UPDATE_CODE = 9;
    private static final int Q_MASTER_DATA_WRITTEN_CODE = 10;
    // MariaDB 11.2 and later, written before the time zone when the statement resolves the collation of a charset
    private static final int Q_CHARACTER_SET_COLLATIONS = 131;

    private static final Charset LATIN1 = Charset.forName("windows-1252");
    private static final Map<Integer, Charset> CHARSETS = new ConcurrentHashMap<>();

    @Override
    public QueryEventData deserialize(ByteArrayInputStream inputStream) throws IOException {
        QueryEventData eventData = new QueryEventData();
        eventData.setThreadId(inputStream.readLong(4));
        eventData.setExecutionTime(inputStream.readLong(4));
        inputStream.skip(1); // length of the name of the database
        eventData.setErrorCode(inputStream.readInteger(2));
        int statusLength = inputStream.readInteger(2);
        StatusVariables status = readStatusVariables(inputStream.read(statusLength));
        eventData.setTimeZone(status.timeZone());
        eventData.setDatabase(inputStream.readZeroTerminatedString());
        eventData.setSql(decodeSql(inputStream.read(inputStream.available()), status.clientCharset()));
        return eventData;
    }

    /**
     * The server records a statement as the client sent it, in the client charset. Statements that the server
     * writes itself, such as the CREATE TABLE of a CREATE TABLE ... SELECT, contain identifiers in UTF-8 but
     * still name the client charset. When the bytes are not valid in the client charset and are valid UTF-8,
     * read them as UTF-8. A charset that accepts those bytes, such as gbk or any single-byte charset, cannot
     * reveal such a statement, and the client charset is kept.
     */
    private static String decodeSql(byte[] sql, Charset clientCharset) {
        if (clientCharset.equals(StandardCharsets.UTF_8)) {
            return new String(sql, StandardCharsets.UTF_8);
        }
        if (clientCharset.equals(LATIN1)) {
            return decodeLatin1(sql);
        }
        String decoded = decodeStrictly(sql, clientCharset);
        if (decoded == null) {
            decoded = decodeStrictly(sql, StandardCharsets.UTF_8);
        }
        return decoded != null ? decoded : new String(sql, clientCharset);
    }

    private static String decodeStrictly(byte[] bytes, Charset charset) {
        try {
            return charset.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(bytes)).toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    /**
     * MySQL latin1 is Windows-1252, except that it maps the five bytes that Windows-1252 leaves undefined
     * (0x81, 0x8D, 0x8F, 0x90 and 0x9D) to the control characters with the same code.
     */
    private static String decodeLatin1(byte[] bytes) {
        char[] chars = new String(bytes, LATIN1).toCharArray();
        for (int i = 0; i < bytes.length; i++) {
            switch (bytes[i] & 0xFF) {
                case 0x81, 0x8D, 0x8F, 0x90, 0x9D -> chars[i] = (char) (bytes[i] & 0xFF);
                default -> {
                }
            }
        }
        return new String(chars);
    }

    private record StatusVariables(Charset clientCharset, String timeZone) {
    }

    /**
     * The server writes the client charset before the time zone. Stop at unknown variables, whose length is
     * not known, but keep any charset already read. Older events without a charset retain the UTF-8 default.
     */
    private static StatusVariables readStatusVariables(byte[] statusVariables) {
        Charset clientCharset = StandardCharsets.UTF_8;
        int position = 0;
        while (position < statusVariables.length) {
            int code = statusVariables[position++] & 0xFF;
            switch (code) {
                case Q_FLAGS2_CODE:
                case Q_AUTO_INCREMENT:
                case Q_MASTER_DATA_WRITTEN_CODE:
                    position += 4;
                    break;
                case Q_SQL_MODE_CODE:
                case Q_TABLE_MAP_FOR_UPDATE_CODE:
                    position += 8;
                    break;
                case Q_CHARSET_CODE:
                    // Three little-endian collation IDs: character_set_client, collation_connection, collation_server.
                    if (position + 6 > statusVariables.length) {
                        return new StatusVariables(clientCharset, null);
                    }
                    int clientId = (statusVariables[position] & 0xFF) | ((statusVariables[position + 1] & 0xFF) << 8);
                    clientCharset = charsetForCollation(clientId);
                    position += 6;
                    break;
                case Q_LC_TIME_NAMES_CODE:
                case Q_CHARSET_DATABASE_CODE:
                    position += 2;
                    break;
                case Q_CHARACTER_SET_COLLATIONS:
                    // a count of pairs of a charset and a collation, two bytes each
                    if (position >= statusVariables.length) {
                        return new StatusVariables(clientCharset, null);
                    }
                    position += 1 + (statusVariables[position] & 0xFF) * 4;
                    break;
                case Q_CATALOG_CODE:
                case Q_CATALOG_NZ_CODE:
                case Q_TIME_ZONE_CODE:
                    // a length and a name, followed by a terminating zero for the old catalog variable
                    if (position >= statusVariables.length) {
                        return new StatusVariables(clientCharset, null);
                    }
                    int length = statusVariables[position++] & 0xFF;
                    if (code == Q_TIME_ZONE_CODE) {
                        String timeZone = position + length <= statusVariables.length ?
                            new String(statusVariables, position, length, StandardCharsets.US_ASCII) : null;
                        return new StatusVariables(clientCharset, timeZone);
                    }
                    position += length + (code == Q_CATALOG_CODE ? 1 : 0);
                    break;
                default:
                    return new StatusVariables(clientCharset, null);
            }
        }
        return new StatusVariables(clientCharset, null);
    }

    /**
     * Collation IDs from INFORMATION_SCHEMA.COLLATIONS on MySQL 8.4 and MariaDB 11.4, including MariaDB's
     * NO PAD collations. The file reader has no server connection or JDBC driver to resolve these IDs.
     * Keep UTF-8 for unknown collations and encodings unavailable on this JVM.
     */
    private static Charset charsetForCollation(int id) {
        return CHARSETS.computeIfAbsent(id, QueryEventDataDeserializer::resolveCharset);
    }

    private static Charset resolveCharset(int id) {
        String name = switch (id) {
            case 1, 84, 1025, 1108 -> "Big5";
            case 2, 9, 21, 27, 77, 1033, 1101 -> "ISO-8859-2"; // latin2
            case 4, 80, 1028, 1104 -> "IBM850";
            // MySQL latin1 includes the Windows-1252 extension, e.g. 0x80 is the euro sign.
            case 5, 8, 15, 31, 47, 48, 49, 94, 1032, 1071 -> "windows-1252";
            case 7, 74, 1031, 1098 -> "KOI8-R";
            case 12, 91, 1036, 1115 -> "EUC-JP"; // ujis
            case 13, 88, 1037, 1112 -> "Shift_JIS";
            case 14, 23, 50, 51, 52, 1074, 1075 -> "windows-1251";
            case 16, 71, 1040, 1095 -> "ISO-8859-8";
            case 18, 89, 1042, 1113 -> "TIS-620";
            case 19, 85, 1043, 1109 -> "x-windows-949"; // euckr, which also accepts the CP949 extension
            case 20, 41, 42, 79, 1065, 1103 -> "ISO-8859-13"; // latin7
            case 22, 75, 1046, 1099 -> "KOI8-U";
            case 24, 86, 1048, 1110 -> "GB2312";
            case 25, 70, 1049, 1094 -> "ISO-8859-7";
            case 26, 34, 44, 66, 99, 1050, 1090 -> "windows-1250";
            case 28, 87, 1052, 1111 -> "GBK";
            case 29, 58, 59, 1082, 1083 -> "windows-1257";
            case 30, 78, 1054, 1102 -> "ISO-8859-9"; // latin5
            case 36, 68, 1060, 1092 -> "IBM866";
            case 38, 43, 1062, 1067 -> "x-MacCentralEurope";
            case 39, 53, 1063, 1077 -> "x-MacRoman";
            case 40, 81, 1064, 1105 -> "IBM852";
            case 57, 67, 1081, 1091 -> "windows-1256";
            case 95, 96, 1119, 1120 -> "windows-31j"; // cp932
            case 97, 98, 1121, 1122 -> "x-eucJP-Open"; // eucjpms
            case 248, 249, 250 -> "GB18030";
            default -> null;
        };
        return name != null && Charset.isSupported(name) ? Charset.forName(name) : StandardCharsets.UTF_8;
    }
}
