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
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;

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
        eventData.setSql(QueryEventSqlDecoder.decode(inputStream.read(inputStream.available()),
            status.clientCollation(), status.sqlMode()));
        return eventData;
    }

    private record StatusVariables(int clientCollation, long sqlMode, String timeZone) {
    }

    /**
     * The server writes the client charset before the time zone. Stop at unknown variables, whose length is
     * not known, but keep any charset already read. Older events without a charset retain the UTF-8 default.
     */
    private static StatusVariables readStatusVariables(byte[] statusVariables) {
        ByteBuffer status = ByteBuffer.wrap(statusVariables).order(ByteOrder.LITTLE_ENDIAN);
        int clientCollation = 0;
        long sqlMode = 0;
        String timeZone = null;
        scan:
        while (status.hasRemaining()) {
            int code = Byte.toUnsignedInt(status.get());
            int skip;
            switch (code) {
                case Q_FLAGS2_CODE, Q_AUTO_INCREMENT, Q_MASTER_DATA_WRITTEN_CODE -> skip = 4;
                case Q_TABLE_MAP_FOR_UPDATE_CODE -> skip = 8;
                case Q_LC_TIME_NAMES_CODE, Q_CHARSET_DATABASE_CODE -> skip = 2;
                case Q_SQL_MODE_CODE -> {
                    if (status.remaining() < Long.BYTES) {
                        break scan;
                    }
                    sqlMode = status.getLong();
                    continue;
                }
                case Q_CHARSET_CODE -> {
                    // Three collation IDs: character_set_client, collation_connection, collation_server.
                    if (status.remaining() < 6) {
                        break scan;
                    }
                    clientCollation = Short.toUnsignedInt(status.getShort());
                    skip = 4;
                }
                case Q_CHARACTER_SET_COLLATIONS -> {
                    // Each pair contains a two-byte charset and a two-byte collation.
                    if (!status.hasRemaining()) {
                        break scan;
                    }
                    skip = Byte.toUnsignedInt(status.get()) * 4;
                }
                case Q_CATALOG_CODE, Q_CATALOG_NZ_CODE, Q_TIME_ZONE_CODE -> {
                    if (!status.hasRemaining()) {
                        break scan;
                    }
                    int length = Byte.toUnsignedInt(status.get());
                    if (code == Q_TIME_ZONE_CODE) {
                        if (length <= status.remaining()) {
                            timeZone = new String(statusVariables, status.position(), length, StandardCharsets.US_ASCII);
                        }
                        break scan;
                    }
                    skip = length + (code == Q_CATALOG_CODE ? 1 : 0);
                }
                default -> {
                    break scan;
                }
            }
            if (skip > status.remaining()) {
                break;
            }
            status.position(status.position() + skip);
        }
        return new StatusVariables(clientCollation, sqlMode, timeZone);
    }
}
