/*
 * Copyright Debezium Authors.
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
package com.github.shyiko.mysql.binlog.network.protocol;

import org.testng.annotations.Test;

import java.nio.charset.StandardCharsets;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.assertNull;

public class ErrorPacketTest {

    private static final int ER_CON_COUNT_ERROR = 1040;

    @Test
    public void testErrorWithSqlState() throws Exception {
        ErrorPacket packet = new ErrorPacket(packet(ER_CON_COUNT_ERROR, "#08004Too many connections"));

        assertEquals(packet.getErrorCode(), ER_CON_COUNT_ERROR);
        assertEquals(packet.getSqlState(), "08004");
        assertEquals(packet.getErrorMessage(), "Too many connections");
    }

    @Test
    public void testErrorWithoutSqlState() throws Exception {
        ErrorPacket packet = new ErrorPacket(packet(ER_CON_COUNT_ERROR, "Too many connections"));

        assertEquals(packet.getErrorCode(), ER_CON_COUNT_ERROR);
        assertNull(packet.getSqlState());
        assertEquals(packet.getErrorMessage(), "Too many connections");
    }

    private static byte[] packet(int errorCode, String rest) {
        byte[] text = rest.getBytes(StandardCharsets.UTF_8);
        byte[] packet = new byte[2 + text.length];
        packet[0] = (byte) errorCode;
        packet[1] = (byte) (errorCode >>> 8);
        System.arraycopy(text, 0, packet, 2, text.length);
        return packet;
    }
}
