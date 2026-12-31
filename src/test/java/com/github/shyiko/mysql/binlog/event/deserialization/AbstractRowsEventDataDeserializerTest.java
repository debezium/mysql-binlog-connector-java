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

import com.github.shyiko.mysql.binlog.event.EventData;
import com.github.shyiko.mysql.binlog.event.deserialization.AbstractRowsEventDataDeserializer.UnixTime;
import com.github.shyiko.mysql.binlog.io.ByteArrayInputStream;
import org.testng.annotations.Test;

import java.io.IOException;
import java.util.Calendar;
import java.util.TimeZone;

import static org.testng.Assert.assertEquals;

/**
 * @author <a href="mailto:stanley.shyiko@gmail.com">Stanley Shyiko</a>
 */
public class AbstractRowsEventDataDeserializerTest {

    @Test
    public void testFrom() throws Exception {
        assetTimeEquals(UnixTime.from(2260, 8, 19, 0, 0, 0, 0),
            timestamp(2260, 8, 19, 0, 0, 0, 0));
        assetTimeEquals(UnixTime.from(2016, 8, 19, 0, 0, 0, 0),
            timestamp(2016, 8, 19, 0, 0, 0, 0));
        assetTimeEquals(UnixTime.from(1970, 1, 1, 0, 0, 0, 0), 0);
        assetTimeEquals(UnixTime.from(1969, 1, 1, 0, 0, 0, 0),
            -365L * 24 * 60 * 60 * 1000);
        assetTimeEquals(UnixTime.from(1582, 10, 15, 0, 0, 0, 0),
            timestamp(1582, 10, 15, 0, 0, 0, 0));
        assetTimeEquals(UnixTime.from(1582, 10, 14, 0, 0, 0, 0),
            timestamp(1582, 10, 14, 0, 0, 0, 0));
        assetTimeEquals(UnixTime.from(1, 1, 1, 0, 0, 0, 0),
            timestamp(1, 1, 1, 0, 0, 0, 0));
        assetTimeEquals(UnixTime.from(0000, 12, 30, 0, 0, 0, 0),
            timestamp(0000, 12, 30, 0, 0, 0, 0));
    }

    @Test
    public void testZeroInDate() throws Exception {
        final long invalidDate = 0L;
        AbstractRowsEventDataDeserializer<EventData> dummyDes = new AbstractRowsEventDataDeserializer<EventData>(null) {
            @Override
            public EventData deserialize(ByteArrayInputStream inputStream) throws IOException {
                return null;
            }
        };
        dummyDes.setInvalidDateAndTimeRepresentation(invalidDate);

        assetTimeEquals(dummyDes.asUnixTime(0000, 12, 30, 0, 0, 0, 0),
            timestamp(0000, 12, 30, 0, 0, 0, 0));
        assetTimeEquals(dummyDes.asUnixTime(2026, 0, 30, 0, 0, 0, 0),
            invalidDate);
        assetTimeEquals(dummyDes.asUnixTime(2026, 12, 0, 0, 0, 0, 0),
            invalidDate);
    }

    @Test
    public void testFromProlepticGregorian() throws Exception {
        assetTimeEquals(UnixTime.fromProlepticGregorian(1, 1, 1, 0, 0, 0, 0), isoTimestamp(1, 1, 1));
        assetTimeEquals(UnixTime.fromProlepticGregorian(1000, 1, 1, 0, 0, 0, 0), isoTimestamp(1000, 1, 1));
        assetTimeEquals(UnixTime.fromProlepticGregorian(1582, 10, 4, 0, 0, 0, 0), isoTimestamp(1582, 10, 4));
        // these ten days do not exist in the calendar of from()
        assetTimeEquals(UnixTime.fromProlepticGregorian(1582, 10, 10, 0, 0, 0, 0), isoTimestamp(1582, 10, 10));
        assetTimeEquals(UnixTime.fromProlepticGregorian(1582, 10, 14, 23, 59, 59, 999),
            isoTimestamp(1582, 10, 15) - 1);
        assetTimeEquals(UnixTime.fromProlepticGregorian(0, 3, 21, 0, 0, 0, 0), isoTimestamp(0, 3, 21));
        assetTimeEquals(UnixTime.fromProlepticGregorian(1000, 1, 1, 1, 2, 3, 4),
            isoTimestamp(1000, 1, 1) + ((1 * 60 + 2) * 60 + 3) * 1000 + 4);
        // the two calendars differ by five days in the year 1000
        assetTimeEquals(UnixTime.from(1000, 1, 1, 0, 0, 0, 0) - UnixTime.fromProlepticGregorian(1000, 1, 1, 0, 0, 0, 0),
            5L * 24 * 60 * 60 * 1000);
    }

    @Test
    public void testFromProlepticGregorianSinceCutover() throws Exception {
        assetTimeEquals(UnixTime.fromProlepticGregorian(1582, 10, 15, 0, 0, 0, 0), isoTimestamp(1582, 10, 15));
        assetTimeEquals(UnixTime.fromProlepticGregorian(1969, 12, 31, 23, 59, 59, 999), -1);
        assetTimeEquals(UnixTime.fromProlepticGregorian(9999, 12, 31, 0, 0, 0, 0), isoTimestamp(9999, 12, 31));
        assetTimeEquals(UnixTime.fromProlepticGregorian(2016, 8, 19, 0, 0, 0, 0),
            UnixTime.from(2016, 8, 19, 0, 0, 0, 0));
    }

    @Test
    public void testDateBeforeCutoverAsLong() throws Exception {
        AbstractRowsEventDataDeserializer<EventData> asLong = new AbstractRowsEventDataDeserializer<EventData>(null) {
            @Override
            public EventData deserialize(ByteArrayInputStream inputStream) throws IOException {
                return null;
            }
        };
        asLong.setDeserializeDateAndTimeAsLong(true);
        assetTimeEquals(asLong.asUnixTime(1000, 1, 1, 0, 0, 0, 0), isoTimestamp(1000, 1, 1));

        AbstractRowsEventDataDeserializer<EventData> asDate = new AbstractRowsEventDataDeserializer<EventData>(null) {
            @Override
            public EventData deserialize(ByteArrayInputStream inputStream) throws IOException {
                return null;
            }
        };
        // a java.util.Date of this value reads 1000-01-01 in GMT
        assetTimeEquals(asDate.asUnixTime(1000, 1, 1, 0, 0, 0, 0), timestamp(1000, 1, 1, 0, 0, 0, 0));
    }

    @Test
    public void testDeserializeTimeV2() throws Exception {
        // 01:02:03 (meta=0)
        assertTimeV2(0, new byte[]{ (byte) 0x80, 0x10, (byte) 0x83 }, 3723000L, 3723000000L);
        // 01:02:03.456789 (meta=6)
        assertTimeV2(6, new byte[]{ (byte) 0x80, 0x10, (byte) 0x83, 0x06, (byte) 0xF8, 0x55 },
            3723456L, 3723456789L);
        // 00:00:00 (meta=0, meta=6)
        assertTimeV2(0, new byte[]{ (byte) 0x80, 0x00, 0x00 }, 0L, 0L);
        assertTimeV2(6, new byte[]{ (byte) 0x80, 0x00, 0x00, 0x00, 0x00, 0x00 }, 0L, 0L);
        // -01:02:03 (meta=0)
        assertTimeV2(0, new byte[]{ 0x7F, (byte) 0xEF, 0x7D }, -3723000L, -3723000000L);
        // -838:59:59 (meta=0, meta=6)
        assertTimeV2(0, new byte[]{ 0x4B, (byte) 0x91, 0x05 }, -3020399000L, -3020399000000L);
        assertTimeV2(6, new byte[]{ 0x4B, (byte) 0x91, 0x05, 0x00, 0x00, 0x00 },
            -3020399000L, -3020399000000L);
        // -00:00:00.5 (meta=1, fspLength=1)
        assertTimeV2(1, new byte[]{ 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xCE }, -500L, -500000L);
        // -00:00:00.001 (meta=3, fspLength=2)
        assertTimeV2(3, new byte[]{ 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xF6 }, -1L, -1000L);
        // -00:00:01.234567 (meta=6, fspLength=3)
        assertTimeV2(6, new byte[]{ 0x7F, (byte) 0xFF, (byte) 0xFE, (byte) 0xFC, 0x6B, (byte) 0xB9 },
            -1234L, -1234567L);
        // -00:00:00.000012 (meta=6, sub-millisecond negative)
        assertTimeV2(6, new byte[]{ 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xF4 },
            0L, -12L);
    }

    @Test
    public void testDeserializeTimeV2WithInvalidDateRepresentations() throws Exception {
        AbstractRowsEventDataDeserializer<EventData> negativeOne = newDeserializer(true, true, -1L);
        // -00:00:00.001 (meta=3 and meta=6) must return -1000 us, not -1
        assertEquals(negativeOne.deserializeTimeV2(3,
            new ByteArrayInputStream(new byte[]{ 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xF6 })),
            -1000L);
        assertEquals(negativeOne.deserializeTimeV2(6,
            new ByteArrayInputStream(new byte[]{ 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFC, 0x18 })),
            -1000L);

        AbstractRowsEventDataDeserializer<EventData> zero = newDeserializer(true, true, 0L);
        // +00:00:00.000012 and -00:00:00.000012 must preserve sub-millisecond microseconds
        assertEquals(zero.deserializeTimeV2(6,
            new ByteArrayInputStream(new byte[]{ (byte) 0x80, 0x00, 0x00, 0x00, 0x00, 0x0C })),
            12L);
        assertEquals(zero.deserializeTimeV2(6,
            new ByteArrayInputStream(new byte[]{ 0x7F, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xFF, (byte) 0xF4 })),
            -12L);
    }

    @Test
    public void testDeserializeTime() throws Exception {
        // +01:02:03 (+10203 = 0x0027DB LE)
        assertTime(new byte[]{ (byte) 0xDB, 0x27, 0x00 }, 3723000L);
        // 00:00:00
        assertTime(new byte[]{ 0x00, 0x00, 0x00 }, 0L);
        // -00:00:01 (-1 = 0xFFFFFF LE)
        assertTime(new byte[]{ (byte) 0xFF, (byte) 0xFF, (byte) 0xFF }, -1000L);
        // -01:02:03 (-10203 = 0xFFD825 LE)
        assertTime(new byte[]{ 0x25, (byte) 0xD8, (byte) 0xFF }, -3723000L);
        // -838:59:59 (-8385959 = 0x800A59 LE)
        assertTime(new byte[]{ 0x59, 0x0A, (byte) 0x80 }, -3020399000L);
    }

    private void assertTimeV2(int meta, byte[] bytes, long expectedMillis, long expectedMicros) throws Exception {
        assertEquals(newDeserializer(false, false, null).deserializeTimeV2(meta, new ByteArrayInputStream(bytes)),
            new java.sql.Time(expectedMillis));
        assertEquals(newDeserializer(true, false, null).deserializeTimeV2(meta, new ByteArrayInputStream(bytes)),
            expectedMillis);
        assertEquals(newDeserializer(true, true, null).deserializeTimeV2(meta, new ByteArrayInputStream(bytes)),
            expectedMicros);
    }

    private void assertTime(byte[] bytes, long expectedMillis) throws Exception {
        assertEquals(newDeserializer(false, false, null).deserializeTime(new ByteArrayInputStream(bytes)),
            new java.sql.Time(expectedMillis));
        assertEquals(newDeserializer(true, false, null).deserializeTime(new ByteArrayInputStream(bytes)),
            expectedMillis);
        assertEquals(newDeserializer(true, true, null).deserializeTime(new ByteArrayInputStream(bytes)),
            expectedMillis * 1000);
    }

    private static AbstractRowsEventDataDeserializer<EventData> newDeserializer(
            boolean asLong, boolean micros, Long invalidDateAndTime) {
        AbstractRowsEventDataDeserializer<EventData> deserializer = new AbstractRowsEventDataDeserializer<EventData>(null) {
            @Override
            public EventData deserialize(ByteArrayInputStream inputStream) throws IOException {
                return null;
            }
        };
        deserializer.setDeserializeDateAndTimeAsLong(asLong);
        deserializer.setMicrosecondsPrecision(micros);
        deserializer.setInvalidDateAndTimeRepresentation(invalidDateAndTime);
        return deserializer;
    }

    private static long isoTimestamp(int year, int month, int dayOfMonth) {
        return java.time.LocalDate.of(year, month, dayOfMonth).toEpochDay() * 24 * 60 * 60 * 1000;
    }

    private void assetTimeEquals(long actual, long expected) {
        assertEquals(actual, expected, actual + " != " + expected +
            ", discrepancy: " + (actual - expected));
    }

    // checkstyle, please ignore ParameterNumber for the next line
    private long timestamp(int year, int month, int dayOfMonth, int hourOfDay,
            int minute, int second, int millis) {
        Calendar c = Calendar.getInstance(TimeZone.getTimeZone("GMT"));
        c.set(Calendar.YEAR, year);
        c.set(Calendar.MONTH, month - 1);
        c.set(Calendar.DAY_OF_MONTH, dayOfMonth);
        c.set(Calendar.HOUR_OF_DAY, hourOfDay);
        c.set(Calendar.MINUTE, minute);
        c.set(Calendar.SECOND, second);
        c.set(Calendar.MILLISECOND, millis);
        return c.getTimeInMillis();
    }

}
