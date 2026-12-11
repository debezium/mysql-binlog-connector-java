package com.github.shyiko.mysql.binlog.io;

import org.testng.annotations.Test;

import java.io.EOFException;
import java.io.FilterInputStream;
import java.io.IOException;
import java.io.InputStream;

import static org.testng.Assert.assertEquals;
import static org.testng.Assert.expectThrows;

public class ByteArrayInputStreamTest {
    @Test
    public void testReadStringAsUtf8() throws Exception {
        byte[] name = "주문".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        ByteArrayInputStream in = new ByteArrayInputStream(name);
        assertEquals(in.readString(name.length), "주문");
    }

    @Test
    public void testReadZeroTerminatedStringAsUtf8() throws Exception {
        byte[] name = "주문".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        byte[] terminated = java.util.Arrays.copyOf(name, name.length + 1);
        ByteArrayInputStream in = new ByteArrayInputStream(terminated);
        assertEquals(in.readZeroTerminatedString(), "주문");
    }

    @Test
    public void testReadToArray() throws Exception {
        byte[] buff = new byte[]{0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15};
        ByteArrayInputStream in = new ByteArrayInputStream(buff);
        assertEquals(in.getPosition(), 0);

        byte[] b = new byte[20];

        int read = in.read(b, 0, 0);
        assertEquals(read, 0);
        assertEquals(in.getPosition(), 0);

        read = in.read(b, 0, 4);
        assertEquals(read, 4);
        assertEquals(b[3], 3);
        assertEquals(in.getPosition(), 4);

        read = in.read(b, 4, 4);
        assertEquals(read, 4);
        assertEquals(b[7], 7);
        assertEquals(in.getPosition(), 8);

        read = in.read(b, 8, 4);
        assertEquals(read, 4);
        assertEquals(b[11], 11);
        assertEquals(in.getPosition(), 12);

        read = in.read(b, 12, 4);
        assertEquals(read, 4);
        assertEquals(b[15], 15);
        assertEquals(in.getPosition(), 16);

        read = in.read(b, 16, 4);
        assertEquals(read, -1);
        assertEquals(in.getPosition(), 16);
    }

    @Test
    public void testReadToArrayWithinBlockBoundaries() throws Exception {
        byte[] buff = new byte[]{0, 1, 2, 3, 4, 5, 6, 7, 8};
        ByteArrayInputStream in = new ByteArrayInputStream(buff);
        byte[] b = new byte[8];

        in.enterBlock(4);

        int read = in.read(b, 0, 3);
        assertEquals(read, 3);
        assertEquals(b[2], 2);

        read = in.read(b, 3, 3);
        assertEquals(read, 1);
        assertEquals(b[3], 3);

        read = in.read(b, 4, 3);
        assertEquals(read, -1);
    }

    @Test(expectedExceptions = NullPointerException.class)
    public void testReadToArrayWithNullBuff() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{});
        in.read(null, 0, 4);
    }

    @Test(expectedExceptions = IndexOutOfBoundsException.class)
    public void testReadToArrayWhenLenExceedsBuffSize() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{0, 1, 2});
        byte[] b = new byte[1];
        in.read(b, 0, 4);
    }

    @Test(expectedExceptions = IndexOutOfBoundsException.class)
    public void testReadToArrayWhenOffsetNegative() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{0, 1, 2});
        byte[] b = new byte[1];
        in.read(b, -1, 1);
    }

    @Test(expectedExceptions = IndexOutOfBoundsException.class)
    public void testReadToArrayWhenLengthNegative() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{0, 1, 2});
        byte[] b = new byte[1];
        in.read(b, 0, -1);
    }

    @Test
    public void testPeekAndReadToArray() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{5, 6, 7});
        byte[] b = new byte[3];
        assertEquals(in.peek(), 5);
        int read = in.read(b, 0, 3);
        assertEquals(read, 3);
        assertEquals(b[0], 5);
        assertEquals(b[2], 7);
    }

    @Test
    public void testResetWithoutMarkReturnsToTheStart() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{1, 2, 3});
        in.read();
        assertEquals(in.peek(), 2);

        in.reset();

        assertEquals(in.getPosition(), 0);
        assertEquals(in.read(), 1);
        assertEquals(in.getPosition(), 1);
    }

    @Test
    public void testResetRestoresTheBlockAtMark() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{10, 11, 12});
        in.enterBlock(2);
        in.mark(Integer.MAX_VALUE);
        assertEquals(in.readInteger(2), 11 << 8 | 10);

        in.reset();

        assertEquals(in.readInteger(2), 11 << 8 | 10);
        assertEquals(in.available(), 0);
    }

    @Test
    public void testResetRestoresThePeekedByteAtMark() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{10, 11, 12});
        assertEquals(in.peek(), 10);
        in.mark(Integer.MAX_VALUE);
        assertEquals(in.read(), 10);

        in.reset();

        assertEquals(in.getPosition(), 0);
        assertEquals(in.read(), 10);
        assertEquals(in.read(), 11);
    }

    @Test
    public void testEnterBlockCountsAPeekedByte() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{10, 11, 12});
        assertEquals(in.peek(), 10);
        in.enterBlock(2);

        assertEquals(in.available(), 2);
        assertEquals(in.readInteger(2), 11 << 8 | 10);
        assertEquals(in.available(), 0);
    }

    @Test
    public void testSkipToTheEndOfTheBlockConsumesAPeekedByte() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{10, 11, 12});
        in.enterBlock(2);
        assertEquals(in.peek(), 10);
        assertEquals(in.available(), 2);

        in.skipToTheEndOfTheBlock();

        assertEquals(in.read(), 12);
    }

    @Test
    public void testReadToArrayCountsAPeekedByteInThePosition() throws Exception {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{10, 11, 12});
        assertEquals(in.peek(), 10);
        byte[] b = new byte[2];

        assertEquals(in.read(b, 0, 2), 2);

        assertEquals(b, new byte[]{10, 11});
        assertEquals(in.getPosition(), 2);
    }

    @Test
    public void testSkipToTheEndOfTheBlockFailsWhenTheStreamEndsFirst() {
        ByteArrayInputStream in = new ByteArrayInputStream(new byte[]{10, 11, 12});
        in.enterBlock(5);

        expectThrows(EOFException.class, in::skipToTheEndOfTheBlock);
    }

    @Test
    public void testSkipToTheEndOfTheBlockWhenTheStreamReadsOneByteAtATime() throws Exception {
        InputStream oneByteAtATime = new FilterInputStream(new java.io.ByteArrayInputStream(new byte[]{1, 2, 3, 4, 5})) {
            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                return super.read(b, off, Math.min(len, 1));
            }

            @Override
            public long skip(long n) throws IOException {
                return super.skip(Math.min(n, 1));
            }
        };
        ByteArrayInputStream in = new ByteArrayInputStream(oneByteAtATime);
        in.enterBlock(4);
        assertEquals(in.read(), 1);

        in.skipToTheEndOfTheBlock();

        assertEquals(in.read(), 5);
    }
}
