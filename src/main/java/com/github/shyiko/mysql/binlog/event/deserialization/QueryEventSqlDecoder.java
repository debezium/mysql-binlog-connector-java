/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.shyiko.mysql.binlog.event.deserialization;

import java.nio.ByteBuffer;
import java.nio.CharBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CharsetDecoder;
import java.nio.charset.StandardCharsets;

/** Decodes the original SQL bytes, preserving the spelling of quotes, escapes and introducers. */
final class QueryEventSqlDecoder {

    // MySQL sql/system_variables.h
    private static final long ANSI_QUOTES = 1L << 2;
    private static final long NO_BACKSLASH_ESCAPES = 1L << 20;
    private static final Charset LATIN1 = Charset.forName("windows-1252");

    private final byte[] sql;
    private final Charset charset;
    private final boolean ansiQuotes;
    private final boolean backslashEscapes;
    private CharsetDecoder decoder;
    private ByteBuffer input;
    private CharBuffer character;

    private QueryEventSqlDecoder(byte[] sql, Charset charset, long sqlMode) {
        this.sql = sql;
        this.charset = charset;
        ansiQuotes = (sqlMode & ANSI_QUOTES) != 0;
        backslashEscapes = (sqlMode & NO_BACKSLASH_ESCAPES) == 0;
    }

    static String decode(byte[] sql, int clientCollation, long sqlMode) {
        // Transaction markers such as BEGIN and COMMIT need neither a charset lookup nor a decoder.
        if (isAscii(sql, 0, sql.length)) {
            return new String(sql, StandardCharsets.US_ASCII);
        }
        Charset client = QueryEventCharsets.forCollation(clientCollation);
        QueryEventSqlDecoder decoder = new QueryEventSqlDecoder(sql, client, sqlMode);
        if (acceptsEveryByte(client)) {
            return decoder.decode(false);
        }
        // Some server-generated statements are UTF-8 but still declare the client charset. Read a statement as
        // UTF-8 only when it is invalid in the client charset and valid in UTF-8. The statement is scanned again,
        // since a client charset such as sjis can take a backtick for the second byte of a character.
        String decoded = decoder.decode(true);
        if (decoded == null) {
            decoded = new QueryEventSqlDecoder(sql, StandardCharsets.UTF_8, sqlMode).decode(true);
        }
        return decoded != null ? decoded : decoder.decode(false);
    }

    /** UTF-8 is the last resort, and latin1 maps every byte, so neither needs the strict check. */
    private static boolean acceptsEveryByte(Charset charset) {
        return charset.equals(StandardCharsets.UTF_8) || charset.equals(LATIN1);
    }

    private static boolean isAscii(byte[] bytes, int start, int end) {
        for (int i = start; i < end; i++) {
            if (bytes[i] < 0) {
                return false;
            }
        }
        return true;
    }

    /**
     * An introducer names the encoding of just the next string literal. Locate its original byte range
     * before converting anything to text, since decoding the whole statement can lose those bytes.
     * Introduced literals say nothing about the encoding of the rest, so the strict check leaves them out.
     *
     * @return null if strict and the statement without its introduced literals is not valid in the charset
     */
    private String decode(boolean strict) {
        if (!containsUnderscore()) {
            return decodeRange(0, sql.length, strict);
        }
        StringBuilder result = new StringBuilder(sql.length);
        int start = 0;
        String introducer = null;
        for (int i = skipWhitespaceAndComments(0); i < sql.length; i = skipWhitespaceAndComments(i)) {
            byte c = sql[i];
            if (isWord(c)) {
                int word = i;
                do {
                    i = nextCharacter(i);
                } while (i < sql.length && isWord(sql[i]));
                introducer = c == '_' ? introducerName(word + 1, i) : null;
                continue;
            }
            if (c == '\'' || c == '"' || c == '`') {
                boolean literal = c == '\'' || (c == '"' && !ansiQuotes);
                int end = closingQuote(i, literal && backslashEscapes);
                if (end == sql.length) {
                    break;
                }
                if (literal && introducer != null && !isAscii(sql, i + 1, end)) {
                    String before = decodeRange(start, i + 1, strict);
                    if (before == null) {
                        return null;
                    }
                    result.append(before).append(decodeIntroduced(i + 1, end, introducer));
                    start = end;
                }
                i = end;
            }
            introducer = null;
            i++;
        }
        String rest = decodeRange(start, sql.length, strict);
        return rest == null ? null : result.append(rest).toString();
    }

    private boolean containsUnderscore() {
        for (byte b : sql) {
            if (b == '_') {
                return true;
            }
        }
        return false;
    }

    private String introducerName(int from, int to) {
        String name = new String(sql, from, to - from, StandardCharsets.US_ASCII);
        return QueryEventCharsets.isName(name) ? name : null;
    }

    /** A literal whose charset cannot be decoded, such as _binary, is read like the statement around it. */
    private String decodeIntroduced(int from, int to, String introducer) {
        Charset named = QueryEventCharsets.forName(introducer);
        return decodeLeniently(from, to, named != null ? named : charset);
    }

    private String decodeRange(int from, int to, boolean strict) {
        if (!strict) {
            return decodeLeniently(from, to, charset);
        }
        try {
            return charset.newDecoder().decode(ByteBuffer.wrap(sql, from, to - from)).toString();
        } catch (CharacterCodingException e) {
            return null;
        }
    }

    private String decodeLeniently(int from, int to, Charset charset) {
        String text = new String(sql, from, to - from, charset);
        if (!charset.equals(LATIN1) || text.indexOf('\uFFFD') < 0) {
            return text;
        }
        // MySQL latin1 maps the five undefined Windows-1252 bytes to the corresponding C1 controls.
        char[] chars = text.toCharArray();
        for (int i = 0; i < chars.length; i++) {
            if (chars[i] == '\uFFFD') {
                chars[i] = (char) (sql[from + i] & 0xff);
            }
        }
        return new String(chars);
    }

    private int skipWhitespaceAndComments(int i) {
        while (i < sql.length) {
            if ((sql[i] & 0xff) <= ' ') {
                i++;
            } else if (sql[i] == '#' || (sql[i] == '-' && follows(i, '-') &&
                i + 2 < sql.length && (sql[i + 2] & 0xff) <= ' ')) {
                while (i < sql.length && sql[i] != '\n') {
                    i++;
                }
            } else if (isExecutableComment(i)) {
                // The server runs its content. The closing marker is read as two operators.
                i += 3;
            } else if (sql[i] == '/' && follows(i, '*')) {
                i += 2;
                while (i < sql.length && !(sql[i] == '*' && follows(i, '/'))) {
                    i++;
                }
                i += 2;
            } else {
                break;
            }
        }
        return i;
    }

    /** Comments such as /*!80016 ... and MariaDB's /*M!100301 ... contain SQL. */
    private boolean isExecutableComment(int i) {
        return sql[i] == '/' && follows(i, '*') && (follows(i + 1, '!') || follows(i + 1, 'M') && follows(i + 2, '!'));
    }

    private boolean follows(int index, int next) {
        return index + 1 < sql.length && sql[index + 1] == next;
    }

    private static boolean isWord(byte b) {
        // Keep qualified identifiers (t._latin1) and user variables (@_latin1) together.
        return b < 0 || b == '_' || b == '$' || b == '.' || b == '@'
            || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9';
    }

    private int closingQuote(int start, boolean escapes) {
        byte quote = sql[start];
        int i = start + 1;
        while (i < sql.length) {
            if (sql[i] == quote) {
                if (!follows(i, quote)) {
                    return i;
                }
                i += 2;
            } else if (escapes && sql[i] == '\\') {
                i += 2;
            } else {
                i = nextCharacter(i);
            }
        }
        return sql.length;
    }

    private int nextCharacter(int i) {
        if (sql[i] >= 0 || acceptsEveryByte(charset)) {
            return i + 1;
        }
        // Skip a complete character so a trailing backslash or backtick is never read as SQL syntax.
        if (decoder == null) {
            decoder = charset.newDecoder();
            input = ByteBuffer.wrap(sql);
            character = CharBuffer.allocate(1);
        }
        // Invalid bytes are possible inside an introduced literal. Always make progress.
        decoder.reset().decode(input.position(i), character.clear(), false);
        return Math.max(i + 1, input.position());
    }
}
