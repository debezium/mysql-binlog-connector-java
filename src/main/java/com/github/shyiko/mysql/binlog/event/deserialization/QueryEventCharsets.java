/*
 * Copyright Debezium Authors.
 *
 * Licensed under the Apache Software License version 2.0, available at http://www.apache.org/licenses/LICENSE-2.0
 */
package com.github.shyiko.mysql.binlog.event.deserialization;

import java.nio.charset.Charset;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Set;

/**
 * Character sets usable by the binlog file reader without a server connection or JDBC driver.
 * Collation IDs come from INFORMATION_SCHEMA.COLLATIONS on MySQL 8.4 and MariaDB 11.4, including NO PAD.
 */
final class QueryEventCharsets {

    private static final Map<Integer, Charset> BY_COLLATION = new HashMap<>();
    private static final Map<String, Charset> BY_NAME = new HashMap<>();
    // Valid introducers whose literals are not decoded. The bytes of a UTF-16 or UTF-32 literal can contain escape
    // sequences, and the others have no Java charset.
    private static final Set<String> NOT_DECODED = Set.of("binary", "ucs2", "utf16", "utf16le", "utf32",
        "armscii8", "dec8", "geostd8", "hp8", "keybcs2", "swe7");

    static {
        // UTF-8 is the default for client collations. Literals can name it explicitly.
        BY_NAME.put("utf8", StandardCharsets.UTF_8);
        BY_NAME.put("utf8mb3", StandardCharsets.UTF_8);
        BY_NAME.put("utf8mb4", StandardCharsets.UTF_8);
        BY_NAME.put("ascii", StandardCharsets.US_ASCII);
        register("big5", "Big5", 1, 84, 1025, 1108);
        register("latin2", "ISO-8859-2", 2, 9, 21, 27, 77, 1033, 1101);
        register("cp850", "IBM850", 4, 80, 1028, 1104);
        register("latin1", "windows-1252", 5, 8, 15, 31, 47, 48, 49, 94, 1032, 1071);
        register("koi8r", "KOI8-R", 7, 74, 1031, 1098);
        register("ujis", "EUC-JP", 12, 91, 1036, 1115);
        register("sjis", "Shift_JIS", 13, 88, 1037, 1112);
        register("cp1251", "windows-1251", 14, 23, 50, 51, 52, 1074, 1075);
        register("hebrew", "ISO-8859-8", 16, 71, 1040, 1095);
        register("tis620", "TIS-620", 18, 89, 1042, 1113);
        // MySQL and MariaDB accept CP949 extensions in euckr.
        register("euckr", "x-windows-949", 19, 85, 1043, 1109);
        register("latin7", "ISO-8859-13", 20, 41, 42, 79, 1065, 1103);
        register("koi8u", "KOI8-U", 22, 75, 1046, 1099);
        register("gb2312", "GB2312", 24, 86, 1048, 1110);
        register("greek", "ISO-8859-7", 25, 70, 1049, 1094);
        register("cp1250", "windows-1250", 26, 34, 44, 66, 99, 1050, 1090);
        register("gbk", "GBK", 28, 87, 1052, 1111);
        register("cp1257", "windows-1257", 29, 58, 59, 1082, 1083);
        register("latin5", "ISO-8859-9", 30, 78, 1054, 1102);
        register("cp866", "IBM866", 36, 68, 1060, 1092);
        register("macce", "x-MacCentralEurope", 38, 43, 1062, 1067);
        register("macroman", "x-MacRoman", 39, 53, 1063, 1077);
        register("cp852", "IBM852", 40, 81, 1064, 1105);
        register("cp1256", "windows-1256", 57, 67, 1081, 1091);
        register("cp932", "windows-31j", 95, 96, 1119, 1120);
        register("eucjpms", "x-eucJP-Open", 97, 98, 1121, 1122);
        register("gb18030", "GB18030", 248, 249, 250);
    }

    private QueryEventCharsets() {
    }

    private static void register(String mysqlName, String javaName, int... collations) {
        if (Charset.isSupported(javaName)) {
            Charset charset = Charset.forName(javaName);
            BY_NAME.put(mysqlName, charset);
            for (int collation : collations) {
                BY_COLLATION.put(collation, charset);
            }
        }
    }

    static Charset forCollation(int id) {
        return BY_COLLATION.getOrDefault(id, StandardCharsets.UTF_8);
    }

    static boolean isName(String name) {
        String lowerCase = name.toLowerCase(Locale.ROOT);
        return BY_NAME.containsKey(lowerCase) || NOT_DECODED.contains(lowerCase);
    }

    /** Returns null if literals in this character set are not decoded. */
    static Charset forName(String name) {
        return BY_NAME.get(name.toLowerCase(Locale.ROOT));
    }
}
