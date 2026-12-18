package com.example.flink.cdc.oracle;

import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypeChecks;

import java.sql.Types;

/** Ánh xạ kiểu dữ liệu Flink CDC -> kiểu cột Oracle (DDL) và kiểu JDBC (setNull). */
final class OracleTypes {

    /** VARCHAR2 tối đa 4000 byte khi MAX_STRING_SIZE=STANDARD (mặc định); dài hơn -> CLOB. */
    static final int MAX_VARCHAR2 = 4000;
    static final int MAX_CHAR = 2000;
    static final int MAX_RAW = 2000;

    private OracleTypes() {
    }

    /** Kiểu cột Oracle, không gồm NULL/NOT NULL. */
    static String columnType(DataType type) {
        return switch (type.getTypeRoot()) {
            case CHAR -> {
                int len = DataTypeChecks.getLength(type);
                yield len <= MAX_CHAR ? "CHAR(" + len + " CHAR)" : "CLOB";
            }
            case VARCHAR -> {
                int len = DataTypeChecks.getLength(type);
                yield len <= MAX_VARCHAR2 ? "VARCHAR2(" + len + " CHAR)" : "CLOB";
            }
            case BOOLEAN -> "NUMBER(1)";
            case BINARY, VARBINARY -> {
                int len = DataTypeChecks.getLength(type);
                yield len <= MAX_RAW ? "RAW(" + len + ")" : "BLOB";
            }
            case DECIMAL -> {
                int p = DataTypeChecks.getPrecision(type);
                int s = DataTypeChecks.getScale(type);
                yield p <= 38 ? "NUMBER(" + p + ", " + s + ")" : "NUMBER";
            }
            case TINYINT -> "NUMBER(3)";
            case SMALLINT -> "NUMBER(5)";
            case INTEGER -> "NUMBER(10)";
            case BIGINT -> "NUMBER(19)";
            case FLOAT -> "BINARY_FLOAT";
            case DOUBLE -> "BINARY_DOUBLE";
            case DATE -> "DATE";
            // Oracle không có kiểu TIME: lưu dạng chuỗi ISO (HH:mm:ss.SSSSSSSSS)
            case TIME_WITHOUT_TIME_ZONE -> "VARCHAR2(18)";
            case TIMESTAMP_WITHOUT_TIME_ZONE -> "TIMESTAMP(" + fractional(type) + ")";
            case TIMESTAMP_WITH_LOCAL_TIME_ZONE ->
                    "TIMESTAMP(" + fractional(type) + ") WITH LOCAL TIME ZONE";
            case TIMESTAMP_WITH_TIME_ZONE -> "TIMESTAMP(" + fractional(type) + ") WITH TIME ZONE";
            // Kiểu lồng nhau: ghi dạng chuỗi
            case ARRAY, MAP, ROW, VARIANT -> "CLOB";
        };
    }

    /** Kiểu JDBC dùng cho {@code PreparedStatement.setNull}. */
    static int sqlType(DataType type) {
        return switch (type.getTypeRoot()) {
            case CHAR -> DataTypeChecks.getLength(type) <= MAX_CHAR ? Types.CHAR : Types.CLOB;
            case VARCHAR -> DataTypeChecks.getLength(type) <= MAX_VARCHAR2 ? Types.VARCHAR : Types.CLOB;
            case TIME_WITHOUT_TIME_ZONE -> Types.VARCHAR;
            case BOOLEAN, TINYINT, SMALLINT, INTEGER, BIGINT, DECIMAL -> Types.NUMERIC;
            case BINARY, VARBINARY -> DataTypeChecks.getLength(type) <= MAX_RAW ? Types.VARBINARY : Types.BLOB;
            case FLOAT -> Types.REAL;
            case DOUBLE -> Types.DOUBLE;
            case DATE -> Types.DATE;
            case TIMESTAMP_WITHOUT_TIME_ZONE, TIMESTAMP_WITH_LOCAL_TIME_ZONE -> Types.TIMESTAMP;
            case TIMESTAMP_WITH_TIME_ZONE -> Types.TIMESTAMP_WITH_TIMEZONE;
            case ARRAY, MAP, ROW, VARIANT -> Types.CLOB;
        };
    }

    private static int fractional(DataType type) {
        return Math.min(9, Math.max(0, DataTypeChecks.getPrecision(type)));
    }
}
