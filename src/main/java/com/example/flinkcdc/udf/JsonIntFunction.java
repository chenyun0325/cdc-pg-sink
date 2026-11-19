package com.example.flinkcdc.udf;

import org.apache.flink.cdc.common.types.DataType;
import org.apache.flink.cdc.common.types.DataTypes;
import org.apache.flink.cdc.common.udf.UserDefinedFunction;

import java.util.regex.Matcher;
import java.util.regex.Pattern;

/** Extracts a top-level integer value from the JSON payload used by tracking rows. */
public final class JsonIntFunction implements UserDefinedFunction {
    @Override
    public DataType getReturnType() {
        return DataTypes.INT();
    }

    public Integer eval(String json, String field) {
        if (json == null || field == null || field.isEmpty()) {
            return null;
        }
        Pattern pattern = Pattern.compile(
                "\"" + Pattern.quote(field) + "\"\\s*:\\s*(?:\"([+-]?\\d+)\"|([+-]?\\d+))");
        Matcher matcher = pattern.matcher(json);
        if (!matcher.find()) {
            return null;
        }
        String value = matcher.group(1) != null ? matcher.group(1) : matcher.group(2);
        try {
            return Integer.valueOf(value);
        } catch (NumberFormatException ignored) {
            return null;
        }
    }
}
