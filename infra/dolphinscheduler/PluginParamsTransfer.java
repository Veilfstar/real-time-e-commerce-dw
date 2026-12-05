/*
 * Compatibility adaptation for Apache DolphinScheduler 3.2.2.
 * Distributed under the Apache License, Version 2.0.
 */
package org.apache.dolphinscheduler.spi.params;

import com.fasterxml.jackson.core.type.TypeReference;
import org.apache.dolphinscheduler.common.utils.JSONUtils;
import org.apache.dolphinscheduler.spi.params.base.PluginParams;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

public class PluginParamsTransfer {
    public static String transferParamsToJson(List<PluginParams> parameters) {
        return JSONUtils.toJsonString(parameters);
    }

    public static List<PluginParams> transferJsonToParamsList(String json) {
        return JSONUtils.toList(json, PluginParams.class);
    }

    public static Map<String, String> getPluginParamsMap(String json) {
        Map<String, String> result = new HashMap<>();
        if (json.trim().startsWith("{")) {
            // The API persists a JSON object; earlier instances may still contain form fields.
            JSONUtils.toMap(json, String.class, Object.class)
                    .forEach((name, value) -> result.put(name, stringValue(value)));
        } else {
            for (PluginParams parameter : transferJsonToParamsList(json)) {
                result.put(parameter.getName(), stringValue(parameter.getValue()));
            }
        }
        return result;
    }

    public static List<Map<String, Object>> generatePluginParams(String json, String template) {
        return generatePluginParams(JSONUtils.toMap(json, String.class, Object.class), template);
    }

    public static List<Map<String, Object>> generatePluginParams(Map<String, Object> values, String template) {
        if (values == null || values.isEmpty()) {
            return null;
        }
        List<Map<String, Object>> fields =
                JSONUtils.parseObject(template, new TypeReference<List<Map<String, Object>>>() { });
        for (Map<String, Object> field : fields) {
            field.put("value", values.get(field.get("field")));
        }
        return fields;
    }

    private static String stringValue(Object value) {
        return value == null ? null : value.toString();
    }
}
