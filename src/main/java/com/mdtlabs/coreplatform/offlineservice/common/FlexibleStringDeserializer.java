package com.mdtlabs.coreplatform.offlineservice.common;

import java.util.HashMap;
import java.util.Map;

import tools.jackson.core.JsonParser;
import tools.jackson.databind.DeserializationContext;
import tools.jackson.core.type.TypeReference;
import tools.jackson.databind.ValueDeserializer;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.ObjectMapper;

/**
 * Deserializes string-or-object JSON values into a string.
 */
public class FlexibleStringDeserializer extends ValueDeserializer<Map<String, Object>> {

    @Override
    public Map<String, Object> deserialize(JsonParser parser, DeserializationContext context) {
        JsonNode node = context.readTree(parser);
        if (node == null || node.isNull()) {
            return new HashMap<>();
        }
        ObjectMapper mapper = new ObjectMapper();
        if (node.isString()) {
            String text = node.asString();
            if (text == null || text.isBlank()) {
                return new HashMap<>();
            }
            return mapper.readValue(text, new TypeReference<Map<String, Object>>() {
            });
        }
        return mapper.convertValue(node, new TypeReference<Map<String, Object>>() {
        });
    }
}
