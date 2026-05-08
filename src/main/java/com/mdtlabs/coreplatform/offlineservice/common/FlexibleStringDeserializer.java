package com.mdtlabs.coreplatform.offlineservice.common;

import java.io.IOException;
import java.util.HashMap;
import java.util.Map;

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.JsonNodeType;

/**
 * Deserializes string-or-object JSON values into a string.
 */
public class FlexibleStringDeserializer extends JsonDeserializer<Map<String, Object>> {

    @Override
    public Map<String, Object> deserialize(JsonParser parser, DeserializationContext context) throws IOException {
        JsonNode node = parser.getCodec().readTree(parser);
        if (node == null || node.isNull()) {
            return new HashMap<>();
        }
        ObjectMapper mapper = new ObjectMapper();
        if (node.getNodeType() == JsonNodeType.STRING) {
            String text = node.asText();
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
