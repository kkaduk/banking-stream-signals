package io.bankstream.contracts;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.StreamReadFeature;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.MapperFeature;
import com.fasterxml.jackson.databind.json.JsonMapper;

public final class Json {
    private static final JsonMapper MAPPER = JsonMapper.builder()
            .enable(StreamReadFeature.STRICT_DUPLICATE_DETECTION)
            .enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS)
            .enable(DeserializationFeature.FAIL_ON_NULL_FOR_PRIMITIVES)
            .disable(MapperFeature.ALLOW_COERCION_OF_SCALARS)
            .build();

    private Json() {}

    public static <T> T read(String value, Class<T> target) {
        if (value == null) {
            throw new IllegalArgumentException("Missing JSON value");
        }
        try {
            T decoded = MAPPER.readValue(value, target);
            if (decoded == null) {
                throw new IllegalArgumentException("Missing JSON object");
            }
            return decoded;
        } catch (JsonProcessingException e) {
            // Jackson exceptions can contain fragments of a banking record.
            throw new IllegalArgumentException("Invalid JSON for " + target.getSimpleName());
        }
    }

    public static String write(Object value) {
        try {
            return MAPPER.writeValueAsString(value);
        } catch (JsonProcessingException e) {
            throw new IllegalArgumentException("Value cannot be encoded as JSON");
        }
    }
}
