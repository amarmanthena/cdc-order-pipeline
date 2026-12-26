package io.github.amarmanthena.cdc.serde;

import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.PropertyNamingStrategies;
import org.springframework.kafka.support.serializer.JsonSerde;

/** JSON serdes that read Debezium's snake_case column names and ignore Spring type headers. */
public final class JsonSerdes {

    public static final ObjectMapper MAPPER = new ObjectMapper()
            .setPropertyNamingStrategy(PropertyNamingStrategies.SNAKE_CASE)
            .configure(DeserializationFeature.FAIL_ON_UNKNOWN_PROPERTIES, false);

    private JsonSerdes() {
    }

    public static <T> JsonSerde<T> of(Class<T> type) {
        return new JsonSerde<>(type, MAPPER).noTypeInfo().ignoreTypeHeaders();
    }
}
