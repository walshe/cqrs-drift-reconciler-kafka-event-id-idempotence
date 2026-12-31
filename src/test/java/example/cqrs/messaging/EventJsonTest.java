package example.cqrs.messaging;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import example.cqrs.messaging.EventJson.MalformedEventException;
import java.nio.charset.StandardCharsets;
import java.util.UUID;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class EventJsonTest {

    private static final String VALID = """
            {"eventId":"7d444840-9dc0-11d1-b245-5ffdce74fad2",\
            "productId":"0b0e5c1a-52a5-4c0e-9d0b-1f6f6f0f7a11","delta":-3}""";
    private static final ProductEvent EVENT = new ProductEvent(
            UUID.fromString("7d444840-9dc0-11d1-b245-5ffdce74fad2"),
            UUID.fromString("0b0e5c1a-52a5-4c0e-9d0b-1f6f6f0f7a11"), -3);

    @Test
    void eventsSurviveARoundTrip() {
        assertEquals(VALID, new String(EventJson.write(EVENT), StandardCharsets.UTF_8));
        assertEquals(EVENT, read(VALID));
    }

    @Test
    void unknownFieldsAreIgnored() {
        assertEquals(EVENT, read(VALID.replace("{", "{\"addedLater\":1,")));
    }

    @ParameterizedTest
    @ValueSource(strings = {"", "not json", "null", "[]", "{}", "{\"productId\":"})
    void otherContentIsRejected(String json) {
        assertThrows(MalformedEventException.class, () -> read(json));
    }

    @ParameterizedTest
    @ValueSource(strings = {
            "\"delta\":-3|\"delta\":0",
            "\"delta\":-3|\"delta\":null",
            "\"delta\":-3|\"delta\":\"-3\"",
            "\"delta\":-3|\"delta\":1.5",
            "\"delta\":-3|\"delta\":3000000000",
            ",\"delta\":-3|",
            "7d444840-|x",
            "\"7d444840-9dc0-11d1-b245-5ffdce74fad2\"|null",
            "\"7d444840-9dc0-11d1-b245-5ffdce74fad2\"|7",
            "7d444840-9dc0-11d1-b245-5ffdce74fad2|",
            "0b0e5c1a-52a5-4c0e-9d0b-1f6f6f0f7a11|",
            "0b0e5c1a-52a5-4c0e-9d0b-1f6f6f0f7a11| ",
            "\"0b0e5c1a-52a5-4c0e-9d0b-1f6f6f0f7a11\"|null",
            "\"eventId\"|\"id\"",
            "\"productId\"|\"product\"",
            "}|}}"})
    void invalidFieldsAreRejected(String replacement) {
        String[] parts = replacement.split("\\|", 2);
        assertThrows(MalformedEventException.class, () -> read(VALID.replace(parts[0], parts[1])));
    }

    @Test
    void missingValueIsRejected() {
        assertThrows(MalformedEventException.class, () -> EventJson.read(null));
    }

    private static ProductEvent read(String json) {
        return EventJson.read(json.getBytes(StandardCharsets.UTF_8));
    }
}
