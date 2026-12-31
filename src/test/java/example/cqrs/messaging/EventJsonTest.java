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
            {"productId":"7d444840-9dc0-11d1-b245-5ffdce74fad2","version":2,"name":"Lamp",\
            "priceCents":1000,"quantity":5,"deleted":false}""";
    private static final ProductEvent EVENT = new ProductEvent(
            UUID.fromString("7d444840-9dc0-11d1-b245-5ffdce74fad2"), 2, "Lamp", 1000, 5, false);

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
            "\"version\":2|\"version\":0",
            "\"version\":2|\"version\":null",
            "\"version\":2|\"version\":\"2\"",
            "\"version\":2,|",
            "\"quantity\":5|\"quantity\":-5",
            "\"quantity\":5|\"quantity\":5.5",
            "\"priceCents\":1000|\"priceCents\":-1",
            "\"Lamp\"|null",
            "\"Lamp\"|\" \"",
            "\"Lamp\"|7",
            "7d444840-|x",
            ",\"deleted\":false|",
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
