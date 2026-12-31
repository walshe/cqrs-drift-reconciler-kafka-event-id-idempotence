package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.Settings.DatabaseSettings;
import example.cqrs.query.ReadStore;
import java.io.ByteArrayOutputStream;
import java.io.PrintStream;
import java.time.Clock;
import java.time.Duration;
import java.util.UUID;
import org.junit.jupiter.api.Test;

class DemoTest {

    /** Port 1 is reserved and never in use, so connections are refused at once. */
    private static final DatabaseSettings NO_DATABASE =
            new DatabaseSettings("jdbc:postgresql://127.0.0.1:1/none", "nobody", "nothing");
    private static final String NO_KAFKA = "127.0.0.1:1";

    private final Settings settings = TestInfrastructure.newSettings(Duration.ofMillis(300), 100);
    private final ByteArrayOutputStream output = new ByteArrayOutputStream();
    private final PrintStream out = new PrintStream(output, true);

    @Test
    void demoShowsEveryFailureAndCanBeRepeated() throws Exception {
        for (int run = 1; run <= 2; run++) {
            output.reset();
            assertEquals(0, Main.run(settings, out), output::toString);

            assertPrinted("Moved the consumer back to the start of the topic (" + (6 * run - 3) + " records)");
            assertPrinted("Keyboard MISSED_EVENT, +5 was not processed -> REPAIRED");
            assertPrinted("Mouse MISSED_EVENT, -5 was not processed -> REPAIRED");
            assertPrinted("Keyboard MISSED_EVENT, -2 was not processed -> REPAIRED");
            assertPrinted("Keyboard WRONG_TOTAL, total is 999, events add up to 10 -> REPAIRED");
            assertPrinted("OK: the stores match (" + 6 * run + " events compared");
        }
    }

    @Test
    void demoFailsIfTheStoresStillDiffer() throws Exception {
        try (var app = new Application(settings, Clock.systemUTC(), database -> new ReadStore(database) {
            @Override
            public boolean rebuildTotal(UUID productId) {
                return false; // wrong totals can never be repaired
            }
        })) {
            assertEquals(1, new Demo(app, out, Duration.ofSeconds(10)).run());
        }
        assertPrinted("Keyboard WRONG_TOTAL, total is 999, events add up to 10 -> DETECTED");
        assertPrinted("FAILED: the stores still differ.");
    }

    @Test
    void missingDatabaseIsExplained() throws Exception {
        assertEquals(2, Main.run(with(settings.writeDatabase(), NO_DATABASE, settings.bootstrapServers()), out));
        assertPrinted("Cannot connect to " + NO_DATABASE.url());
        assertPrinted("docker compose up -d --wait");
    }

    @Test
    void missingKafkaIsExplained() throws Exception {
        assertEquals(2, Main.run(with(settings.writeDatabase(), settings.readDatabase(), NO_KAFKA), out));
        assertPrinted("Cannot connect to Kafka at " + NO_KAFKA);
        assertPrinted("docker compose up -d --wait");
    }

    private Settings with(DatabaseSettings write, DatabaseSettings read, String bootstrapServers) {
        return TestInfrastructure.newSettings(write, read, bootstrapServers, Duration.ZERO, 100);
    }

    private void assertPrinted(String text) {
        assertTrue(output.toString().contains(text), () -> "Expected \"" + text + "\" in:\n" + output);
    }
}
