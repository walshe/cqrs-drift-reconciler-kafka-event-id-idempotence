package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.command.StockCommand.ReceiveStock;
import example.cqrs.command.StockCommand.ShipStock;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.OutboxEntry.Status;
import example.cqrs.messaging.OutboxRelay;
import example.cqrs.query.StockView;
import java.time.Clock;
import java.time.Duration;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;

class OutboxRelayTest {

    private final UUID id = UUID.randomUUID();
    private final UUID other = UUID.randomUUID();

    @Test
    void acknowledgedEventsCarryTheirIdAndAreMarkedPublished() {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            app.commands.handle(new ReceiveStock(id, 10));
            UUID eventId = app.writeStore.pendingEvents(1).getFirst().event().eventId();

            app.relay.runOnce();

            ConsumerRecord<byte[], byte[]> record = published(app).getFirst();
            assertEquals(id.toString(), TopicReader.text(record.key()));
            assertTrue(TopicReader.text(record.value()).contains("\"eventId\":\"" + eventId + "\""));
            assertEquals(Map.of(Status.PUBLISHED, 1L), ledger(app));

            app.relay.runOnce();
            assertEquals(1, published(app).size());
        }
    }

    @Test
    void eventsOfOneProductShareAPartition() {
        try (var app = new Application(TestInfrastructure.newSettings(), Clock.systemUTC())) {
            List<UUID> ids = List.of(id, other, UUID.randomUUID(), UUID.randomUUID());
            for (int movement = 0; movement < 5; movement++) {
                for (UUID product : ids) {
                    app.commands.handle(new ReceiveStock(product, 1));
                }
                app.relay.runOnce();
            }

            var byKey = published(app).stream().collect(Collectors.groupingBy(r -> TopicReader.text(r.key())));
            assertEquals(4, byKey.size());
            byKey.values().forEach(records -> {
                assertEquals(5, records.size());
                assertEquals(1, records.stream().map(ConsumerRecord::partition).distinct().count());
            });
        }
    }

    @Test
    void crashBeforeMarkingSendsTheSameEventIdAgain() throws Exception {
        Settings settings = TestInfrastructure.newSettings();
        try (var app = new Application(settings, Clock.systemUTC())) {
            app.commands.handle(new ReceiveStock(id, 10));
            var crashing = new WriteStore(app.writeDatabase) {
                @Override
                public void markEvent(long seq, Status status) {
                    throw new IllegalStateException("Simulated crash");
                }
            };
            try (var relay = new OutboxRelay(crashing, settings)) {
                assertThrows(IllegalStateException.class, relay::runOnce);
            }
            assertEquals(Map.of(Status.PENDING, 1L), ledger(app));

            app.relay.runOnce();
            var records = published(app);
            assertEquals(2, records.size());
            // Identical bytes, and so the same event id.
            assertEquals(TopicReader.text(records.get(0).value()), TopicReader.text(records.get(1).value()));
            assertEquals(Map.of(Status.PUBLISHED, 1L), ledger(app));

            app.startConsumer();
            Await.until("both copies are consumed", app.topics::consumerHasCaughtUp);
            assertEquals(List.of(new StockView(id, 10)), app.queries.all());
        }
    }

    /** All events are about the same size, so the topic's limit is set to fit one digit but not ten. */
    @Test
    void eventRejectedByTheBrokerFailsWithoutBlockingOthers() throws Exception {
        Settings settings = TestInfrastructure.newSettings();
        try (var admin = Admin.create(Map.of("bootstrap.servers", settings.bootstrapServers()))) {
            admin.createTopics(List.of(new NewTopic(settings.topic(), 1, (short) 1)
                    .configs(Map.of("max.message.bytes", String.valueOf(sizeInKafka(1) + 4))))).all().get();
        }
        try (var app = new Application(settings, Clock.systemUTC())) {
            app.commands.handle(new ReceiveStock(other, 1));
            app.commands.handle(new ReceiveStock(id, 2_000_000_000));
            app.commands.handle(new ShipStock(other, 1));

            Await.until("no events are pending", () -> {
                app.relay.runOnce();
                return app.writeStore.pendingEvents(1).isEmpty();
            });

            assertEquals(Map.of(Status.FAILED, 1L, Status.PUBLISHED, 2L), ledger(app));
            assertEquals(List.of(other.toString(), other.toString()),
                    published(app).stream().map(record -> TopicReader.text(record.key())).toList());
        }
    }

    /** The size of a batch holding one event: in Kafka's format, 61 bytes for the batch and 9 for the record. */
    private int sizeInKafka(int delta) {
        String json = "{\"eventId\":\"%s\",\"productId\":\"%s\",\"delta\":%d}".formatted(id, id, delta);
        return 61 + 9 + id.toString().length() + json.length();
    }

    @Test
    void eventsStayPendingDuringAKafkaOutageAndArePublishedAfterwards() throws Exception {
        try (var kafka = TestInfrastructure.newKafka()) {
            kafka.start();
            Settings settings = TestInfrastructure.newSettings(
                    TestInfrastructure.newDatabase(TestInfrastructure.WRITE_DB),
                    TestInfrastructure.newDatabase(TestInfrastructure.READ_DB),
                    kafka.getBootstrapServers(), Duration.ZERO, 100);
            try (var app = new Application(settings, Clock.systemUTC())) {
                app.startConsumer();
                app.commands.handle(new ReceiveStock(id, 10));
                app.relay.runOnce();
                assertEquals(Map.of(Status.PUBLISHED, 1L), ledger(app));

                // Paused rather than stopped, because a restarted container would get a different port.
                kafka.getDockerClient().pauseContainerCmd(kafka.getContainerId()).exec();
                try {
                    app.commands.handle(new ShipStock(id, 3));
                    for (int run = 0; run < 4; run++) {
                        app.relay.runOnce();
                        assertEquals(Map.of(Status.PUBLISHED, 1L, Status.PENDING, 1L), ledger(app));
                    }
                    app.commands.handle(new ReceiveStock(other, 5));
                } finally {
                    kafka.getDockerClient().unpauseContainerCmd(kafka.getContainerId()).exec();
                }

                Await.until("the events are published", () -> {
                    app.relay.runOnce();
                    return ledger(app).equals(Map.of(Status.PUBLISHED, 3L));
                });
                Await.until("the consumer has caught up", app.topics::consumerHasCaughtUp);
                // The paused broker may have accepted some sends that timed out here, and so hold repeats.
                assertEquals(7, app.queries.byProduct(id).orElseThrow().quantity());
                assertEquals(5, app.queries.byProduct(other).orElseThrow().quantity());
            }
        }
    }

    private static List<ConsumerRecord<byte[], byte[]>> published(Application app) {
        return TopicReader.readAll(app.settings, app.settings.topic());
    }

    private static Map<Status, Long> ledger(Application app) {
        return app.writeDatabase.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT status, count(*) FROM events GROUP BY status");
                 var rows = select.executeQuery()) {
                var counts = new EnumMap<Status, Long>(Status.class);
                while (rows.next()) {
                    counts.put(Status.valueOf(rows.getString(1)), rows.getLong(2));
                }
                return counts;
            }
        });
    }
}
