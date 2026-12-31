package example.cqrs;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import example.cqrs.Database.DatabaseException;
import example.cqrs.messaging.Topics;
import org.junit.jupiter.api.Test;

class InfrastructureTest {

    private final Settings settings = TestInfrastructure.newSettings();

    @Test
    void theTwoStoresAreSeparateDatabases() {
        try (var write = Database.writeSide(settings.writeDatabase());
             var read = Database.readSide(settings.readDatabase())) {
            write.execute("SELECT * FROM products");
            write.execute("SELECT * FROM outbox");
            read.execute("SELECT * FROM product_view");

            assertThrows(DatabaseException.class, () -> write.execute("SELECT * FROM product_view"));
            assertThrows(DatabaseException.class, () -> read.execute("SELECT * FROM products"));
        }
    }

    @Test
    void schemaAndTopicsCanBeCreatedAgain() {
        try (var topics = new Topics(settings)) {
            for (int i = 0; i < 2; i++) {
                Database.writeSide(settings.writeDatabase()).close();
                Database.readSide(settings.readDatabase()).close();
                topics.createMissing();
            }
            assertEquals(0, topics.deadLetterCount());
            assertTrue(topics.consumerHasCaughtUp());
        }
    }
}
