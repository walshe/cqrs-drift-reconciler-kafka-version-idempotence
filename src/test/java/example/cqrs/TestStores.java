package example.cqrs;

import example.cqrs.command.ProductCommand;
import example.cqrs.command.ProductCommandHandler;
import example.cqrs.command.WriteStore;
import example.cqrs.messaging.OutboxEntry;
import example.cqrs.messaging.OutboxEntry.Status;
import example.cqrs.messaging.ProductEvent;
import example.cqrs.query.ProductQueries;
import example.cqrs.query.Projector;
import example.cqrs.query.ReadStore;
import java.time.Clock;
import java.util.List;

/** Both stores without Kafka, so that tests can decide exactly which events arrive. */
public final class TestStores implements AutoCloseable {

    public final Database writeDatabase = Database.writeSide(
            TestInfrastructure.newDatabase(TestInfrastructure.WRITE_DB));
    public final Database readDatabase = Database.readSide(
            TestInfrastructure.newDatabase(TestInfrastructure.READ_DB));
    public final WriteStore writeStore = new WriteStore(writeDatabase);
    public final ReadStore readStore = new ReadStore(readDatabase);
    public final ProductCommandHandler commands;
    public final ProductQueries queries = new ProductQueries(readStore);
    public final Projector projector = new Projector(readStore);

    public TestStores(Clock clock) {
        commands = new ProductCommandHandler(writeStore, clock);
    }

    /** Handles the command and projects its event. */
    public void deliver(ProductCommand command) {
        commands.handle(command);
        takePending().forEach(projector::apply);
    }

    /** Handles the command and marks its event published, although it goes nowhere. */
    public void lose(ProductCommand command) {
        commands.handle(command);
        takePending();
    }

    public List<ProductEvent> pendingEvents() {
        return writeStore.pendingEvents(1000).stream().map(OutboxEntry::event).toList();
    }

    private List<ProductEvent> takePending() {
        List<OutboxEntry> entries = writeStore.pendingEvents(1000);
        entries.forEach(entry -> writeStore.markEvent(entry.seq(), Status.PUBLISHED));
        return entries.stream().map(OutboxEntry::event).toList();
    }

    @Override
    public void close() {
        writeDatabase.close();
        readDatabase.close();
    }
}
