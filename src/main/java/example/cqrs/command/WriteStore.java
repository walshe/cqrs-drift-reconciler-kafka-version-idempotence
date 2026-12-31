package example.cqrs.command;

import example.cqrs.Database;
import example.cqrs.IdRange;
import example.cqrs.messaging.OutboxEntry;
import example.cqrs.messaging.ProductEvent;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The source of truth: products, plus the outbox of events describing their changes. */
public class WriteStore {

    private final Database database;

    public WriteStore(Database database) {
        this.database = database;
    }

    /** Stores a new product and its event in one transaction. */
    public void insert(Product product) {
        database.inTransaction(connection -> {
            try (var insert = connection.prepareStatement("""
                    INSERT INTO products (id, name, price_cents, quantity, version, deleted, updated_at)
                    VALUES (?, ?, ?, ?, ?, ?, ?)""")) {
                insert.setObject(1, product.id());
                insert.setString(2, product.name());
                insert.setLong(3, product.priceCents());
                insert.setInt(4, product.quantity());
                insert.setLong(5, product.version());
                insert.setBoolean(6, product.deleted());
                insert.setObject(7, toTimestamp(product.updatedAt()));
                insert.executeUpdate();
            } catch (SQLException e) {
                if (Database.isDuplicateKey(e)) {
                    // Tombstones keep their id, so ids of deleted products are caught here too.
                    throw new CommandRejectedException("Product id " + product.id() + " has already been used");
                }
                throw e;
            }
            appendToOutbox(connection, product);
            return null;
        });
    }

    /** Stores the next version and its event in one transaction, unless someone else got there first. */
    public void update(Product next) {
        database.inTransaction(connection -> {
            try (var update = connection.prepareStatement("""
                    UPDATE products
                    SET name = ?, price_cents = ?, quantity = ?, version = ?, deleted = ?, updated_at = ?
                    WHERE id = ? AND version = ?""")) {
                update.setString(1, next.name());
                update.setLong(2, next.priceCents());
                update.setInt(3, next.quantity());
                update.setLong(4, next.version());
                update.setBoolean(5, next.deleted());
                update.setObject(6, toTimestamp(next.updatedAt()));
                update.setObject(7, next.id());
                update.setLong(8, next.version() - 1);
                if (update.executeUpdate() == 0) {
                    throw new ConflictException(next.id());
                }
            }
            appendToOutbox(connection, next);
            return null;
        });
    }

    private static void appendToOutbox(Connection connection, Product product) throws SQLException {
        try (var insert = connection.prepareStatement("""
                INSERT INTO outbox (product_id, version, name, price_cents, quantity, deleted)
                VALUES (?, ?, ?, ?, ?, ?)""")) {
            insert.setObject(1, product.id());
            insert.setLong(2, product.version());
            insert.setString(3, product.name());
            insert.setLong(4, product.priceCents());
            insert.setInt(5, product.quantity());
            insert.setBoolean(6, product.deleted());
            insert.executeUpdate();
        }
    }

    public Optional<Product> find(UUID id) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM products WHERE id = ?")) {
                select.setObject(1, id);
                try (var rows = select.executeQuery()) {
                    return rows.next() ? Optional.of(toProduct(rows)) : Optional.empty();
                }
            }
        });
    }

    /** All products, including tombstones. */
    public List<Product> findAll() {
        return findRange(IdRange.ALL);
    }

    /** Products in the range, including tombstones. */
    public List<Product> findRange(IdRange range) {
        return database.inTransaction(connection -> {
            try (var select = range.prepare(connection, "SELECT * FROM products", "ORDER BY id");
                 var rows = select.executeQuery()) {
                List<Product> products = new ArrayList<>();
                while (rows.next()) {
                    products.add(toProduct(rows));
                }
                return products;
            }
        });
    }

    /** The {@code n}-th id after the given one, or after the start if null. */
    public Optional<UUID> nthIdAfter(UUID after, int n) {
        return database.inTransaction(connection -> IdRange.nthIdAfter(connection, "products", after, n));
    }

    /**
     * The oldest events still to be published. Selecting by status, not by position, also finds an
     * event whose transaction committed after that of a later one.
     */
    public List<OutboxEntry> pendingEvents(int limit) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement(
                    "SELECT * FROM outbox WHERE status = 'PENDING' ORDER BY seq LIMIT ?")) {
                select.setInt(1, limit);
                try (var rows = select.executeQuery()) {
                    List<OutboxEntry> entries = new ArrayList<>();
                    while (rows.next()) {
                        entries.add(new OutboxEntry(rows.getLong("seq"), toEvent(rows)));
                    }
                    return entries;
                }
            }
        });
    }

    public void markEvent(long seq, OutboxEntry.Status status) {
        database.inTransaction(connection -> {
            try (var update = connection.prepareStatement("UPDATE outbox SET status = ? WHERE seq = ?")) {
                update.setString(1, status.name());
                update.setLong(2, seq);
                return update.executeUpdate();
            }
        });
    }

    /** PostgreSQL keeps microseconds and would round finer values, possibly into the future. */
    private static OffsetDateTime toTimestamp(Instant instant) {
        return instant.truncatedTo(ChronoUnit.MICROS).atOffset(ZoneOffset.UTC);
    }

    private static Product toProduct(ResultSet row) throws SQLException {
        return new Product(row.getObject("id", UUID.class), row.getString("name"), row.getLong("price_cents"),
                row.getInt("quantity"), row.getLong("version"), row.getBoolean("deleted"),
                row.getObject("updated_at", OffsetDateTime.class).toInstant());
    }

    private static ProductEvent toEvent(ResultSet row) throws SQLException {
        return new ProductEvent(row.getObject("product_id", UUID.class), row.getLong("version"),
                row.getString("name"), row.getLong("price_cents"), row.getInt("quantity"),
                row.getBoolean("deleted"));
    }
}
