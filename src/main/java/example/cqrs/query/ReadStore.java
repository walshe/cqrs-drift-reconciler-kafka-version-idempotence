package example.cqrs.query;

import example.cqrs.Database;
import example.cqrs.IdRange;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/**
 * The eventually consistent store. Every write is a single guarded statement that returns whether
 * it took effect, so projection and repair can run at the same time.
 */
public class ReadStore {

    private final Database database;

    public ReadStore(Database database) {
        this.database = database;
    }

    public Optional<ProductView> find(UUID id) {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement("SELECT * FROM product_view WHERE id = ?")) {
                select.setObject(1, id);
                return toViews(select).stream().findFirst();
            }
        });
    }

    /** All rows, including tombstones. */
    public List<ProductView> findAll() {
        return findRange(IdRange.ALL);
    }

    public List<ProductView> findLive() {
        return database.inTransaction(connection -> {
            try (var select = connection.prepareStatement(
                    "SELECT * FROM product_view WHERE NOT deleted ORDER BY name, id")) {
                return toViews(select);
            }
        });
    }

    /** Rows in the range, including tombstones. */
    public List<ProductView> findRange(IdRange range) {
        return database.inTransaction(connection -> {
            try (var select = range.prepare(connection, "SELECT * FROM product_view", "ORDER BY id")) {
                return toViews(select);
            }
        });
    }

    /** The {@code n}-th id after the given one, or after the start if null. */
    public Optional<UUID> nthIdAfter(UUID after, int n) {
        return database.inTransaction(connection -> IdRange.nthIdAfter(connection, "product_view", after, n));
    }

    /**
     * Projection: inserts the row, or replaces an older one. PostgreSQL checks the version while holding
     * the row lock, so concurrent writers cannot move a row backwards.
     */
    public boolean upsertIfNewer(ProductView view) {
        return write(view, """
                INSERT INTO product_view (name, price_cents, quantity, version, deleted, id)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO UPDATE
                SET name = excluded.name, price_cents = excluded.price_cents, quantity = excluded.quantity,
                    version = excluded.version, deleted = excluded.deleted
                WHERE product_view.version < excluded.version""");
    }

    /** Repair of a missing row: does nothing if the row has appeared since. */
    public boolean insertIfAbsent(ProductView view) {
        return write(view, """
                INSERT INTO product_view (name, price_cents, quantity, version, deleted, id)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT (id) DO NOTHING""");
    }

    /** Repair of an existing row: replaces it only if it is still at the version that was observed. */
    public boolean replaceIfAtVersion(ProductView view, long observedVersion) {
        return write(view, """
                UPDATE product_view SET name = ?, price_cents = ?, quantity = ?, version = ?, deleted = ?
                WHERE id = ? AND version = ?""", observedVersion);
    }

    /** Repair of a row that should not exist. */
    public boolean deleteIfAtVersion(UUID id, long observedVersion) {
        return database.inTransaction(connection -> {
            try (var delete = connection.prepareStatement("DELETE FROM product_view WHERE id = ? AND version = ?")) {
                delete.setObject(1, id);
                delete.setLong(2, observedVersion);
                return delete.executeUpdate() == 1;
            }
        });
    }

    /** Binds the view's columns in the order used above, then any further parameters. */
    private boolean write(ProductView view, String sql, Object... more) {
        return database.inTransaction(connection -> {
            try (var statement = connection.prepareStatement(sql)) {
                statement.setString(1, view.name());
                statement.setLong(2, view.priceCents());
                statement.setInt(3, view.quantity());
                statement.setLong(4, view.version());
                statement.setBoolean(5, view.deleted());
                statement.setObject(6, view.id());
                for (int i = 0; i < more.length; i++) {
                    statement.setObject(7 + i, more[i]);
                }
                return statement.executeUpdate() == 1;
            }
        });
    }

    private static List<ProductView> toViews(PreparedStatement select) throws SQLException {
        try (var rows = select.executeQuery()) {
            List<ProductView> views = new ArrayList<>();
            while (rows.next()) {
                views.add(new ProductView(rows.getObject("id", UUID.class), rows.getString("name"),
                        rows.getLong("price_cents"), rows.getInt("quantity"),
                        rows.getLong("version"), rows.getBoolean("deleted")));
            }
            return views;
        }
    }
}
