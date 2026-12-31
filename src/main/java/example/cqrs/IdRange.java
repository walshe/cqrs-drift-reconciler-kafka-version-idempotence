package example.cqrs;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Optional;
import java.util.UUID;

/** The ids after one id, up to and including another. A null bound means there is none. */
public record IdRange(UUID after, UUID upTo) {

    public static final IdRange ALL = new IdRange(null, null);

    /** PostgreSQL's order. {@link UUID#compareTo} differs, because it treats the two halves as signed. */
    public static final Comparator<UUID> ID_ORDER = Comparator.comparing(UUID::toString);

    /** Adds this range as the WHERE clause of a query on an {@code id} column. */
    public PreparedStatement prepare(Connection connection, String select, String suffix) throws SQLException {
        List<String> conditions = new ArrayList<>();
        List<UUID> bounds = new ArrayList<>();
        if (after != null) {
            conditions.add("id > ?");
            bounds.add(after);
        }
        if (upTo != null) {
            conditions.add("id <= ?");
            bounds.add(upTo);
        }
        String where = conditions.isEmpty() ? "" : " WHERE " + String.join(" AND ", conditions);
        PreparedStatement statement = connection.prepareStatement(select + where + " " + suffix);
        for (int i = 0; i < bounds.size(); i++) {
            statement.setObject(i + 1, bounds.get(i));
        }
        return statement;
    }

    public static Optional<UUID> nthIdAfter(Connection connection, String table, UUID after, int n)
            throws SQLException {
        try (var select = new IdRange(after, null).prepare(connection,
                "SELECT id FROM " + table, "ORDER BY id LIMIT 1 OFFSET " + (n - 1));
             var rows = select.executeQuery()) {
            return rows.next() ? Optional.of(rows.getObject("id", UUID.class)) : Optional.empty();
        }
    }
}
