package example.cqrs;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.pool.HikariPool.PoolInitializationException;
import example.cqrs.Settings.DatabaseSettings;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTransientConnectionException;
import java.util.Set;

/** A connection pool for one PostgreSQL database. Every operation runs in its own transaction. */
public final class Database implements AutoCloseable {

    private static final String DUPLICATE_KEY = "23505";

    private final HikariDataSource dataSource;

    private Database(DatabaseSettings settings, String... schema) {
        var config = new HikariConfig();
        config.setJdbcUrl(settings.url());
        config.setUsername(settings.user());
        config.setPassword(settings.password());
        config.setMaximumPoolSize(5);
        config.setMinimumIdle(1);
        config.setConnectionTimeout(3_000);
        config.addDataSourceProperty("socketTimeout", "10"); // seconds; a dead server must not block us forever
        try {
            dataSource = new HikariDataSource(config);
        } catch (PoolInitializationException e) {
            throw new InfrastructureException("Cannot connect to " + settings.url(), e);
        }
        try {
            for (String statement : schema) {
                execute(statement);
            }
        } catch (RuntimeException e) {
            dataSource.close();
            throw e;
        }
    }

    public static Database writeSide(DatabaseSettings settings) {
        return new Database(settings, """
                CREATE TABLE IF NOT EXISTS products (
                    id          UUID PRIMARY KEY,
                    name        TEXT NOT NULL,
                    price_cents BIGINT NOT NULL,
                    quantity    INT NOT NULL,
                    version     BIGINT NOT NULL,
                    deleted     BOOLEAN NOT NULL,
                    updated_at  TIMESTAMPTZ NOT NULL
                )""", """
                CREATE TABLE IF NOT EXISTS outbox (
                    seq         BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
                    product_id  UUID NOT NULL,
                    version     BIGINT NOT NULL,
                    name        TEXT NOT NULL,
                    price_cents BIGINT NOT NULL,
                    quantity    INT NOT NULL,
                    deleted     BOOLEAN NOT NULL,
                    status      TEXT DEFAULT 'PENDING' NOT NULL,
                    UNIQUE (product_id, version)
                )""", """
                CREATE INDEX IF NOT EXISTS outbox_pending ON outbox (seq) WHERE status = 'PENDING'""");
    }

    public static Database readSide(DatabaseSettings settings) {
        return new Database(settings, """
                CREATE TABLE IF NOT EXISTS product_view (
                    id          UUID PRIMARY KEY,
                    name        TEXT NOT NULL,
                    price_cents BIGINT NOT NULL,
                    quantity    INT NOT NULL,
                    version     BIGINT NOT NULL,
                    deleted     BOOLEAN NOT NULL
                )""");
    }

    @FunctionalInterface
    public interface Work<T> {
        T run(Connection connection) throws SQLException;
    }

    /** Commits if the work returns normally; rolls back if it throws. */
    public <T> T inTransaction(Work<T> work) {
        try (Connection connection = dataSource.getConnection()) {
            connection.setAutoCommit(false);
            try {
                T result = work.run(connection);
                connection.commit();
                return result;
            } catch (SQLException | RuntimeException e) {
                try {
                    connection.rollback();
                } catch (SQLException rollbackFailure) {
                    e.addSuppressed(rollbackFailure); // the first error says what went wrong
                }
                throw e;
            }
        } catch (SQLException e) {
            throw new DatabaseException(e);
        }
    }

    public void execute(String sql) {
        inTransaction(connection -> {
            try (var statement = connection.createStatement()) {
                return statement.execute(sql);
            }
        });
    }

    public static boolean isDuplicateKey(SQLException e) {
        return DUPLICATE_KEY.equals(e.getSQLState());
    }

    @Override
    public void close() {
        dataSource.close();
    }

    public static final class DatabaseException extends RuntimeException {

        /** Shutting down, crashed, starting up, and too many connections. */
        private static final Set<String> UNAVAILABLE = Set.of("57P01", "57P02", "57P03", "53300");

        private final boolean unavailable;

        DatabaseException(SQLException cause) {
            super(cause.getMessage(), cause);
            String state = cause.getSQLState();
            // The pool reports that it has no usable connection with its own exception type.
            unavailable = cause instanceof SQLTransientConnectionException
                    || state != null && (state.startsWith("08") || UNAVAILABLE.contains(state));
        }

        /** True if the database could not be reached, as opposed to rejecting what it was asked to do. */
        public boolean isUnavailable() {
            return unavailable;
        }
    }
}
