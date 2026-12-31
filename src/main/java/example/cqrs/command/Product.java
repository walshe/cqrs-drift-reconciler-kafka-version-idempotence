package example.cqrs.command;

import java.time.Instant;
import java.util.UUID;

/** Current write-side state. A deleted product stays as a tombstone with its own version. */
public record Product(UUID id, String name, long priceCents, int quantity,
                      long version, boolean deleted, Instant updatedAt) {
}
