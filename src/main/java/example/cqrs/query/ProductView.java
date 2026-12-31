package example.cqrs.query;

import java.util.UUID;

/** A row in the read store. The version and tombstone flag make safe projection and repair possible. */
public record ProductView(UUID id, String name, long priceCents, int quantity, long version, boolean deleted) {
}
