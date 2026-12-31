package example.cqrs.messaging;

import java.util.UUID;

/** The complete state of a product at one version, so a newer event makes any older one redundant. */
public record ProductEvent(UUID productId, long version, String name, long priceCents,
                           int quantity, boolean deleted) {
}
