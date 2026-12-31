package example.cqrs.command;

import java.util.Objects;
import java.util.UUID;

/** Requests to change the write side. Invalid values are rejected on construction. */
public sealed interface ProductCommand {

    UUID id();

    record CreateProduct(UUID id, String name, long priceCents, int quantity) implements ProductCommand {
        public CreateProduct {
            validate(id, name, priceCents, quantity);
        }
    }

    record UpdateProduct(UUID id, String name, long priceCents, int quantity) implements ProductCommand {
        public UpdateProduct {
            validate(id, name, priceCents, quantity);
        }
    }

    record DeleteProduct(UUID id) implements ProductCommand {
        public DeleteProduct {
            Objects.requireNonNull(id, "id");
        }
    }

    private static void validate(UUID id, String name, long priceCents, int quantity) {
        Objects.requireNonNull(id, "id");
        if (name == null || name.isBlank()) {
            throw new IllegalArgumentException("name must not be blank");
        }
        if (priceCents < 0) {
            throw new IllegalArgumentException("price must not be negative");
        }
        if (quantity < 0) {
            throw new IllegalArgumentException("quantity must not be negative");
        }
    }
}
