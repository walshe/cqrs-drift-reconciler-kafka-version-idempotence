package example.cqrs.command;

import java.util.UUID;

/** Another command changed the product first. The caller may reload and retry. */
public final class ConflictException extends RuntimeException {
    public ConflictException(UUID id) {
        super("Product " + id + " was changed concurrently");
    }
}
