package example.cqrs.command;

/** The command is not valid for the product's current state. */
public final class CommandRejectedException extends RuntimeException {
    public CommandRejectedException(String message) {
        super(message);
    }
}
