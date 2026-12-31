package example.cqrs;

/** A database or Kafka could not be reached at startup. */
public final class InfrastructureException extends RuntimeException {
    public InfrastructureException(String message, Throwable cause) {
        super(message, cause);
    }
}
