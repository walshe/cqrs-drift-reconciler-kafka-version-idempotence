package example.cqrs.messaging;

/** Applies an event to the read side. Normally this is simply {@code projector::apply}. */
@FunctionalInterface
public interface EventHandler {
    void handle(ProductEvent event);
}
