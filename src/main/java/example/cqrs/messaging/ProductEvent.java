package example.cqrs.messaging;

import java.util.UUID;

/**
 * One stock movement. It says what changed, not what the result is, so it must be counted exactly once.
 * The event id is what makes a repeat recognizable; it is created with the movement and never changes.
 */
public record ProductEvent(UUID eventId, UUID productId, int delta) {
}
