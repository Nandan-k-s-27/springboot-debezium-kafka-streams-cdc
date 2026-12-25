package dev.ordercdc.topology;

import java.time.Duration;

/**
 * Time limits of the topology.
 *
 * @param dedupeWindow how long an event id is remembered. Measured in source commit time, so it
 *     must exceed how far back Debezium can rewind, not how long an outage lasts.
 * @param windowGrace how long after its end a window waits for stragglers
 * @param idleTimeout publishes a window that stopped changing when no newer event arrives to close
 *     it
 */
public record TopologySettings(Duration dedupeWindow, Duration windowGrace, Duration idleTimeout) {

  public TopologySettings {
    if (!dedupeWindow.isPositive()) {
      throw new IllegalArgumentException("dedupeWindow must be positive");
    }
    if (windowGrace.isNegative() || idleTimeout.isNegative()) {
      throw new IllegalArgumentException("windowGrace and idleTimeout must not be negative");
    }
  }
}
