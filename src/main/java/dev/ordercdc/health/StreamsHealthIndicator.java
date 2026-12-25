package dev.ordercdc.health;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KafkaStreams.State;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.HealthIndicator;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.stereotype.Component;

/** Ready only while records are being processed. Part of the readiness group, not of liveness. */
@Component
class StreamsHealthIndicator implements HealthIndicator {

  private final StreamsBuilderFactoryBean factory;

  StreamsHealthIndicator(StreamsBuilderFactoryBean factory) {
    this.factory = factory;
  }

  @Override
  public Health health() {
    KafkaStreams streams = factory.getKafkaStreams();
    State state = streams == null ? State.NOT_RUNNING : streams.state();
    Health.Builder health =
        switch (state) {
          case RUNNING -> Health.up();
          case CREATED, REBALANCING -> Health.outOfService(); // starting or restoring state
          default -> Health.down();
        };
    return health.withDetail("state", state.name()).build();
  }
}
