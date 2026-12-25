package dev.ordercdc.health;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import org.apache.kafka.streams.KafkaStreams;
import org.apache.kafka.streams.KafkaStreams.State;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.boot.health.contributor.Health;
import org.springframework.boot.health.contributor.Status;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;

class StreamsHealthIndicatorTest {

  private final StreamsBuilderFactoryBean factory = mock(StreamsBuilderFactoryBean.class);
  private final StreamsHealthIndicator indicator = new StreamsHealthIndicator(factory);

  @ParameterizedTest
  @CsvSource({
    "CREATED, OUT_OF_SERVICE",
    "REBALANCING, OUT_OF_SERVICE",
    "RUNNING, UP",
    "PENDING_SHUTDOWN, DOWN",
    "NOT_RUNNING, DOWN",
    "PENDING_ERROR, DOWN",
    "ERROR, DOWN",
  })
  void statusFollowsTheState(State state, String status) {
    KafkaStreams streams = mock(KafkaStreams.class);
    when(streams.state()).thenReturn(state);
    when(factory.getKafkaStreams()).thenReturn(streams);

    Health health = indicator.health();

    assertThat(health.getStatus().getCode()).isEqualTo(status);
    assertThat(health.getDetails()).containsEntry("state", state.name());
  }

  @Test
  void isDownBeforeKafkaStreamsExists() {
    when(factory.getKafkaStreams()).thenReturn(null);

    assertThat(indicator.health().getStatus()).isEqualTo(Status.DOWN);
  }
}
