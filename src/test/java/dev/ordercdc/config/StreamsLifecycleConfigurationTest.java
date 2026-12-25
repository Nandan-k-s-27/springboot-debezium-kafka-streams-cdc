package dev.ordercdc.config;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.streams.KafkaStreams.State;
import org.apache.kafka.streams.KafkaStreams.StateListener;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.support.GenericApplicationContext;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;

class StreamsLifecycleConfigurationTest {

  private final StreamsBuilderFactoryBean factory = mock(StreamsBuilderFactoryBean.class);
  private final GenericApplicationContext application = new GenericApplicationContext();
  private final CompletableFuture<Integer> exitCode = new CompletableFuture<>();

  @BeforeEach
  void configure() {
    application.refresh();
    StreamsLifecycleConfiguration.stopOnFailure(application, exitCode::complete).configure(factory);
  }

  @AfterEach
  void close() {
    application.close();
  }

  @Test
  void failedThreadStopsKafkaStreams() {
    var handler = ArgumentCaptor.forClass(StreamsUncaughtExceptionHandler.class);
    verify(factory).setStreamsUncaughtExceptionHandler(handler.capture());

    assertThat(handler.getValue().handle(new IllegalStateException("broken")))
        .isEqualTo(StreamThreadExceptionResponse.SHUTDOWN_CLIENT);
  }

  @Test
  void failedKafkaStreamsEndsTheProcessWithAnError() throws Exception {
    stateListener().onChange(State.ERROR, State.PENDING_ERROR);

    assertThat(exitCode.get(10, TimeUnit.SECONDS)).isEqualTo(1);
    assertThat(application.isActive()).isFalse();
  }

  @Test
  void otherStatesKeepTheProcessRunning() {
    stateListener().onChange(State.REBALANCING, State.CREATED);
    stateListener().onChange(State.RUNNING, State.REBALANCING);

    assertThat(exitCode).isNotDone();
    assertThat(application.isActive()).isTrue();
  }

  private StateListener stateListener() {
    var listener = ArgumentCaptor.forClass(StateListener.class);
    verify(factory).setStateListener(listener.capture());
    return listener.getValue();
  }
}
