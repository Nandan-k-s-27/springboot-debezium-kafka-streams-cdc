package dev.ordercdc.config;

import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import java.util.function.IntConsumer;
import org.apache.kafka.streams.KafkaStreams.State;
import org.apache.kafka.streams.errors.StreamsUncaughtExceptionHandler.StreamThreadExceptionResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.StreamsBuilderFactoryBean;
import org.springframework.kafka.config.StreamsBuilderFactoryBeanConfigurer;

/** What happens when Kafka Streams starts, stops or fails. */
@Configuration(proxyBeanMethods = false)
class StreamsLifecycleConfiguration {

  private static final Logger log = LoggerFactory.getLogger(StreamsLifecycleConfiguration.class);

  /**
   * Ends the process when Kafka Streams fails, so that the container is restarted. Kafka Streams
   * already retries what can be retried, and exactly-once makes a restart safe. A process that
   * stays up without processing is the worst outcome.
   */
  @Bean
  StreamsBuilderFactoryBeanConfigurer exitOnFailure(ConfigurableApplicationContext application) {
    return stopOnFailure(application, System::exit);
  }

  static StreamsBuilderFactoryBeanConfigurer stopOnFailure(
      ConfigurableApplicationContext application, IntConsumer exit) {
    return factory -> {
      factory.setStreamsUncaughtExceptionHandler(error -> {
        log.error("Stream thread failed, shutting down", error);
        return StreamThreadExceptionResponse.SHUTDOWN_CLIENT;
      });
      factory.setStateListener((state, previous) -> {
        log.info("Kafka Streams went from {} to {}", previous, state);
        if (state == State.ERROR) {
          // On its own thread, because closing the context waits for this one
          Thread.ofPlatform()
              .name("exit-on-failure")
              .start(() -> exit.accept(SpringApplication.exit(application, () -> 1)));
        }
      });
    };
  }

  @Bean
  Gauge streamsRunning(StreamsBuilderFactoryBean factory, MeterRegistry registry) {
    return Gauge.builder(
            "order.cdc.streams.running", factory, StreamsLifecycleConfiguration::isRunning)
        .description("1 while Kafka Streams is in state RUNNING")
        .register(registry);
  }

  private static double isRunning(StreamsBuilderFactoryBean factory) {
    var streams = factory.getKafkaStreams();
    return streams != null && streams.state() == State.RUNNING ? 1 : 0;
  }
}
