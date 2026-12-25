package dev.ordercdc.config;

import dev.ordercdc.serde.AvroSerdes;
import dev.ordercdc.topology.OrderEnrichmentTopology;
import dev.ordercdc.topology.PipelineMetrics;
import dev.ordercdc.topology.TopologySettings;
import org.apache.kafka.streams.StreamsBuilder;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafkaStreams;

@Configuration(proxyBeanMethods = false)
@EnableKafkaStreams
class TopologyConfiguration {

  @Autowired
  void buildTopology(StreamsBuilder builder, AppProperties app, PipelineMetrics metrics) {
    OrderEnrichmentTopology.build(
        builder,
        AvroSerdes.create(app.registryConfig()),
        new TopologySettings(app.dedupeWindow(), app.windowGrace(), app.idleTimeout()),
        metrics);
  }
}
