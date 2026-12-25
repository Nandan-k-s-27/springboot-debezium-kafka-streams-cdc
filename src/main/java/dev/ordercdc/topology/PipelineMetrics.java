package dev.ordercdc.topology;

import dev.ordercdc.avro.EnrichedOrder;

/** What the topology reports about itself. Keeps the metrics library out of this package. */
public interface PipelineMetrics {

  PipelineMetrics NONE =
      new PipelineMetrics() {
        @Override
        public void duplicateDropped() {}

        @Override
        public void orderEnriched(EnrichedOrder order) {}

        @Override
        public void totalPublished(int revision) {}
      };

  void duplicateDropped();

  void orderEnriched(EnrichedOrder order);

  void totalPublished(int revision);
}
