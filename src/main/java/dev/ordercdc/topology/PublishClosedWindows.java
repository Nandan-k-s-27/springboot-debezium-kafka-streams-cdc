package dev.ordercdc.topology;

import dev.ordercdc.avro.SegmentTotal;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.TimestampedKeyValueStore;
import org.apache.kafka.streams.state.ValueAndTimestamp;

/**
 * Publishes one total per window once the window has closed, and a numbered correction if a closed
 * window changes later.
 *
 * <p>This replaces {@code suppress(untilWindowCloses)}, which loses data in two ways that matter
 * here. It discards events that arrive after the window closed, and catching up after an outage
 * makes many events late. It also holds the last window of a quiet segment until another event
 * arrives, which may be never. See docs/adr/0004.
 */
final class PublishClosedWindows implements Processor<String, SegmentTotal, String, SegmentTotal> {

  /** Totals that differ from what was published, with the wall-clock time they last changed. */
  static final String PENDING_STORE = "unpublished-totals";

  static final String PUBLISHED_STORE = "published-totals";
  static final Duration CHECK_INTERVAL = Duration.ofSeconds(5);

  private final long graceMs;
  private final long idleTimeoutMs;
  private final PipelineMetrics metrics;
  private ProcessorContext<String, SegmentTotal> context;
  private TimestampedKeyValueStore<String, SegmentTotal> pending;
  private KeyValueStore<String, SegmentTotal> published;

  PublishClosedWindows(TopologySettings settings, PipelineMetrics metrics) {
    this.graceMs = settings.windowGrace().toMillis();
    this.idleTimeoutMs = settings.idleTimeout().toMillis();
    this.metrics = metrics;
  }

  @Override
  public void init(ProcessorContext<String, SegmentTotal> context) {
    this.context = context;
    this.pending = context.getStateStore(PENDING_STORE);
    this.published = context.getStateStore(PUBLISHED_STORE);
    context.schedule(CHECK_INTERVAL, PunctuationType.WALL_CLOCK_TIME, this::publishClosed);
  }

  @Override
  public void process(Record<String, SegmentTotal> record) {
    String key = record.key();
    SegmentTotal total = record.value();
    SegmentTotal lastPublished = published.get(key);
    boolean nothingToSay =
        lastPublished == null ? total.getOrderCount() == 0 : sameFigures(total, lastPublished);
    if (nothingToSay) {
      pending.delete(key);
      return;
    }
    ValueAndTimestamp<SegmentTotal> waiting = pending.get(key);
    if (waiting == null || !sameFigures(total, waiting.value())) {
      pending.put(key, ValueAndTimestamp.make(total, context.currentSystemTimeMs()));
    }
  }

  private void publishClosed(long now) {
    for (KeyValue<String, SegmentTotal> window : closedWindows(now)) {
      SegmentTotal previous = published.get(window.key);
      int revision = previous == null ? 1 : previous.getRevision() + 1;
      SegmentTotal total = SegmentTotal.newBuilder(window.value).setRevision(revision).build();
      published.put(window.key, total);
      pending.delete(window.key);
      context.forward(new Record<>(window.key, total, now));
      metrics.totalPublished(revision);
    }
  }

  private List<KeyValue<String, SegmentTotal>> closedWindows(long now) {
    List<KeyValue<String, SegmentTotal>> closed = new ArrayList<>();
    try (KeyValueIterator<String, ValueAndTimestamp<SegmentTotal>> all = pending.all()) {
      while (all.hasNext()) {
        KeyValue<String, ValueAndTimestamp<SegmentTotal>> entry = all.next();
        SegmentTotal total = entry.value.value();
        long closesAt = total.getWindowEnd().toEpochMilli() + graceMs;
        boolean passedInEventTime = context.currentStreamTimeMs() >= closesAt;
        boolean idle =
            now >= closesAt + idleTimeoutMs && now - entry.value.timestamp() >= idleTimeoutMs;
        if (passedInEventTime || idle) {
          closed.add(KeyValue.pair(entry.key, total));
        }
      }
    }
    return closed;
  }

  private static boolean sameFigures(SegmentTotal a, SegmentTotal b) {
    return a.getOrderCount() == b.getOrderCount()
        && a.getTotalAmount().compareTo(b.getTotalAmount()) == 0;
  }
}
