package dev.ordercdc.drill;

import dev.ordercdc.avro.SegmentTotal;
import dev.ordercdc.topology.Topics;
import java.io.IOException;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.kafka.common.serialization.Deserializer;

/** The check this project exists for: the published totals equal a SQL query on the source. */
public final class Totals {

  private static final Path QUERY = Path.of("db/segment-totals.sql");

  /** Orders and amount of one segment and window. */
  public record Total(long orderCount, BigDecimal amount) {}

  private Totals() {}

  /** Keyed like the topic: {@code segment@windowStart}. */
  public static Map<String, Total> inSource(Connection database) throws SQLException, IOException {
    Map<String, Total> totals = new TreeMap<>();
    try (Statement statement = database.createStatement();
        ResultSet row = statement.executeQuery(Files.readString(QUERY))) {
      while (row.next()) {
        totals.put(
            row.getString("segment") + "@" + row.getTimestamp("window_start").toInstant(),
            new Total(row.getLong("order_count"), row.getBigDecimal("total_amount")));
      }
    }
    return totals;
  }

  /** What a consumer of the topic ends up with, see {@link #latest}. */
  public static Map<String, Total> published(TopicReader reader, Deserializer<SegmentTotal> serde) {
    List<SegmentTotal> totals = new ArrayList<>();
    reader.readAll(Topics.SEGMENT_TOTALS, serde, record -> totals.add(record.value()));
    return latest(totals);
  }

  /**
   * The highest revision of each window, and the later record if two have the same one. A window
   * corrected to zero orders is left out, because the source has no row for it.
   */
  static Map<String, Total> latest(Iterable<SegmentTotal> totals) {
    Map<String, SegmentTotal> latest = new HashMap<>();
    for (SegmentTotal total : totals) {
      latest.merge(
          total.getSegment() + "@" + total.getWindowStart(),
          total,
          (stored, next) -> next.getRevision() >= stored.getRevision() ? next : stored);
    }
    // Only now, so that a lower revision after the zero cannot bring the window back
    latest.values().removeIf(total -> total.getOrderCount() == 0);
    Map<String, Total> result = new TreeMap<>();
    for (Map.Entry<String, SegmentTotal> window : latest.entrySet()) {
      SegmentTotal total = window.getValue();
      result.put(window.getKey(), new Total(total.getOrderCount(), total.getTotalAmount()));
    }
    return result;
  }
}
