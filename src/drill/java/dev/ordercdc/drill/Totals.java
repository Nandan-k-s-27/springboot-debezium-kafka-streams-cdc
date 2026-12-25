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

  /** The latest revision of each window. A window corrected to zero orders counts as absent. */
  public static Map<String, Total> published(TopicReader reader, Deserializer<SegmentTotal> serde) {
    Map<String, Total> totals = new TreeMap<>();
    reader.readAll(
        Topics.SEGMENT_TOTALS,
        serde,
        record -> {
          SegmentTotal total = record.value();
          if (total.getOrderCount() == 0) {
            totals.remove(record.key());
          } else {
            totals.put(record.key(), new Total(total.getOrderCount(), total.getTotalAmount()));
          }
        });
    return totals;
  }
}
