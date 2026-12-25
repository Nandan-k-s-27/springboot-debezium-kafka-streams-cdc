package dev.ordercdc.topology;

/** The kind of change, from Debezium's one-letter code. */
public enum Operation {
  SNAPSHOT,
  CREATE,
  UPDATE,
  DELETE;

  public static Operation fromDebezium(String code) {
    return switch (code) {
      case "r" -> SNAPSHOT;
      case "c" -> CREATE;
      case "u" -> UPDATE;
      case "d" -> DELETE;
      default -> throw new IllegalArgumentException("unsupported Debezium operation: " + code);
    };
  }
}
