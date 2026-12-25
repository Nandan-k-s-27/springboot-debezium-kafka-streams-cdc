package dev.ordercdc.topology;

import java.util.Map;
import org.apache.kafka.streams.state.RocksDBConfigSetter;
import org.rocksdb.BlockBasedTableConfig;
import org.rocksdb.Cache;
import org.rocksdb.LRUCache;
import org.rocksdb.Options;
import org.rocksdb.RocksDB;
import org.rocksdb.WriteBufferManager;

/**
 * Makes all state stores share one block of memory.
 *
 * <p>By default every store of every partition has its own 50 MB cache and write buffers. That
 * memory is outside the Java heap, so the container would be killed without a Java error.
 */
public class BoundedRocksDbConfig implements RocksDBConfigSetter {

  private static final long TOTAL_BYTES = 96L * 1024 * 1024;
  private static final long WRITE_BUFFER_BYTES = 48L * 1024 * 1024;

  static {
    // The fields below call native code before the first store would load the library
    RocksDB.loadLibrary();
  }

  // Shared by all stores of the process, therefore never closed by a single store
  private static final Cache CACHE = new LRUCache(TOTAL_BYTES);
  private static final WriteBufferManager WRITE_BUFFERS =
      new WriteBufferManager(WRITE_BUFFER_BYTES, CACHE);

  @Override
  public void setConfig(String storeName, Options options, Map<String, Object> configs) {
    BlockBasedTableConfig table = (BlockBasedTableConfig) options.tableFormatConfig();
    table.setBlockCache(CACHE);
    table.setCacheIndexAndFilterBlocks(true);
    options.setTableFormatConfig(table);
    options.setWriteBufferManager(WRITE_BUFFERS);
    options.setWriteBufferSize(4L * 1024 * 1024);
  }

  @Override
  public void close(String storeName, Options options) {}
}
