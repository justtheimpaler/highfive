package highfive.model;

import java.util.HashMap;
import java.util.Map;

import highfive.exceptions.InvalidConfigurationException;

public class HashingSlice {

  private static final long DEFAULT_SLICE = 5_000;

  private long commonSlice;
  private Map<String, Long> tableSlices = new HashMap<>();

  private HashingSlice(long commonSlice, Map<String, Long> tableSlices) {
    this.commonSlice = commonSlice;
    this.tableSlices = tableSlices;
  }

  private static final String SLICE_FORMAT = "[common-slice,]<table>:<slice>,<table>:<slice>,...";
  private static final String ENTRY_FORMAT = "<table>:<slice>";

  /**
   * Parses an optional common slice followed by table-specific slices, for
   * example {@code 1000,table1:5000,table2:10000}. A null or blank string selects
   * the default slice. Later entries replace earlier entries for the same table.
   * 
   * @throws InvalidConfigurationException
   *
   * @throws IllegalArgumentException      if an entry is malformed or a slice is
   *                                       not positive
   */
  public static HashingSlice parse(String sliceString) throws InvalidConfigurationException {
    long commonSlice = DEFAULT_SLICE;
    Map<String, Long> tableSlices = new HashMap<>();
    if (sliceString == null || sliceString.trim().isEmpty()) {
      return new HashingSlice(commonSlice, tableSlices);
    }

    String[] entries = sliceString.split(",", -1);
    for (int i = 0; i < entries.length; i++) {
      String entry = entries[i].trim();
      int colon = entry.indexOf(':');
      if (i == 0 && colon < 0) {
        commonSlice = parsePositiveSlice(entry);
      } else {
        if (colon <= 0 || colon != entry.lastIndexOf(':')) {
          throw new InvalidConfigurationException(
              "the entry #" + i + " must take the : " + ENTRY_FORMAT + " but found: '" + entry + "'");
        }
        String tableName = entry.substring(0, colon).trim();
        if (tableName.isEmpty()) {
          throw new InvalidConfigurationException("the table name of entry #" + i
              + " must not be empty; this property should take the form: " + SLICE_FORMAT);
        }
        tableSlices.put(tableName, parsePositiveSlice(entry.substring(colon + 1).trim()));
      }
    }
    return new HashingSlice(commonSlice, tableSlices);
  }

  private static long parsePositiveSlice(String value) throws InvalidConfigurationException {
    try {
      long slice = Long.parseLong(value);
      if (slice > 0) {
        return slice;
      }
    } catch (NumberFormatException e) {
      // Report malformed and out-of-range values consistently with nonpositive
      // values.
    }
    throw new InvalidConfigurationException("the slice value must be a number greater than zero, but found: '" + value
        + "'; this property should take the form: " + SLICE_FORMAT);
  }

  public long getSliceSizeForTable(String tableName) {
    Long slice = this.tableSlices.get(tableName);
    return slice != null ? slice : this.commonSlice;
  }

}
