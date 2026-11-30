package highfive.model;

import java.text.DecimalFormat;
import java.util.LinkedHashMap;
import java.util.logging.Logger;

import highfive.exceptions.InvalidHashFileException;
import highfive.model.HashFile.ComparisonResult;
import highfive.utils.Utl;

public class TableHashings {

  private static final Logger log = Logger.getLogger(TableHashings.class.getName());

  private String name;
  private LinkedHashMap<Long, CummulativeTableHash> hashes = new LinkedHashMap<>();
  private Long lastRowCount = null;

  public TableHashings(String name) {
    log.fine("init");
    this.name = name;
  }

  public void addHash(String hash, boolean nonDeterministic, boolean failed, long rowCount)
      throws InvalidHashFileException {
    if (this.hashes.containsKey(rowCount)) {
      throw new InvalidHashFileException("Row count " + rowCount + " already exists for table " + name);
    }
    if (this.lastRowCount != null && rowCount <= this.lastRowCount) {
      throw new InvalidHashFileException(
          "Row count " + rowCount + " is less than the last row count " + this.lastRowCount + " for table " + name);
    }
    this.hashes.put(rowCount, new CummulativeTableHash(hash, nonDeterministic, failed, rowCount));
    this.lastRowCount = rowCount;
  }

  private static final DecimalFormat DF = new DecimalFormat("#,##0");

  public void compareTo(TableHashings other, ComparisonResult r) {

    boolean tf = this.isFailed();
    boolean of = other.isFailed();
    if (tf || of) {
      String where = tf ? (of ? "the live and baseline tables" : "the baseline table") : "the live table";
      r.addError("Failed to compare hashes for the table '" + name + "' in the databases; failed to read and inspect "
          + where + ".");
      return;
    }

    boolean tn = this.isNonDeterministic();
    boolean on = other.isNonDeterministic();
    if (tn || on) {
      String where = tn ? (on ? "the live and baseline tables" : "the baseline table") : "the live table";
      r.addError("Failed to compare hashes for the table '" + name
          + "' in the databases; the hashing ordering is non-deterministic in " + where + ".");
      return;
    }

    long tc = this.getRowCount();
    long oc = other.getRowCount();
    if (tc != oc) {
      r.addError("Failed to compare hashes for the table '" + name + "'; the current table has " + DF.format(tc)
          + " row(s) while the baseline table has " + DF.format(oc) + " row(s).");
      return;
    }

    long previousRowCount = -1;
    for (Long rowCount : this.hashes.keySet()) {
      CummulativeTableHash h = this.hashes.get(rowCount);
      CummulativeTableHash o = other.hashes.get(rowCount);
      if (o == null) {
        r.addError("Hash for row " + DF.format(rowCount) + " of the table '" + name + "'"
            + " found in the live table, but not in the baseline table.");
        return;
      }

      if (Utl.distinct(h.getHash(), o.getHash())) {
        long startRow = previousRowCount < 0 ? 1 : previousRowCount + 1;
        r.addError("The hash values for '" + name + "' differ between rows " + startRow + " and " + rowCount
            + " when comparing the two data sources.");
        return;
      }

      previousRowCount = rowCount;
    }

    // All the hashes match, but we need to check if the other table has more hashes
    // than this one

    for (Long rowCount : other.hashes.keySet()) {
      if (!this.hashes.containsKey(rowCount)) {
        r.addError("Hash for row " + DF.format(rowCount) + " of the table '" + name + "'"
            + " found in the baseline table, but not in the live table.");
        return;
      }
    }

    // If we got here, then all the hashes match

    r.addMatched();

  }

  public boolean isFailed() {
    for (CummulativeTableHash h : this.hashes.values()) {
      if (h.isFailed()) {
        return true;
      }
    }
    return false;
  }

  public boolean isNonDeterministic() {
    for (CummulativeTableHash h : this.hashes.values()) {
      if (h.isNonDeterministic()) {
        return true;
      }
    }
    return false;
  }

  public long getRowCount() {
    long c = 0;
    for (CummulativeTableHash h : this.hashes.values()) {
      c = Math.max(c, h.getRowCount());
    }
    return c;
  }

  public String getName() {
    return name;
  }

  public LinkedHashMap<Long, CummulativeTableHash> getHashes() {
    return hashes;
  }

}
