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

    boolean matched = false;
    for (Long rowCount : this.hashes.keySet()) {
      matched = false;

      CummulativeTableHash h = this.hashes.get(rowCount);
      CummulativeTableHash o = other.hashes.get(rowCount);
      if (o == null) {
        r.addError("Cummulative hash for table '" + name + "', row " + DF.format(rowCount)
            + " found in the live table, but not in the baseline table.");
        return;
      }

      if (h.isFailed() || o.isFailed()) {
        String where = h.isFailed() ? (o.isFailed() ? "the live and baseline tables" : "the baseline table")
            : "the live table";
        r.addError("Failed to compare hashes for the table '" + name + "' in the databases; failed to read and inspect "
            + where + ".");
      } else if (h.isNonDeterministic() || o.isNonDeterministic()) {
        String where = h.isNonDeterministic()
            ? (o.isNonDeterministic() ? "the live and baseline tables" : "the baseline table")
            : "the live table";
        r.addError("Failed to compare hashes for the table '" + name
            + "' in the databases; the hashing ordering is non-deterministic in " + where + ".");
      } else if (h.getRowCount() != o.getRowCount()) {
        r.addError(
            "Failed to compare hashes for the table '" + name + "'; the current table has " + DF.format(h.getRowCount())
                + " row(s) while the baseline table has " + DF.format(o.getRowCount()) + " row(s).");
      } else if (Utl.distinct(h.getHash(), o.getHash())) {
        r.addError(
            "Different hash values found for table '" + name + "' (for row #" + rowCount + ") between the databases.");
      } else {
        matched = true;
      }

//      log.info(">>> TTT - Table '" + name + "' Row " + rowCount + " -- Matched: " + matched);

      if (!matched) {
        return;
      }

    }

//    log.info(">>> Table '" + name + "' comparison completed. Matched: " + matched + ", Errors: " + r.getErrors().size()
//        + ", Non-deterministic: " + r.isNonDeterministic());

    for (Long rowCount : other.hashes.keySet()) {
      if (!this.hashes.containsKey(rowCount)) {
        r.addError("Cummulative hash for table '" + name + "', row " + DF.format(rowCount)
            + " found in the baseline table, but not in the live table.");
        return;
      }
    }

    if (matched) {
      r.addMatched();
    }

  }

  public String getName() {
    return name;
  }

  public LinkedHashMap<Long, CummulativeTableHash> getHashes() {
    return hashes;
  }

}
