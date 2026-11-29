package highfive.model;

import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.File;
import java.io.FileNotFoundException;
import java.io.FileReader;
import java.io.FileWriter;
import java.io.IOException;
import java.io.Writer;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import highfive.exceptions.InvalidHashFileException;

public class HashFile {

  private static final Logger log = Logger.getLogger(HashFile.class.getName());

  private Map<String, TableHashings> map = new LinkedHashMap<>();
  private TableHashings current = null;

  public void add(String hash, boolean nonDeterministic, boolean failed, long rowCount, String table)
      throws InvalidHashFileException {
    log.fine("Adding table");

    if (table == null || table.isEmpty()) {
      throw new InvalidHashFileException("The table name is empty.");
    }

    if (this.current == null || !this.current.getName().equals(table)) {
      if (this.map.containsKey(table)) {
        throw new InvalidHashFileException(
            "The table " + table + " is found scaterred multiple times in the hash file; "
                + "all hashes of a table should be placed contiguous in ascending order.");
      }
      this.current = new TableHashings(table);
      this.map.put(table, this.current);
    }

    this.current.addHash(hash, nonDeterministic, failed, rowCount);

  }

  public void saveTo(final String file) throws IOException {
    try (Writer w = new BufferedWriter(new FileWriter(new File(file)))) {
      for (String table : this.map.keySet()) {
        TableHashings h = this.map.get(table);
        for (CummulativeTableHash c : h.getHashes().values()) {
          w.write(c.getHash() + (c.isNonDeterministic() ? "*" : "") + (c.isFailed() ? "!" : "") + " " + c.getRowCount()
              + " " + table + "\n");
        }
      }
    }
  }

  private static final Pattern LINE_PATTERN = Pattern.compile("^([0-9a-f]{64})(\\*?)(\\!?) ([0-9]+) (.+)$");

  public static HashFile loadFrom(final String file)
      throws FileNotFoundException, IOException, InvalidHashFileException {
    HashFile hf = new HashFile();
    try (BufferedReader r = new BufferedReader(new FileReader(new File(file)))) {
      String line;
      int lineNumber = 1;
      while ((line = r.readLine()) != null) {
        Matcher m = LINE_PATTERN.matcher(line);
        if (!m.matches()) {
          throw new InvalidHashFileException("Line #" + lineNumber //
              + " has an invalid hash format. Must be a 64-char hexa value, " //
              + "optionally followed by a star, " //
              + "optionally followed by an exclamation point, " //
              + "then a row number/count, a space, and a table name (in lower case).");
        } else {
          String hash = m.group(1); // hash

          String star = m.group(2); // non-deterministic
          boolean nonDeterministic = star.equals("*");

          String exclamation = m.group(3); // failed
          boolean failed = exclamation.equals("!");

          String srows = m.group(4); // row count
          long rowCount = Long.parseLong(srows);

          String table = m.group(5); // table name

          hf.add(hash, nonDeterministic, failed, rowCount, table);
          lineNumber++;
        }
      }
    }
    return hf;
  }

  public static class ComparisonResult {

    private int matched = 0;
    private boolean nonDeterministic = false;
    private List<String> errors = new ArrayList<>();

    public void addMatched() {
      this.matched++;
    }

    public void addError(String error) {
      this.errors.add(error);
    }

    public int getMatched() {
      return matched;
    }

    public List<String> getErrors() {
      return errors;
    }

    public void setNonDeterministic() {
      this.nonDeterministic = true;
    }

    public boolean isNonDeterministic() {
      return nonDeterministic;
    }

  }

  public ComparisonResult compareTo(final HashFile other, final String thisName, final String otherName) {

    ComparisonResult r = new ComparisonResult();

    for (String table : this.map.keySet()) {
      TableHashings h = this.map.get(table);
      if (!other.map.containsKey(table)) {
        r.addError("Table '" + table + "' found in the " + thisName + ", but not in the " + otherName + ".");
      } else {
        TableHashings o = other.map.get(table);
        h.compareTo(o, r);
      }
    }

    for (String table : other.map.keySet()) {
      if (!this.map.containsKey(table)) {
        r.addError("Table '" + table + "' found in the " + otherName + ", but not in the " + thisName + ".");
      }
    }

    if (this.isNonDeterministic() || other.isNonDeterministic()) {
      r.setNonDeterministic();
    }

    return r;

  }

  public boolean isNonDeterministic() {
    for (TableHashings h : this.map.values()) {
      for (CummulativeTableHash c : h.getHashes().values()) {
        if (c.isNonDeterministic()) {
          return true;
        }
      }
    }
    return false;
  }

}
