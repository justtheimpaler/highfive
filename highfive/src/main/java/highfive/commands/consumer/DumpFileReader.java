package highfive.commands.consumer;

import java.io.BufferedReader;
import java.io.File;
import java.io.FileReader;
import java.io.IOException;
import java.util.logging.Logger;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import highfive.model.Hasher;

public class DumpFileReader {

  private static final Logger log = Logger.getLogger(DumpFileReader.class.getName());

  public static final String FORMAT_SUFFIX = " [highfive-hash-format: " + Hasher.FORMAT_VERSION + "]";

  private File f;
  private BufferedReader r;

  private DumpFileMetaData metadata;
  private long lineNo;
  private boolean eof;
  private boolean error;

  private long row;
  private String hash;

  public DumpFileReader(File f) throws InvalidDumpFileException, DumpFileIOException {
    log.fine("init");
    this.f = f;
    this.lineNo = 0;
    this.eof = false;
    this.error = false;
    this.row = -1;
    this.hash = null;
    try {
      this.r = new BufferedReader(new FileReader(this.f));
    } catch (IOException e) {
      throw new DumpFileIOException(e);
    }
    try {
      this.metadata = readHeader();
    } catch (InvalidDumpFileException | DumpFileIOException e) {
      try {
        this.r.close();
      } catch (IOException closeError) {
        e.addSuppressed(closeError);
      }
      throw e;
    }
  }

  private DumpFileMetaData readHeader() throws InvalidDumpFileException, DumpFileIOException {
    String txt;
    try {
      txt = this.r.readLine();
    } catch (IOException e) {
      throw new DumpFileIOException(e);
    }
    if (txt == null) {
      this.eof = true;
      throw new InvalidDumpFileException(
          "Could not read the dump file '" + this.f + "'; it does not have the first comment line.");
    }
    this.lineNo++;
    return DumpFileMetaData.parseHeader(txt);
  }

  public boolean next() throws InvalidDumpFileException, DumpFileIOException {
    if (this.eof) {
      throw new InvalidDumpFileException(
          "Could not read the baseline file '" + this.f + "'; the end of the file was already reached.");
    } else if (this.error) {
      throw new InvalidDumpFileException(
          "Could not read the baseline file '" + this.f + "'; an error had been previously detected.");
    } else {
      String txt;
      try {
        txt = this.r.readLine();
      } catch (IOException e) {
        throw new DumpFileIOException(e);
      }
      if (txt == null) {
        this.hash = null;
        this.row = -1;
        this.eof = true;
        return false;
      } else {
        this.lineNo++;
        if (txt.length() < 64 + 1 + 1) {
          this.hash = null;
          this.row = -1;
          this.error = true;
          throw new InvalidDumpFileException(
              "Could not read the file '" + this.f + "'; Invalid format of line #" + this.lineNo + ": " + txt);
        } else {
          this.hash = txt.substring(0, 64);
          this.row = Long.parseLong(txt.substring(65));
          return true;
        }
      }
    }
  }

  public static enum DumpFileType {
    FULL, RANGED, STEPPED
  };

  public static class DumpFileMetaData {

    private DumpFileType type;
    private String table;
    private Long start;
    private Long end;
    private Long step;

    public DumpFileMetaData(String table) {
      this.type = DumpFileType.FULL;
      this.table = table;
      this.start = null;
      this.end = null;
      this.step = null;
    }

    public DumpFileMetaData(String table, long start, long end) {
      this.type = DumpFileType.RANGED;
      this.table = table;
      this.start = start;
      this.end = end;
      this.step = null;
    }

    public DumpFileMetaData(String table, long start, long end, long step) {
      this.type = DumpFileType.STEPPED;
      this.table = table;
      this.start = start;
      this.end = end;
      this.step = step;
    }

    public DumpFileType getType() {
      return type;
    }

    public String getTable() {
      return table;
    }

    public Long getStart() {
      return start;
    }

    public Long getEnd() {
      return end;
    }

    public Long getStep() {
      return step;
    }

    public static DumpFileMetaData parseHeader(final String header) throws InvalidDumpFileException {
      if (!header.endsWith(FORMAT_SUFFIX)) {
        throw new InvalidDumpFileException("Unsupported or missing hash format version in dump file. "
            + "Regenerate the baseline dump with this version of HighFive.");
      }
      String tableHeader = header.substring(0, header.length() - FORMAT_SUFFIX.length());
      DumpFileMetaData m;
      m = isWholeTable(tableHeader);
      if (m != null) {
        return m;
      }
      m = isRangedTable(tableHeader);
      if (m != null) {
        return m;
      }
      m = isSteppedTable(tableHeader);
      if (m != null) {
        return m;
      }
      throw new InvalidDumpFileException("Could not parse the header of the dump file into any valid format.");
    }

    // # table: employee (whole table)
    // # table: employee (rows 1000-2000)
    // # table: employee (rows 1000-2000, step 100)

    private static final Pattern WHOLE_TABLE = Pattern.compile("^# table: (.*) \\(whole table\\)$");

    public static DumpFileMetaData isWholeTable(final String header) {
      Matcher m = WHOLE_TABLE.matcher(header);
      if (!m.matches()) {
        return null;
      } else {
        String table = m.group(1);
        return new DumpFileMetaData(table);
      }
    }

    private static final Pattern RANGED_TABLE = Pattern.compile("^# table: (.*) \\(rows (\\d+)\\-(\\d+)\\)$");

    public static DumpFileMetaData isRangedTable(final String header) {
      Matcher m = RANGED_TABLE.matcher(header);
      if (!m.matches()) {
        return null;
      } else {
        String table = m.group(1);
        Long start = Long.parseLong(m.group(2));
        Long end = Long.parseLong(m.group(3));
        return new DumpFileMetaData(table, start, end);
      }
    }

    private static final Pattern STEPPED_TABLE = Pattern
        .compile("^# table: (.*) \\(rows (\\d+)\\-(\\d+), step (\\d+)\\)$");

    public static DumpFileMetaData isSteppedTable(final String header) {
      Matcher m = STEPPED_TABLE.matcher(header);
      if (!m.matches()) {
        return null;
      } else {
        String table = m.group(1);
        Long start = Long.parseLong(m.group(2));
        Long end = Long.parseLong(m.group(3));
        Long step = Long.parseLong(m.group(4));
        return new DumpFileMetaData(table, start, end, step);
      }
    }

    @Override
    public String toString() {
      return "DumpFileMetaData [type=" + type + ", table=" + table + ", start=" + start + ", end=" + end + ", step="
          + step + "]";
    }

  }

  // Getters

  public DumpFileMetaData getMetadata() {
    return metadata;
  }

  public boolean atStart() {
    return this.lineNo == 0;
  }

  public long getRow() {
    return row;
  }

  public String getHash() {
    return hash;
  }

  // Exception

  public static class InvalidDumpFileException extends Exception {

    private static final long serialVersionUID = 1L;

    public InvalidDumpFileException(String message) {
      super(message);
    }

  }

  public static class DumpFileIOException extends Exception {

    private static final long serialVersionUID = 1L;

    public DumpFileIOException(Throwable cause) {
      super(cause);
    }

  }

  public void close() throws IOException {
    this.r.close();
  }

}
