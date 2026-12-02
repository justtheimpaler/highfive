package highfive.commands.consumer;

import java.io.IOException;

import highfive.exceptions.InvalidHashFileException;
import highfive.model.Column;
import highfive.model.DataSource;
import highfive.model.HashFile;
import highfive.model.Hasher;
import highfive.model.Table;
import highfive.utils.Utl;

public class HashFileWriter implements HashConsumer {

  private String filename;
  private HashFile hashFile;
  private Hasher lastHasher;

  private Table table;
  private long sliceSize;
  private long lastSavedRow;
  private boolean tableActive;
  private boolean failed;
  private boolean completed;
  private boolean closed;

  public HashFileWriter(DataSource ds) {
    this.filename = ds.getHashFileName();
    this.hashFile = new HashFile(ds);
    this.lastHasher = null;
    this.table = null;
    this.sliceSize = 0;
  }

  @Override
  public void initializeHasher(Hasher h, Table table, long sliceSize) {
    checkWritable();
    if (this.tableActive) {
      throw new IllegalStateException("The previous table has not finished hashing.");
    }
    this.lastHasher = h;
    this.table = table;
    this.sliceSize = sliceSize;
    this.lastSavedRow = -1;
    this.tableActive = true;
  }

  @Override
  public void consumeValueHeader(long row) {
  }

  @Override
  public void consumeValue(long row, Column c, byte[] bytes, Hasher h) throws CloneNotSupportedException {
  }

  @Override
  public boolean consumeRow(long row, Hasher hasher, boolean nonDeterministic, boolean failed)
      throws InvalidHashFileException, CloneNotSupportedException {
    checkWritable();
    this.failed |= failed;
    this.lastHasher = hasher;
    if (row % this.sliceSize == 0) {
      String hash = Utl.toHex(hasher.getInProgressDigest());
      this.hashFile.add(hash, nonDeterministic, failed, row, table.getIdentifier().getGenericName());
      this.lastSavedRow = row;
    }
    return true;
  }

  public HashFile getHashFile() {
    return hashFile;
  }

  @Override
  public void consumeTable(String genericName, boolean nonDeterministic, boolean failed, long rowCount)
      throws InvalidHashFileException {
    checkWritable();
    this.failed |= failed;
    String hash = Utl.toHex(this.lastHasher.close());
    if (rowCount > this.lastSavedRow) {
      this.hashFile.add(hash, nonDeterministic, failed, rowCount, genericName);
    }
    this.tableActive = false;
  }

  /** Publishes the hash file only after the entire hashing operation succeeds. */
  public void complete() throws IOException, InvalidHashFileException {
    checkWritable();
    if (this.tableActive || this.failed) {
      throw new InvalidHashFileException("Cannot publish an incomplete or failed hash computation.");
    }
    this.hashFile.saveTo(this.filename);
    this.completed = true;
  }

  private void checkWritable() {
    if (this.closed || this.completed) {
      throw new IllegalStateException("Hash file writer is already closed or completed.");
    }
  }

  @Override
  public void close() {
    this.closed = true;
  }

  @Override
  public ExecutionStatus getStatus() {
    return this.completed ? ExecutionStatus.success("Hash file generated.")
        : ExecutionStatus.failure("Hash file was not published.");
  }

}