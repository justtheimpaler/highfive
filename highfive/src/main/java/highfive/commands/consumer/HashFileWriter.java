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

  public HashFileWriter(DataSource ds) {
    this.filename = ds.getHashFileName();
    this.hashFile = new HashFile(ds);
    this.lastHasher = null;
    this.table = null;
    this.sliceSize = 0;
  }

  @Override
  public void initializeHasher(Hasher h, Table table, long sliceSize) {
    this.lastHasher = h;
    this.table = table;
    this.sliceSize = sliceSize;
    this.lastSavedRow = -1;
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
    String hash = Utl.toHex(this.lastHasher.close());
    if (rowCount > this.lastSavedRow) {
      this.hashFile.add(hash, nonDeterministic, failed, rowCount, genericName);
    }
  }

  @Override
  public void close() throws Exception {
    this.hashFile.saveTo(this.filename);
  }

  @Override
  public ExecutionStatus getStatus() {
    return ExecutionStatus.success("Hash file generated.");
  }

}