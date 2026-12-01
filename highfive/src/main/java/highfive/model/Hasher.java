package highfive.model;

import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;

import highfive.utils.Utl;

public class Hasher {

  public static final String FORMAT_VERSION = "2";

  private static final byte NULL = 0;
  private static final byte VALUE = 1;
  private static final byte ROW = 2;

  private MessageDigest digest;
  private boolean active;

  public Hasher() throws NoSuchAlgorithmException {
    this.digest = MessageDigest.getInstance("SHA-256");
    this.active = true;
  }

  public void startRow() {
    checkActive();
    this.digest.update(ROW);
  }

  public void apply(final byte[] v) {
    checkActive();
    if (v == null) {
      this.digest.update(NULL);
    } else {
      this.digest.update(VALUE);
      // Four-byte unsigned length in network byte order, followed by the value.
      this.digest.update((byte) (v.length >>> 24));
      this.digest.update((byte) (v.length >>> 16));
      this.digest.update((byte) (v.length >>> 8));
      this.digest.update((byte) v.length);
      this.digest.update(v);
    }
  }

  private void checkActive() {
    if (!this.active) {
      throw new RuntimeException("Hasher is already closed.");
    }
  }

  public byte[] getInProgressDigest() throws CloneNotSupportedException {
    MessageDigest c = (MessageDigest) this.digest.clone();
    return c.digest();
  }

  public String getOngoingHash() throws CloneNotSupportedException {
    return Utl.toHex(getInProgressDigest());
  }

  public byte[] close() {
    if (!this.active) {
      throw new RuntimeException("Hasher is already closed.");
    }
    this.active = false;
    return this.digest.digest();
  }

}
