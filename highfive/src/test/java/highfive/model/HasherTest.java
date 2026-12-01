package highfive.model;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.util.Arrays;

import org.junit.jupiter.api.Test;

public class HasherTest {

  private static byte[] bytes(String value) {
    return value == null ? null : value.getBytes(StandardCharsets.UTF_8);
  }

  private static byte[] hash(String[]... rows) throws Exception {
    Hasher hasher = new Hasher();
    for (String[] row : rows) {
      hasher.startRow();
      for (String value : row) {
        hasher.apply(bytes(value));
      }
    }
    return hasher.close();
  }

  @Test
  public void distinguishesValueBoundaries() throws Exception {
    assertFalse(Arrays.equals(hash(new String[] { "a", "bc" }), hash(new String[] { "ab", "c" })));
    assertFalse(Arrays.equals(hash(new String[] { "", "x" }), hash(new String[] { "x", "" })));
  }

  @Test
  public void distinguishesNullFromValues() throws Exception {
    assertFalse(Arrays.equals(hash(new String[] { null }), hash(new String[] { "{" })));
    assertFalse(Arrays.equals(hash(new String[] { null }), hash(new String[] { "" })));
    assertFalse(Arrays.equals(hash(new String[] { null }), hash(new String[] { "\u0000" })));
  }

  @Test
  public void distinguishesRowBoundaries() throws Exception {
    assertFalse(Arrays.equals(hash(new String[] { "a", "b" }), hash(new String[] { "a" }, new String[] { "b" })));
    assertFalse(Arrays.equals(hash(), hash(new String[] {})));
  }

  @Test
  public void usesSpecifiedFramingAndCumulativeSnapshots() throws Exception {
    Hasher hasher = new Hasher();
    hasher.startRow();
    hasher.apply(bytes("a"));
    hasher.apply(null);
    hasher.apply(bytes(""));
    byte[] firstRow = { 2, 1, 0, 0, 0, 1, 97, 0, 1, 0, 0, 0, 0 };
    assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(firstRow), hasher.getInProgressDigest());

    hasher.startRow();
    hasher.apply(bytes("é"));
    byte[] bothRows = { 2, 1, 0, 0, 0, 1, 97, 0, 1, 0, 0, 0, 0, 2, 1, 0, 0, 0, 2, (byte) 0xc3, (byte) 0xa9 };
    assertArrayEquals(MessageDigest.getInstance("SHA-256").digest(bothRows), hasher.close());
  }

  @Test
  public void cannotStartRowAfterClosing() throws Exception {
    Hasher hasher = new Hasher();
    hasher.close();
    assertThrows(RuntimeException.class, () -> hasher.startRow());
  }
}