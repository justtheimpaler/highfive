package highfive.utils;

import java.sql.Connection;
import java.sql.SQLException;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

public class Utl {

  private static final char[] DIGITS = "0123456789abcdef".toCharArray();
  
  private static final Pattern NAME_AND_PRECISION = Pattern.compile("([^()]+?)(?:\\(\\s*([+-]?[0-9]+)\\s*\\))?");

  /**
   * Parses a name optionally followed by an integer precision in parentheses.
   * Whitespace around the name and precision is ignored; name case is preserved.
   *
   * @param value the text to parse, for example {@code decimal(10)}
   * @return the parsed parts, or {@code null} if the input is {@code null};
   *         precision is {@code null} when omitted
   * @throws IllegalArgumentException if the name is empty, the format is invalid,
   *         or the precision is outside the {@link Integer} range
   */
  public static NameAndPrecision parseNameAndPrecision(final String value) {
    if (value == null) {
      return null;
    }
    Matcher matcher = NAME_AND_PRECISION.matcher(value.trim());
    if (!matcher.matches() || matcher.group(1).trim().isEmpty()) {
      throw new IllegalArgumentException("Invalid name and precision: " + value);
    }
    String precision = matcher.group(2);
    return new NameAndPrecision(matcher.group(1).trim(), precision == null ? null : Integer.valueOf(precision));
  }

  public static final class NameAndPrecision {

    private final String name;
    private final Integer precision;

    private NameAndPrecision(final String name, final Integer precision) {
      this.name = name;
      this.precision = precision;
    }

    public String getName() {
      return name;
    }

    public Integer getPrecision() {
      return precision;
    }

  }

  public static boolean distinct(final String a, final String b) {
    return a == null ? b != null : !a.equals(b);
  }

  public static boolean empty(final String s) {
    return s == null || s.trim().isEmpty();
  }

  public static String toHex(final byte[] bytes) {
    if (bytes == null) {
      return null;
    }
    char[] result = new char[bytes.length * 2];
    for (int j = 0; j < bytes.length; j++) {
      int v = bytes[j] & 0xFF;
      result[j * 2] = DIGITS[v >>> 4];
      result[j * 2 + 1] = DIGITS[v & 0x0F];
    }
    return new String(result);
  }

  public static String coalesce(final String... strings) {
    for (String s : strings) {
      if (s != null) {
        return s;
      }
    }
    return null;
  }

  public static String isClosed(final Connection conn) {
    try {
      return conn.isClosed() ? "closed" : "open";
    } catch (SQLException e) {
      e.printStackTrace();
      return "?";
    }
  }

}
