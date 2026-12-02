package highfive.utils;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import org.junit.jupiter.api.Test;

public class UtlTest {

  @Test
  public void parsesNameWithoutPrecision() {
    Utl.NameAndPrecision result = Utl.parseNameAndPrecision(" String ");
    assertEquals("String", result.getName());
    assertNull(result.getPrecision());
  }

  @Test
  public void parsesNameWithPrecision() {
    Utl.NameAndPrecision result = Utl.parseNameAndPrecision("decimal(10)");
    assertEquals("decimal", result.getName());
    assertEquals(Integer.valueOf(10), result.getPrecision());
  }

  @Test
  public void ignoresSurroundingWhitespace() {
    Utl.NameAndPrecision result = Utl.parseNameAndPrecision(" \tLocalDateTime ( 6 ) \n");
    assertEquals("LocalDateTime", result.getName());
    assertEquals(Integer.valueOf(6), result.getPrecision());
  }

  @Test
  public void acceptsIntegerRange() {
    for (int precision : new int[] { Integer.MIN_VALUE, -1, 0, Integer.MAX_VALUE }) {
      assertEquals(Integer.valueOf(precision), Utl.parseNameAndPrecision("type(" + precision + ")").getPrecision());
    }
    assertEquals(Integer.valueOf(5), Utl.parseNameAndPrecision("type(+5)").getPrecision());
  }

  @Test
  public void returnsNullForNullInput() {
    assertNull(Utl.parseNameAndPrecision(null));
  }

  @Test
  public void rejectsMalformedInput() {
    for (String value : new String[] { "", "  ", "(10)", " (10)", "type()", "type( )", "type(x)",
        "type(1.5)", "type(10,2)", "type(10", "type10)", "type((10))", "type(10)(2)", "type(10)extra",
        "type(2147483648)", "type(-2147483649)" }) {
      assertThrows(IllegalArgumentException.class, () -> Utl.parseNameAndPrecision(value), value);
    }
  }

}