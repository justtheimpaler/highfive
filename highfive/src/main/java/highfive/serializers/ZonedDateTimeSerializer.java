package highfive.serializers;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;

import highfive.model.Serializer;

public class ZonedDateTimeSerializer extends Serializer<ZonedDateTime> {

  private int decimalPlaces;
  private DateTimeFormatter formatter;
  private ZonedDateTime value;

  public ZonedDateTimeSerializer(int decimalPlaces) {
    super(false);
    this.decimalPlaces = decimalPlaces;
    this.formatter = DateTimeFormatter.ofPattern(offsetDateTimePattern(this.decimalPlaces));
  }

  @Override
  public byte[] read(ResultSet rs, int ordinal) throws SQLException {
    this.value = rs.getObject(ordinal, ZonedDateTime.class);
    if (rs.wasNull()) {
      this.value = null;
      return null;
    }
    return this.formatter.format(this.value).getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public ZonedDateTime getValue() {
    return this.value;
  }

  @Override
  public void set(PreparedStatement ps, int ordinal) throws SQLException {
    ps.setObject(ordinal, value);
  }

  public static String offsetDateTimePattern(int decimalPlaces) {
    if (decimalPlaces < 0 || decimalPlaces > 9) {
      throw new IllegalArgumentException("decimalPlaces must be between 0 and 9");
    }
    StringBuilder pattern = new StringBuilder("uuuu-MM-dd HH:mm:ss");
    if (decimalPlaces > 0) {
      pattern.append('.');
      for (int i = 0; i < decimalPlaces; i++) {
        pattern.append('S');
      }
    }
    // Offset followed by the region/zone ID, e.g. +01:00[Europe/Paris]
    pattern.append("XXXXX'['VV']'");
    return pattern.toString();
  }

}
