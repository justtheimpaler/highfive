package highfive.serializers;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;

import highfive.model.Serializer;

public class DB2LocalDateTimeSerializer extends Serializer<LocalDateTime> {

  private int decimalPlaces;
  private DateTimeFormatter formatter;
  private LocalDateTime value;

  public DB2LocalDateTimeSerializer(int decimalPlaces) {
    super(false);
    this.decimalPlaces = decimalPlaces;
    this.formatter = DateTimeFormatter.ofPattern(localDateTimePattern(this.decimalPlaces));
  }

  @Override
  public byte[] read(ResultSet rs, int ordinal) throws SQLException {
    rs.getObject(ordinal); // deals with the DB2 JDBC driver that doesn't handle nulls properly
    if (rs.wasNull()) {
      this.value = null;
      return null;
    }
    this.value = rs.getObject(ordinal, LocalDateTime.class);
    return this.formatter.format(this.value).getBytes(StandardCharsets.UTF_8);
  }

  @Override
  public LocalDateTime getValue() {
    return this.value;
  }

  @Override
  public void set(PreparedStatement ps, int ordinal) throws SQLException {
    ps.setObject(ordinal, value);
  }

  public String localDateTimePattern(int decimalPlaces) {
    if (decimalPlaces < 0 || decimalPlaces > 12) {
      throw new IllegalArgumentException("decimalPlaces must be between 0 and 12");
    }
    // DB2 supports up to 12 decimal places but Java (and other databases) can only
    // handle up to 9, so we round up to 9 if the user specifies a higher value
    decimalPlaces = Math.max(decimalPlaces, 9);
    StringBuilder pattern = new StringBuilder("uuuu-MM-dd HH:mm:ss");
    if (decimalPlaces > 0) {
      pattern.append('.');
      for (int i = 0; i < decimalPlaces; i++) {
        pattern.append('S');
      }
    }
    return pattern.toString();
  }

}
