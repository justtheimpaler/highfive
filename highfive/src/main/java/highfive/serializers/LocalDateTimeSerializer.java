package highfive.serializers;

import java.nio.charset.StandardCharsets;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.logging.Logger;

import highfive.model.DataSource;
import highfive.model.Serializer;

public class LocalDateTimeSerializer extends Serializer<LocalDateTime> {

  private static final Logger log = Logger.getLogger(LocalDateTimeSerializer.class.getName());

  private int decimalPlaces;
  private DateTimeFormatter formatter;
  private LocalDateTime value;

  public LocalDateTimeSerializer(int decimalPlaces) {
    super(false);
    this.decimalPlaces = decimalPlaces;
    this.formatter = DateTimeFormatter.ofPattern(localDateTimePattern(this.decimalPlaces));
  }

  @Override
  public byte[] read(ResultSet rs, int ordinal) throws SQLException {
    this.value = rs.getObject(ordinal, LocalDateTime.class);
    if (rs.wasNull()) {
      this.value = null;
      return null;
    }
    String f = this.formatter.format(this.value);
//    log.info("LocalDateTimeSerializer.read: value=" + this.value + ", formatted=" + f + ", bytes="
//        + f.getBytes(StandardCharsets.UTF_8).length);
    return f.getBytes(StandardCharsets.UTF_8);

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
    return pattern.toString();
  }

}
