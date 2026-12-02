package highfive.model;

import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import highfive.serializers.BigDecimalSerializer;
import highfive.serializers.BigIntegerSerializer;
import highfive.serializers.BooleanSerializer;
import highfive.serializers.ByteArraySerializer;
import highfive.serializers.DoubleSerializer;
import highfive.serializers.IntegerSerializer;
import highfive.serializers.LocalDateSerializer;
import highfive.serializers.LocalDateTimeSerializer;
import highfive.serializers.LocalTimeSerializer;
import highfive.serializers.LongSerializer;
import highfive.serializers.OffsetDateTimeSerializer;
import highfive.serializers.StringSerializer;
import highfive.serializers.ZonedDateTimeSerializer;
import highfive.utils.Utl;
import highfive.utils.Utl.NameAndPrecision;

public abstract class Serializer<T> {

  private String name;
  private boolean canUseACollation;

  protected Serializer(boolean canUseACollation) {
    String sn = this.getClass().getSimpleName();
    this.name = (sn.substring(0, sn.length() - "Serializer".length())).toLowerCase();
    this.canUseACollation = canUseACollation;
  }

  // name format is: <type>(<precision>)
  public static Serializer<?> get(final String name) {

    if (name == null) {
      return null;
    }

    NameAndPrecision np = Utl.parseNameAndPrecision(name);
    switch (np.getName().toLowerCase()) {
    case "bigdecimal":
      return new BigDecimalSerializer();
    case "biginteger":
      return new BigIntegerSerializer();
    case "boolean":
      return new BooleanSerializer();
    case "bytearray":
      return new ByteArraySerializer();
    case "double":
      return new DoubleSerializer();
    case "integer":
      return new IntegerSerializer();
    case "localdate":
      return new LocalDateSerializer();
    case "localdatetime":
      return new LocalDateTimeSerializer(np.getPrecision());
    case "localtime":
      return new LocalTimeSerializer();
    case "long":
      return new LongSerializer();
    case "offsetdatetime":
      return new OffsetDateTimeSerializer(np.getPrecision());
    case "string":
      return new StringSerializer();
    case "zoneddatetime":
      return new ZonedDateTimeSerializer(np.getPrecision());
    }

    return null;
  }

  public String getName() {
    return name;
  }

  public boolean canUseACollation() {
    return canUseACollation;
  }

  public abstract T getValue();

  public abstract byte[] read(ResultSet rs, int ordinal) throws SQLException;

  public abstract void set(PreparedStatement ps, int ordinal) throws SQLException;

}
