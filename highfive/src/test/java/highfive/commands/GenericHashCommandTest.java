package highfive.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.util.Arrays;
import java.util.LinkedHashMap;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import highfive.commands.consumer.HashFileWriter;
import highfive.model.Column;
import highfive.model.DataSource;
import highfive.model.Dialect;
import highfive.model.HashFile;
import highfive.model.Hasher;
import highfive.model.Identifier;
import highfive.model.Table;
import highfive.serializers.StringSerializer;
import highfive.utils.Utl;

public class GenericHashCommandTest {

  @TempDir
  Path temp;

  private HashFile hashRow(String fileName, String first, String second) throws Exception {
    File file = Files.createFile(temp.resolve(fileName)).toFile();
    DataSource ds = mock(DataSource.class);
    Dialect dialect = mock(Dialect.class);
    Connection connection = mock(Connection.class);
    PreparedStatement statement = mock(PreparedStatement.class);
    ResultSet results = mock(ResultSet.class);
    when(ds.getName()).thenReturn("test");
    when(ds.getHashFileName()).thenReturn(file.getPath());
    when(ds.getDialect()).thenReturn(dialect);
    when(ds.getConnection()).thenReturn(connection);
    when(ds.getHashingOrderings()).thenReturn(new LinkedHashMap<>());
    when(dialect.escapeIdentifierAsNeeded(anyString())).thenAnswer(invocation -> invocation.getArgument(0));
    when(dialect.renderSQLTableIdentifier(org.mockito.ArgumentMatchers.any(Identifier.class))).thenReturn("test");
    when(dialect.renderHeadLimit(null)).thenReturn("");
    when(dialect.renderTailLimit(null)).thenReturn("");
    when(connection.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(statement);
    when(statement.executeQuery()).thenReturn(results);
    when(results.next()).thenReturn(true, false);
    when(results.getString(1)).thenReturn(first);
    when(results.getString(2)).thenReturn(second);
    when(results.wasNull()).thenReturn(first == null, second == null);

    Table table = new Table(new Identifier("test", null, dialect), Arrays.asList(
        new Column("first", "varchar", null, null, null, "varchar", 1, new StringSerializer()),
        new Column("second", "varchar", null, null, null, "varchar", null, new StringSerializer())));
    GenericHashCommand command = mock(GenericHashCommand.class, CALLS_REAL_METHODS);
    command.ds = ds;
    doNothing().when(command).info(anyString());
    try (HashFileWriter writer = new HashFileWriter(ds)) {
      command.hashOneTable(table, writer, 5000);
      writer.complete();
    }
    return HashFile.loadFrom(file.getPath());
  }

  @Test
  public void tableHashingFramesRowsAndValuesInGeneratedFiles() throws Exception {
    HashFile baseline = hashRow("baseline.hash", "a", "bc");
    assertEquals(1, baseline.compareTo(hashRow("same.hash", "a", "bc"), "baseline", "live").getMatched());
    assertFalse(baseline.compareTo(hashRow("different.hash", "ab", "c"), "baseline", "live")
        .getErrors().isEmpty());
    assertFalse(hashRow("null.hash", null, "x").compareTo(hashRow("brace.hash", "{", "x"), "baseline", "live")
        .getErrors().isEmpty());

    Hasher expectedHasher = new Hasher();
    expectedHasher.startRow();
    expectedHasher.apply("a".getBytes(StandardCharsets.UTF_8));
    expectedHasher.apply("bc".getBytes(StandardCharsets.UTF_8));
    HashFile expected = new HashFile(null);
    expected.add(Utl.toHex(expectedHasher.close()), false, false, 1, "test");
    assertEquals(1, expected.compareTo(baseline, "expected", "actual").getMatched());
  }
}