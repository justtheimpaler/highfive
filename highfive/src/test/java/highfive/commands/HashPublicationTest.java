package highfive.commands;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import highfive.exceptions.CouldNotHashException;
import highfive.exceptions.InvalidConfigurationException;
import highfive.exceptions.InvalidSchemaException;
import highfive.model.Column;
import highfive.model.DataSource;
import highfive.model.Dialect;
import highfive.model.HashFile;
import highfive.model.Hasher;
import highfive.model.Identifier;
import highfive.model.Table;
import highfive.model.TableFilter;
import highfive.serializers.StringSerializer;
import highfive.utils.Utl;

public class HashPublicationTest {

  @TempDir
  Path temp;

  private class Fixture {
    final Path output = temp.resolve("current.hash");
    final DataSource ds = mock(DataSource.class);
    final Connection connection = mock(Connection.class);
    final PreparedStatement statement = mock(PreparedStatement.class);
    final ResultSet results = mock(ResultSet.class);
    final GenericHashCommand command;

    Fixture(boolean verify, boolean existing, String failure) throws Exception {
      if (existing) {
        Files.write(output, "original baseline".getBytes(StandardCharsets.UTF_8));
      }
      Dialect dialect = mock(Dialect.class);
      when(ds.getName()).thenReturn("test");
      when(ds.getHashFileName()).thenReturn(output.toString());
      when(ds.getDialect()).thenReturn(dialect);
      when(ds.getConnection()).thenReturn(connection);
      when(ds.getHashingOrderings()).thenReturn(new LinkedHashMap<>());
      when(ds.getMaxRows()).thenReturn(null);
      TableFilter filter = mock(TableFilter.class);
      when(ds.getTableFilter()).thenReturn(filter);
      when(filter.allTablesFound()).thenReturn(true);
      when(filter.listNotAccepted()).thenReturn(Collections.emptyList());
      when(ds.getSliceSizeForTable(any(Table.class))).thenReturn(1L);
      when(dialect.escapeIdentifierAsNeeded(anyString())).thenAnswer(i -> i.getArgument(0));
      when(dialect.renderSQLTableIdentifier(any(Identifier.class))).thenReturn("test");
      when(dialect.renderHeadLimit(null)).thenReturn("");
      when(dialect.renderTailLimit(null)).thenReturn("");
      when(connection.prepareStatement(anyString(), anyInt(), anyInt())).thenReturn(statement);
      when(statement.executeQuery()).thenReturn(results);
      when(results.next()).thenReturn(true, false);
      when(results.getString(1)).thenReturn("value");
      Table table = new Table(new Identifier("test", null, dialect), Collections.singletonList(
          new Column("id", "varchar", null, null, null, "varchar", 1, new StringSerializer())));
      when(dialect.listTablesNames()).thenReturn(Collections.singletonList(table.getIdentifier()));
      when(dialect.getTableMetaData(table.getIdentifier())).thenReturn(table);
      command = verify ? mock(VerifyCommand.class, CALLS_REAL_METHODS) : mock(HashCommand.class, CALLS_REAL_METHODS);
      command.ds = ds;
      doNothing().when(command).info(anyString());
      doNothing().when(command).error(anyString());
      doNothing().when(command).displayRowCount(anyList());
      switch (failure) {
      case "validation":
        when(dialect.listTablesNames()).thenThrow(new InvalidSchemaException("validation failed"));
        break;
      case "prepare":
        when(connection.prepareStatement(anyString(), anyInt(), anyInt())).thenThrow(new SQLException("prepare failed"));
        break;
      case "execute":
        when(statement.executeQuery()).thenThrow(new SQLException("execute failed"));
        break;
      case "read":
        when(results.next()).thenReturn(true).thenThrow(new SQLException("read failed after a complete slice"));
        break;
      case "serialize":
        when(results.getString(1)).thenThrow(new IllegalStateException("serialization failed"));
        break;
      case "later-table":
        Table other = new Table(new Identifier("other", null, dialect), table.getColumns());
        when(dialect.listTablesNames()).thenReturn(Arrays.asList(table.getIdentifier(), other.getIdentifier()));
        when(dialect.getTableMetaData(other.getIdentifier())).thenReturn(other);
        when(statement.executeQuery()).thenReturn(results)
            .thenThrow(new SQLException("later table failed after the first table completed"));
        break;
      default:
        break;
      }
    }

    Path baseline() throws Exception {
      Path baseline = temp.resolve("baseline.hash");
      HashFile hashes = new HashFile(ds);
      Hasher h = new Hasher();
      h.startRow();
      h.apply("value".getBytes(StandardCharsets.UTF_8));
      hashes.add(Utl.toHex(h.close()), false, false, 1, "test");
      hashes.saveTo(baseline.toString());
      setBaseline(baseline);
      return baseline;
    }

    void setBaseline(Path baseline) throws Exception {
      Field field = VerifyCommand.class.getDeclaredField("baselineFile");
      field.setAccessible(true);
      field.set(command, baseline.toString());
    }

    void assertPreserved(boolean existing) throws Exception {
      if (existing) {
        assertEquals("original baseline", new String(Files.readAllBytes(output), StandardCharsets.UTF_8));
      } else {
        assertFalse(Files.exists(output));
      }
      try (Stream<Path> files = Files.list(temp)) {
        assertEquals(0L, files.filter(p -> p.getFileName().toString().startsWith(".highfive-")).count());
      }
    }
  }

  @ParameterizedTest
  @CsvSource({"validation,true", "validation,false", "prepare,true", "prepare,false", "execute,true",
      "execute,false", "read,true", "read,false", "serialize,true", "serialize,false", "later-table,true",
      "later-table,false"})
  public void hashingFailuresDoNotPublishPartialArtifacts(String failure, boolean existing) throws Exception {
    Fixture fixture = new Fixture(false, existing, failure);
    CouldNotHashException error = assertThrows(CouldNotHashException.class, () -> fixture.command.execute());
    String expected = "serialize".equals(failure) ? "serialization failed" : failure.replace('-', ' ') + " failed";
    assertTrue(error.getMessage().startsWith(expected));
    fixture.assertPreserved(existing);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void verificationReadFailurePreservesBothArtifacts(boolean existing) throws Exception {
    Fixture fixture = new Fixture(true, existing, "read");
    Path baseline = fixture.baseline();
    byte[] original = Files.readAllBytes(baseline);
    CouldNotHashException error = assertThrows(CouldNotHashException.class, () -> fixture.command.execute());
    assertTrue(error.getMessage().startsWith("read failed"));
    fixture.assertPreserved(existing);
    assertArrayEquals(original, Files.readAllBytes(baseline));
  }

  @ParameterizedTest
  @ValueSource(strings = {"exact", "dot", "parent", "relative", "relative-output", "symlink", "hardlink",
      "parent-symlink"})
  public void verificationRejectsOutputAliasesBeforeHashing(String alias) throws Exception {
    Fixture fixture = new Fixture(true, true, "none");
    Files.copy(fixture.baseline(), fixture.output, StandardCopyOption.REPLACE_EXISTING);
    byte[] original = Files.readAllBytes(fixture.output);
    Path baseline = fixture.output;
    switch (alias) {
    case "dot":
      baseline = temp.resolve(".").resolve("current.hash");
      break;
    case "parent":
      baseline = Files.createDirectory(temp.resolve("child")).resolve("..").resolve("current.hash");
      break;
    case "relative":
      baseline = Paths.get("").toAbsolutePath().relativize(fixture.output.toAbsolutePath());
      break;
    case "relative-output":
      when(fixture.ds.getHashFileName()).thenReturn(
          Paths.get("").toAbsolutePath().relativize(fixture.output.toAbsolutePath()).toString());
      break;
    case "symlink":
      baseline = Files.createSymbolicLink(temp.resolve("alias.hash"), fixture.output.toAbsolutePath());
      break;
    case "hardlink":
      baseline = Files.createLink(temp.resolve("alias.hash"), fixture.output);
      break;
    case "parent-symlink":
      baseline = Files.createSymbolicLink(temp.resolve("alias-directory"), temp.toAbsolutePath())
          .resolve("current.hash");
      break;
    default:
      break;
    }
    fixture.setBaseline(baseline);
    InvalidConfigurationException error = assertThrows(InvalidConfigurationException.class,
        () -> fixture.command.execute());
    assertTrue(error.getMessage().contains("different baseline hash file"));
    assertArrayEquals(original, Files.readAllBytes(fixture.output));
    assertArrayEquals(original, Files.readAllBytes(baseline));
    verify(fixture.connection, never()).prepareStatement(anyString(), anyInt(), anyInt());
    try (Stream<Path> files = Files.list(temp)) {
      assertEquals(0L, files.filter(p -> p.getFileName().toString().startsWith(".highfive-")).count());
    }
  }

  @Test
  public void verificationRejectsNormalizedOutputPathEvenWhenFileDoesNotExist() throws Exception {
    Fixture fixture = new Fixture(true, false, "none");
    fixture.setBaseline(temp.resolve(".").resolve("current.hash"));
    assertThrows(InvalidConfigurationException.class, () -> fixture.command.execute());
    fixture.assertPreserved(false);
    verify(fixture.connection, never()).prepareStatement(anyString(), anyInt(), anyInt());
  }

  @Test
  public void verificationMismatchPublishesLiveHashesWithoutChangingBaseline() throws Exception {
    Fixture fixture = new Fixture(true, true, "none");
    Path baseline = fixture.baseline();
    byte[] original = Files.readAllBytes(baseline);
    when(fixture.results.getString(1)).thenReturn("different value");
    assertEquals(1, fixture.command.execute());
    assertArrayEquals(original, Files.readAllBytes(baseline));
    assertFalse(HashFile.loadFrom(baseline.toString())
        .compareTo(HashFile.loadFrom(fixture.output.toString()), "baseline", "live").getErrors().isEmpty());
  }

  @Test
  public void successfulHashCommandPublishesOutput() throws Exception {
    Fixture fixture = new Fixture(false, true, "none");
    assertEquals(0, fixture.command.execute());
    HashFile hashes = HashFile.loadFrom(fixture.output.toString());
    assertEquals(1, hashes.compareTo(hashes, "expected", "actual").getMatched());
  }

  @Test
  public void successfulVerifyCommandPublishesLiveHashes() throws Exception {
    Fixture fixture = new Fixture(true, true, "none");
    Path baseline = fixture.baseline();
    assertEquals(0, fixture.command.execute());
    assertEquals(1, HashFile.loadFrom(baseline.toString())
        .compareTo(HashFile.loadFrom(fixture.output.toString()), "baseline", "live").getMatched());
  }
}
