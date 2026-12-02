package highfive.commands.consumer;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import highfive.exceptions.InvalidHashFileException;
import highfive.model.DataSource;
import highfive.model.Dialect;
import highfive.model.HashFile;
import highfive.model.Hasher;
import highfive.model.Identifier;
import highfive.model.Table;

public class HashFileWriterTest {

  @TempDir
  Path temp;

  private Path output(boolean existing) throws Exception {
    Path output = temp.resolve("test.hash");
    if (existing) {
      Files.write(output, "original baseline".getBytes(StandardCharsets.UTF_8));
    }
    return output;
  }

  private DataSource datasource(Path output) {
    DataSource ds = mock(DataSource.class);
    when(ds.getName()).thenReturn("test");
    when(ds.getHashFileName()).thenReturn(output.toString());
    return ds;
  }

  private Hasher initialize(HashFileWriter writer) throws Exception {
    Hasher hasher = new Hasher();
    Table table = new Table(new Identifier("test", null, mock(Dialect.class)), Collections.emptyList());
    writer.initializeHasher(hasher, table, 1);
    hasher.startRow();
    hasher.apply("value".getBytes(StandardCharsets.UTF_8));
    return hasher;
  }

  private void assertUnchanged(Path output, boolean existing) throws Exception {
    if (existing) {
      assertEquals("original baseline", new String(Files.readAllBytes(output), StandardCharsets.UTF_8));
    } else {
      assertFalse(Files.exists(output));
    }
    try (Stream<Path> files = Files.list(temp)) {
      assertEquals(existing ? 1L : 0L, files.count());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void closingWithoutCompletionDoesNotPublish(boolean existing) throws Exception {
    Path output = output(existing);
    try (HashFileWriter writer = new HashFileWriter(datasource(output))) {
      Hasher hasher = initialize(writer);
      writer.consumeRow(1, hasher, false, false);
      writer.consumeTable("test", false, false, 1);
      assertFalse(writer.getStatus().successful());
    }
    assertUnchanged(output, existing);
  }

  @Test
  public void incompleteTableCannotBePublishedEvenAtSliceBoundary() throws Exception {
    Path output = output(true);
    try (HashFileWriter writer = new HashFileWriter(datasource(output))) {
      writer.consumeRow(1, initialize(writer), false, false);
      assertThrows(InvalidHashFileException.class, writer::complete);
    }
    assertUnchanged(output, true);
  }

  @ParameterizedTest
  @CsvSource({"true,false", "false,true", "true,true"})
  public void failedRowsOrTablesCannotBePublished(boolean rowFailed, boolean tableFailed) throws Exception {
    Path output = output(true);
    try (HashFileWriter writer = new HashFileWriter(datasource(output))) {
      writer.consumeRow(1, initialize(writer), false, rowFailed);
      writer.consumeTable("test", false, tableFailed, 1);
      assertThrows(InvalidHashFileException.class, writer::complete);
    }
    assertUnchanged(output, true);
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void successfulCompletionPublishesReadableHashes(boolean existing) throws Exception {
    Path output = output(existing);
    HashFile expected;
    try (HashFileWriter writer = new HashFileWriter(datasource(output))) {
      writer.consumeRow(1, initialize(writer), false, false);
      writer.consumeTable("test", false, false, 1);
      assertUnchanged(output, existing);
      writer.complete();
      assertTrue(writer.getStatus().successful());
      expected = writer.getHashFile();
      assertThrows(IllegalStateException.class, writer::complete);
    }
    assertEquals(1, expected.compareTo(HashFile.loadFrom(output.toString()), "expected", "actual").getMatched());
    try (Stream<Path> files = Files.list(temp)) {
      assertEquals(1L, files.count());
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {true, false})
  public void serializationFailureLeavesTargetUntouched(boolean existing) throws Exception {
    Path output = output(existing);
    DataSource ds = datasource(output);
    when(ds.getDatabase()).thenThrow(new IllegalStateException("metadata unavailable"));
    HashFile hashes = new HashFile(ds);
    assertThrows(IllegalStateException.class, () -> hashes.saveTo(output.toString()));
    assertUnchanged(output, existing);
  }

  @Test
  public void renameFailureCleansTemporaryFileAndPreservesDestination() throws Exception {
    Path output = Files.createDirectory(temp.resolve("test.hash"));
    Path marker = Files.write(output.resolve("marker"), new byte[] {1});
    HashFile hashes = new HashFile(datasource(output));
    assertThrows(IOException.class, () -> hashes.saveTo(output.toString()));
    assertTrue(Files.exists(marker));
    try (Stream<Path> files = Files.list(temp)) {
      assertEquals(1L, files.count());
    }
  }

  @Test
  public void closedWriterCannotPublish() throws Exception {
    Path output = output(true);
    HashFileWriter writer = new HashFileWriter(datasource(output));
    writer.close();
    writer.close();
    assertThrows(IllegalStateException.class, writer::complete);
    assertUnchanged(output, true);
  }
}
