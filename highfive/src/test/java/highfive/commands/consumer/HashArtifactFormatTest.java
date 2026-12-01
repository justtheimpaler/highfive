package highfive.commands.consumer;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertFalse;
import static org.junit.Assert.assertThrows;
import static org.junit.Assert.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;

import org.junit.Rule;
import org.junit.Test;
import org.junit.rules.TemporaryFolder;

import highfive.commands.consumer.DumpFileReader.DumpFileType;
import highfive.commands.consumer.DumpFileReader.InvalidDumpFileException;
import highfive.exceptions.InvalidHashFileException;
import highfive.model.HashFile;
import highfive.model.Hasher;

public class HashArtifactFormatTest {

  @Rule
  public TemporaryFolder temp = new TemporaryFolder();

  private File file(String name, String contents) throws Exception {
    File file = temp.newFile(name);
    Files.write(file.toPath(), contents.getBytes(StandardCharsets.UTF_8));
    return file;
  }

  @Test
  public void hashFilesRequireSupportedFormat() throws Exception {
    String hash = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    File valid = file("valid.hash", "# highfive-hash-format: 2\n# comment\n" + hash + " 1 test\n");
    HashFile baseline = HashFile.loadFrom(valid.getPath());
    assertEquals(1, baseline.compareTo(HashFile.loadFrom(valid.getPath()), "baseline", "live").getMatched());

    File legacy = file("legacy.hash", "# old header\n" + hash + " 1 test\n");
    InvalidHashFileException missing = assertThrows(InvalidHashFileException.class,
        () -> HashFile.loadFrom(legacy.getPath()));
    assertTrue(missing.getMessage().contains("Regenerate"));
    File unknown = file("unknown.hash", "# highfive-hash-format: 999\n");
    assertThrows(InvalidHashFileException.class, () -> HashFile.loadFrom(unknown.getPath()));
    File empty = file("empty.hash", "");
    assertThrows(InvalidHashFileException.class, () -> HashFile.loadFrom(empty.getPath()));
  }

  private Hasher row(String a, String b) throws Exception {
    Hasher hasher = new Hasher();
    hasher.startRow();
    hasher.apply(a == null ? null : a.getBytes(StandardCharsets.UTF_8));
    hasher.apply(b == null ? null : b.getBytes(StandardCharsets.UTF_8));
    return hasher;
  }

  private void checkDump(File file, HashConsumer writer, DumpFileType expectedType) throws Exception {
    try (HashConsumer w = writer) {
      w.consumeRow(1, row("a", "bc"));
    }
    DumpFileReader reader = new DumpFileReader(file);
    try {
      assertEquals(expectedType, reader.getMetadata().getType());
      assertEquals("test", reader.getMetadata().getTable());
      assertTrue(reader.next());
      assertEquals(1, reader.getRow());
      assertEquals(row("a", "bc").getOngoingHash(), reader.getHash());
      assertFalse(reader.next());
    } finally {
      reader.close();
    }
  }

  @Test
  public void allDumpWritersProduceReadableVersionedHeaders() throws Exception {
    File full = temp.newFile("full.dump");
    checkDump(full, new FullHashDumpWriter("test", full), DumpFileType.FULL);
    File range = temp.newFile("range.dump");
    checkDump(range, new RangeHashDumpWriter("test", range, 1, 2), DumpFileType.RANGED);
    File stepped = temp.newFile("stepped.dump");
    checkDump(stepped, new SteppedRangeHashDumpWriter("test", stepped, 1, 2, 1), DumpFileType.STEPPED);
  }

  @Test
  public void dumpComparisonDetectsFormerFieldBoundaryCollision() throws Exception {
    File full = temp.newFile("compare.dump");
    try (HashConsumer writer = new FullHashDumpWriter("test", full)) {
      writer.consumeRow(1, row("a", "bc"));
    }
    try (HashComparator comparator = new HashComparator("test", full, null)) {
      comparator.consumeRow(1, row("ab", "c"));
      assertFalse(comparator.getStatus().successful());
    }
    try (HashComparator comparator = new HashComparator("test", full, null)) {
      comparator.consumeRow(1, row("a", "bc"));
      comparator.consumeTable("test", false, false, 1);
      assertTrue(comparator.getStatus().successful());
    }
  }

  @Test
  public void dumpReaderRejectsLegacyAndUnknownVersions() throws Exception {
    File legacy = file("legacy.dump", "# table: test (whole table)\n");
    InvalidDumpFileException missing = assertThrows(InvalidDumpFileException.class, () -> new DumpFileReader(legacy));
    assertTrue(missing.getMessage().contains("Regenerate"));
    File unknown = file("unknown.dump", "# table: test (whole table) [highfive-hash-format: 999]\n");
    assertThrows(InvalidDumpFileException.class, () -> new DumpFileReader(unknown));
  }
}