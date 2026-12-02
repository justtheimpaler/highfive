package highfive.commands.consumer;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.io.File;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;

import highfive.commands.consumer.DumpFileReader.DumpFileType;
import highfive.commands.consumer.HashConsumer.ExecutionStatus;
import highfive.model.Hasher;

public class HashComparatorTest {

  @TempDir
  Path temp;

  private Hasher row(String value) throws Exception {
    Hasher hasher = new Hasher();
    hasher.startRow();
    hasher.apply(value.getBytes(StandardCharsets.UTF_8));
    return hasher;
  }

  private File baseline(DumpFileType type) throws Exception {
    File file = Files.createTempFile(temp, "baseline-", ".dump").toFile();
    HashConsumer writer;
    switch (type) {
    case FULL:
      writer = new FullHashDumpWriter("test", file);
      break;
    case RANGED:
      writer = new RangeHashDumpWriter("test", file, 1, 1);
      break;
    case STEPPED:
      writer = new SteppedRangeHashDumpWriter("test", file, 1, 1, 1);
      break;
    default:
      throw new IllegalArgumentException("Unsupported dump type: " + type);
    }
    try (HashConsumer w = writer) {
      w.consumeRow(1, row("same"), false, false);
    }
    return file;
  }

  private static Stream<Arguments> cases(DumpFileType... types) {
    return Arrays.stream(types).flatMap(type -> Stream.of(
        Arguments.of(type, true, false), Arguments.of(type, false, true), Arguments.of(type, true, true)));
  }

  private static Stream<Arguments> reliabilityCases() {
    return cases(DumpFileType.values());
  }

  private static Stream<Arguments> partialCases() {
    return cases(DumpFileType.RANGED, DumpFileType.STEPPED);
  }

  private void assertReliabilityFailure(HashComparator comparator, boolean failed) {
    assertFalse(comparator.getStatus().successful());
    assertTrue(comparator.getStatus().getMessage().contains("test"));
    assertTrue(comparator.getStatus().getMessage().contains(failed ? "failed to read" : "non-deterministic"));
  }

  @ParameterizedTest
  @MethodSource("reliabilityCases")
  public void rejectsUnreliableRows(DumpFileType type, boolean nonDeterministic, boolean failed) throws Exception {
    try (HashComparator comparator = new HashComparator("test", baseline(type), null)) {
      assertFalse(comparator.consumeRow(1, row("same"), nonDeterministic, failed));
      assertReliabilityFailure(comparator, failed);
      ExecutionStatus failure = comparator.getStatus();
      comparator.consumeTable("test", false, false, 1);
      assertSame(failure, comparator.getStatus());
    }
  }

  @ParameterizedTest
  @MethodSource("reliabilityCases")
  public void rejectsUnreliableTableCompletion(DumpFileType type, boolean nonDeterministic, boolean failed)
      throws Exception {
    try (HashComparator comparator = new HashComparator("test", baseline(type), null)) {
      assertTrue(comparator.consumeRow(1, row("same"), false, false));
      comparator.consumeTable("test", nonDeterministic, failed, 1);
      assertReliabilityFailure(comparator, failed);
    }
  }

  @ParameterizedTest
  @MethodSource("partialCases")
  public void lateRowFlagsOverridePartialSuccess(DumpFileType type, boolean nonDeterministic, boolean failed)
      throws Exception {
    try (HashComparator comparator = new HashComparator("test", baseline(type), null)) {
      comparator.consumeRow(1, row("same"), false, false);
      assertFalse(comparator.consumeRow(2, row("unused"), false, false));
      assertTrue(comparator.getStatus().successful());
      assertFalse(comparator.consumeRow(3, row("unused"), nonDeterministic, failed));
      assertReliabilityFailure(comparator, failed);
    }
  }

  @ParameterizedTest
  @MethodSource("partialCases")
  public void lateTableFlagsOverridePartialSuccess(DumpFileType type, boolean nonDeterministic, boolean failed)
      throws Exception {
    try (HashComparator comparator = new HashComparator("test", baseline(type), null)) {
      comparator.consumeRow(1, row("same"), false, false);
      comparator.consumeRow(2, row("unused"), false, false);
      assertTrue(comparator.getStatus().successful());
      comparator.consumeTable("test", nonDeterministic, failed, 2);
      assertReliabilityFailure(comparator, failed);
    }
  }

  @ParameterizedTest
  @EnumSource(DumpFileType.class)
  public void reliableMatchingDumpsStillSucceed(DumpFileType type) throws Exception {
    try (HashComparator comparator = new HashComparator("test", baseline(type), null)) {
      assertTrue(comparator.consumeRow(1, row("same"), false, false));
      comparator.consumeTable("test", false, false, 1);
      assertTrue(comparator.getStatus().successful());
    }
  }

  @Test
  public void preservesExistingMismatchFailure() throws Exception {
    try (HashComparator comparator = new HashComparator("test", baseline(DumpFileType.FULL), null)) {
      assertFalse(comparator.consumeRow(1, row("different"), false, false));
      ExecutionStatus failure = comparator.getStatus();
      assertFalse(failure.successful());
      assertFalse(comparator.consumeRow(2, row("unused"), true, true));
      comparator.consumeTable("test", true, true, 2);
      assertSame(failure, comparator.getStatus());
    }
  }
}
