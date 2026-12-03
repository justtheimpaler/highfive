package highfive.commands;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;

import highfive.commands.consumer.HashFileWriter;
import highfive.exceptions.CouldNotHashException;
import highfive.exceptions.InvalidConfigurationException;
import highfive.exceptions.InvalidHashFileException;
import highfive.exceptions.InvalidSchemaException;
import highfive.exceptions.UnsupportedDatabaseTypeException;
import highfive.model.HashFile;
import highfive.model.HashFile.ComparisonResult;

public class VerifyCommand extends GenericHashCommand {

  private String baselineFile;

  public VerifyCommand(final String datasourceName, final String baselineFile)
      throws InvalidConfigurationException, SQLException, UnsupportedDatabaseTypeException {
    super("Verify", datasourceName);
    this.baselineFile = baselineFile;
  }

  @Override
  public int execute()
      throws FileNotFoundException, IOException, InvalidHashFileException, NoSuchAlgorithmException, SQLException,
      UnsupportedDatabaseTypeException, InvalidSchemaException, CouldNotHashException, InvalidConfigurationException {

    Path output = Paths.get(ds.getHashFileName()).toAbsolutePath();
    Path baseline = Paths.get(this.baselineFile).toAbsolutePath();
    // Path normalization catches spelling aliases; file identity also catches links.
    if (output.normalize().equals(baseline.normalize())
        || (Files.exists(output) && Files.exists(baseline) && Files.isSameFile(output, baseline))) {
      throw new InvalidConfigurationException(
          "Cannot verify the schema against itself -- please specify a different baseline hash file.");
    }

    HashFile existing = HashFile.loadFrom(this.baselineFile);
    HashFile hashFile;

    try (HashFileWriter hw = new HashFileWriter(this.ds)) {
      super.hashOneSchema(hw);
      hw.complete();
      info("  Data hashes generated to: " + this.ds.getHashFileName());
      hashFile = hw.getHashFile();
    } catch (Exception e) {
      e.printStackTrace(System.out);
      throw new CouldNotHashException(e.getMessage());
    }

    info(" ");
    info("Verifying hashes:");

    ComparisonResult result = existing.compareTo(hashFile, "baseline hash file", "live database");
    for (String err : result.getErrors()) {
      error("  - " + err);
    }
    int matched = result.getMatched();
    if (result.getErrors().isEmpty()) {
      info("  All data hashes match (" + matched + " " + (matched == 1 ? "table" : "tables")
          + ") -- The verification succeeded"
          + (result.isNonDeterministic()
              ? ", although with warnings, since the hashing ordering was non-deterministic in the source and/or the target databases"
              : "")
          + ".");
      return 0;
    } else {
      int m = result.getErrors().size();
      error("  A total of " + matched + " table(s) matched and there " + (m == 1 ? "was" : "were") + " " + m
          + " mismatching " + (m == 1 ? "hash" : "hashes") + " -- The verification failed"
          + (result.isNonDeterministic()
              ? ", although with warnings, since the hashing ordering was non-deterministic in the source and/or the target databases"
              : "")
          + ".");
      return 1;
    }

  }

}
