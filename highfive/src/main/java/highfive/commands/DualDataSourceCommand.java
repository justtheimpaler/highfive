package highfive.commands;

import java.io.IOException;
import java.security.NoSuchAlgorithmException;
import java.sql.SQLException;

import highfive.exceptions.CouldNotCopyDataException;
import highfive.exceptions.CouldNotHashException;
import highfive.exceptions.InvalidConfigurationException;
import highfive.exceptions.InvalidHashFileException;
import highfive.exceptions.InvalidSchemaException;
import highfive.exceptions.UnsupportedDatabaseTypeException;
import highfive.model.DataSource;

public abstract class DualDataSourceCommand extends DataSourceCommand {

  protected DataSource ds2;

  public DualDataSourceCommand(final String commandName, final String datasourceName1, final String datasourceName2)
      throws InvalidConfigurationException, SQLException, UnsupportedDatabaseTypeException {
    super(commandName, datasourceName1);
    initializeDestination(datasourceName2);
  }

  protected DualDataSourceCommand(final String commandName, final DataSource source, final String datasourceName2)
      throws InvalidConfigurationException, SQLException, UnsupportedDatabaseTypeException {
    super(commandName, source);
    initializeDestination(datasourceName2);
  }

  private void initializeDestination(final String datasourceName2)
      throws InvalidConfigurationException, SQLException, UnsupportedDatabaseTypeException {
    try {
      this.ds2 = DataSource.load(datasourceName2);
    } catch (InvalidConfigurationException | SQLException | UnsupportedDatabaseTypeException | RuntimeException
        | Error e) {
      try {
        this.ds.close();
      } catch (SQLException | RuntimeException | Error cleanupError) {
        if (cleanupError != e) {
          e.addSuppressed(cleanupError);
        }
      }
      throw e;
    }
  }

  @Override
  public final int run() throws SQLException, UnsupportedDatabaseTypeException, InvalidSchemaException,
      NoSuchAlgorithmException, CouldNotHashException, IOException, InvalidHashFileException, CouldNotCopyDataException,
      InvalidConfigurationException {

    try (DualDataSourceCommand command = this) {
      this.ds.show("Source Datasource");
      info(" ");
      this.ds2.show("Destination Datasource", true);
      info(" ");
      return this.execute();
    }

  }

  @Override
  public void close() throws SQLException {
    try (DataSource source = this.ds; DataSource destination = this.ds2) {
      // Try-with-resources closes both, preserving any additional cleanup failure.
    }
  }

}
