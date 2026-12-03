package highfive.commands;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doNothing;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;

import java.sql.SQLException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import highfive.exceptions.InvalidConfigurationException;
import highfive.exceptions.UnsupportedDatabaseTypeException;
import highfive.model.DataSource;

public class CommandLifecycleTest {

  private DataSourceCommand command(boolean dual) throws Exception {
    DataSourceCommand command = dual ? mock(CopyCommand.class, CALLS_REAL_METHODS)
        : mock(DataSourceCommand.class, CALLS_REAL_METHODS);
    command.ds = mock(DataSource.class);
    if (dual) {
      ((DualDataSourceCommand) command).ds2 = mock(DataSource.class);
    }
    doNothing().when(command).info(anyString());
    doReturn(7).when(command).execute();
    return command;
  }

  private void assertClosed(DataSourceCommand command) throws Exception {
    verify(command.ds).close();
    if (command instanceof DualDataSourceCommand) {
      verify(((DualDataSourceCommand) command).ds2).close();
    }
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void successfulRunClosesAllDatasources(boolean dual) throws Exception {
    DataSourceCommand command = command(dual);
    assertEquals(7, command.run());
    assertClosed(command);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void executionFailureClosesAllDatasourcesAndPreservesException(boolean dual) throws Exception {
    DataSourceCommand command = command(dual);
    SQLException failure = new SQLException("execution failed");
    doThrow(failure).when(command).execute();
    assertSame(failure, assertThrows(SQLException.class, command::run));
    assertClosed(command);
  }

  @ParameterizedTest
  @ValueSource(booleans = {false, true})
  public void displayFailureStillClosesAllDatasources(boolean dual) throws Exception {
    DataSourceCommand command = command(dual);
    RuntimeException failure = new IllegalStateException("display failed");
    doThrow(failure).when(command.ds).show(anyString());
    assertSame(failure, assertThrows(IllegalStateException.class, command::run));
    assertClosed(command);
  }

  @Test
  public void cleanupFailureDoesNotPreventOtherDatasourceFromClosing() throws Exception {
    DualDataSourceCommand command = (DualDataSourceCommand) command(true);
    SQLException destination = new SQLException("destination close failed");
    SQLException source = new SQLException("source close failed");
    doThrow(destination).when(command.ds2).close();
    doThrow(source).when(command.ds).close();
    assertSame(destination, assertThrows(SQLException.class, command::run));
    assertSame(source, destination.getSuppressed()[0]);
    assertClosed(command);
  }

  @Test
  public void executionFailureKeepsBothCleanupFailuresSuppressed() throws Exception {
    DualDataSourceCommand command = (DualDataSourceCommand) command(true);
    SQLException failure = new SQLException("execution failed");
    SQLException destination = new SQLException("destination close failed");
    SQLException source = new SQLException("source close failed");
    doThrow(failure).when(command).execute();
    doThrow(destination).when(command.ds2).close();
    doThrow(source).when(command.ds).close();
    assertSame(failure, assertThrows(SQLException.class, command::run));
    assertSame(destination, failure.getSuppressed()[0]);
    assertSame(source, destination.getSuppressed()[0]);
    assertClosed(command);
  }

  private static class FailingDestinationCommand extends DualDataSourceCommand {
    FailingDestinationCommand(DataSource source)
        throws InvalidConfigurationException, SQLException, UnsupportedDatabaseTypeException {
      super("test", source, "invalid-datasource-name");
    }

    @Override
    public int execute() {
      return 0;
    }
  }

  @Test
  public void failedDestinationInitializationClosesSource() throws Exception {
    DataSource source = mock(DataSource.class);
    assertThrows(InvalidConfigurationException.class, () -> new FailingDestinationCommand(source));
    verify(source).close();
  }

  @Test
  public void failedDestinationInitializationPreservesCleanupFailure() throws Exception {
    DataSource source = mock(DataSource.class);
    SQLException cleanup = new SQLException("source close failed");
    doThrow(cleanup).when(source).close();
    InvalidConfigurationException failure = assertThrows(InvalidConfigurationException.class,
        () -> new FailingDestinationCommand(source));
    assertSame(cleanup, failure.getSuppressed()[0]);
    verify(source).close();
  }
}