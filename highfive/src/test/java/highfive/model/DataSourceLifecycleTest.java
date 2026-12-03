package highfive.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.CALLS_REAL_METHODS;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.lang.reflect.Field;
import java.net.URLClassLoader;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Properties;
import java.util.jar.JarOutputStream;
import java.util.logging.Logger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import highfive.exceptions.UnsupportedDatabaseTypeException;

public class DataSourceLifecycleTest {

  @TempDir
  Path temp;
  private Connection connection;
  private DatabaseMetaData metadata;
  private Path jar;

  public static class TestDriver implements Driver {
    static Connection connection;
    static SQLException connectionFailure;

    public TestDriver() {
    }

    @Override
    public Connection connect(String url, Properties properties) throws SQLException {
      if (!acceptsURL(url)) {
        return null;
      }
      if (connectionFailure != null) {
        throw connectionFailure;
      }
      return connection;
    }

    @Override
    public boolean acceptsURL(String url) {
      return "jdbc:highfive-lifecycle:test".equals(url);
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties properties) {
      return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion() {
      return 1;
    }

    @Override
    public int getMinorVersion() {
      return 0;
    }

    @Override
    public boolean jdbcCompliant() {
      return false;
    }

    @Override
    public Logger getParentLogger() {
      return Logger.getLogger(TestDriver.class.getName());
    }
  }

  @BeforeEach
  public void prepareDriver() throws Exception {
    connection = mock(Connection.class);
    metadata = mock(DatabaseMetaData.class);
    when(connection.getMetaData()).thenReturn(metadata);
    when(metadata.getDatabaseProductName()).thenReturn("PostgreSQL");
    when(metadata.getDatabaseProductVersion()).thenReturn("test");
    TestDriver.connection = connection;
    TestDriver.connectionFailure = null;
    jar = temp.resolve("driver.jar");
    try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jar))) {
      // The parent classloader provides TestDriver; no external driver is needed.
    }
  }

  @AfterEach
  public void resetDriver() {
    TestDriver.connection = null;
    TestDriver.connectionFailure = null;
  }

  private DataSource open(String driverClass) throws Exception {
    return new DataSource("test", jar.toString(), driverClass, "jdbc:highfive-lifecycle:test", "test", "", null,
        "public", null, null, 100, true, new TableFilter(Collections.emptySet()),
        new ColumnFilter(Collections.emptySet()), null, null, HashingSlice.parse(null), false, 100, new TypeSolver(),
        new LinkedHashMap<>());
  }

  private static List<Driver> drivers() {
    return Collections.list(DriverManager.getDrivers());
  }

  private static void set(DataSource ds, String name, Object value) throws Exception {
    Field field = DataSource.class.getDeclaredField(name);
    field.setAccessible(true);
    field.set(ds, value);
  }

  @Test
  public void closeReleasesConnectionAndOwnedDriverOnlyOnce() throws Exception {
    List<Driver> before = drivers();
    try (DataSource ds = open(TestDriver.class.getName())) {
      assertEquals(before.size() + 1, drivers().size());
      assertSame(connection, ds.getConnection());
      ds.close();
      ds.close();
      assertNull(ds.getConnection());
      assertEquals(before, drivers());
    }
    verify(connection, times(1)).close();
  }

  @Test
  public void connectionFailureDeregistersOwnedDriver() throws Exception {
    List<Driver> before = drivers();
    SQLException failure = new SQLException("connection failed");
    TestDriver.connectionFailure = failure;
    assertSame(failure, assertThrows(SQLException.class, () -> open(TestDriver.class.getName())));
    assertEquals(before, drivers());
  }

  @Test
  public void metadataFailureClosesConnectionAndDeregistersDriver() throws Exception {
    List<Driver> before = drivers();
    SQLException failure = new SQLException("metadata failed");
    when(connection.getMetaData()).thenThrow(failure);
    assertSame(failure, assertThrows(SQLException.class, () -> open(TestDriver.class.getName())));
    verify(connection).close();
    assertEquals(before, drivers());
  }

  @Test
  public void unsupportedDialectClosesConnectionAndDeregistersDriver() throws Exception {
    List<Driver> before = drivers();
    when(metadata.getDatabaseProductName()).thenReturn("Unsupported database");
    assertThrows(UnsupportedDatabaseTypeException.class, () -> open(TestDriver.class.getName()));
    verify(connection).close();
    assertEquals(before, drivers());
  }

  @Test
  public void driverLoadingFailurePreservesCauseAndRegistrationState() throws Exception {
    List<Driver> before = drivers();
    SQLException failure = assertThrows(SQLException.class, () -> open("missing.Driver"));
    assertTrue(failure.getCause() instanceof ClassNotFoundException);
    assertEquals(before, drivers());
  }

  @Test
  public void initializationFailureKeepsCleanupFailureSuppressed() throws Exception {
    List<Driver> before = drivers();
    SQLException failure = new SQLException("metadata failed");
    SQLException cleanup = new SQLException("close failed");
    when(connection.getMetaData()).thenThrow(failure);
    doThrow(cleanup).when(connection).close();
    assertSame(failure, assertThrows(SQLException.class, () -> open(TestDriver.class.getName())));
    assertSame(cleanup, failure.getSuppressed()[0]);
    assertEquals(before, drivers());
  }

  @Test
  public void cleanupContinuesAfterConnectionFailureAndSuppressesLoaderFailure() throws Exception {
    DataSource ds = mock(DataSource.class, CALLS_REAL_METHODS);
    URLClassLoader loader = mock(URLClassLoader.class);
    Driver driver = new DriverShim(mock(Driver.class));
    DriverManager.registerDriver(driver);
    set(ds, "conn", connection);
    set(ds, "driverClassLoader", loader);
    set(ds, "registeredDriver", driver);
    SQLException failure = new SQLException("connection close failed");
    IOException cleanup = new IOException("loader close failed");
    doThrow(failure).when(connection).close();
    doThrow(cleanup).when(loader).close();
    try {
      assertSame(failure, assertThrows(SQLException.class, ds::close));
      assertSame(cleanup, failure.getSuppressed()[0]);
      assertTrue(!drivers().contains(driver));
      ds.close();
      verify(connection, times(1)).close();
      verify(loader, times(1)).close();
    } finally {
      DriverManager.deregisterDriver(driver);
    }
  }

  @Test
  public void classloaderOnlyFailureIsReportedAsSQLException() throws Exception {
    DataSource ds = mock(DataSource.class, CALLS_REAL_METHODS);
    URLClassLoader loader = mock(URLClassLoader.class);
    set(ds, "driverClassLoader", loader);
    IOException failure = new IOException("loader close failed");
    doThrow(failure).when(loader).close();
    assertSame(failure, assertThrows(SQLException.class, ds::close).getCause());
    ds.close();
    verify(loader, times(1)).close();
  }
}