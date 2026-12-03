package highfive.model;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;

import java.io.InputStream;
import java.net.URL;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.Collections;
import java.util.Enumeration;
import java.util.jar.JarEntry;
import java.util.jar.JarOutputStream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

public class DriverClassLoaderTest {

  @TempDir
  Path temp;

  public static class SelfRegisteredDriver extends DataSourceLifecycleTest.TestDriver {
    static {
      try {
        DriverManager.registerDriver(new SelfRegisteredDriver());
      } catch (SQLException e) {
        throw new ExceptionInInitializerError(e);
      }
    }

    public static int registrationCount() {
      int count = 0;
      Enumeration<Driver> drivers = DriverManager.getDrivers();
      while (drivers.hasMoreElements()) {
        if (drivers.nextElement().getClass().getClassLoader() == SelfRegisteredDriver.class.getClassLoader()) {
          count++;
        }
      }
      return count;
    }
  }

  private static class TestLoader extends DriverClassLoader {
    TestLoader(URL jar) {
      super(new URL[] {jar}, DriverClassLoaderTest.class.getClassLoader());
    }

    Class<?> initializeDriver() throws Exception {
      String name = SelfRegisteredDriver.class.getName();
      super.findClass(name);
      return Class.forName(name, true, this);
    }
  }

  private URL driverJar() throws Exception {
    Path jar = temp.resolve("self-registering-driver.jar");
    String resource = SelfRegisteredDriver.class.getName().replace('.', '/') + ".class";
    try (JarOutputStream output = new JarOutputStream(Files.newOutputStream(jar));
        InputStream input = SelfRegisteredDriver.class.getClassLoader().getResourceAsStream(resource)) {
      output.putNextEntry(new JarEntry(resource));
      byte[] buffer = new byte[4096];
      int count;
      while ((count = input.read(buffer)) != -1) {
        output.write(buffer, 0, count);
      }
      output.closeEntry();
    }
    return jar.toUri().toURL();
  }

  private int registrations(Class<?> driver) throws Exception {
    return (Integer) driver.getMethod("registrationCount").invoke(null);
  }

  @Test
  public void closeRemovesSelfRegistrationsButKeepsUnrelatedApplicationDrivers() throws Exception {
    Driver unrelated = mock(Driver.class);
    DriverManager.registerDriver(unrelated);
    try (TestLoader loader = new TestLoader(driverJar())) {
      Class<?> driver = loader.initializeDriver();
      assertEquals(1, registrations(driver));
      loader.close();
      loader.close();
      assertEquals(0, registrations(driver));
      assertTrue(Collections.list(DriverManager.getDrivers()).contains(unrelated));
    } finally {
      DriverManager.deregisterDriver(unrelated);
    }
  }

  @Test
  public void closingOneLoaderDoesNotDeregisterAnotherLoadersDrivers() throws Exception {
    URL jar = driverJar();
    try (TestLoader first = new TestLoader(jar); TestLoader second = new TestLoader(jar)) {
      Class<?> firstDriver = first.initializeDriver();
      Class<?> secondDriver = second.initializeDriver();
      assertEquals(1, registrations(firstDriver));
      assertEquals(1, registrations(secondDriver));
      first.close();
      assertEquals(0, registrations(firstDriver));
      assertEquals(1, registrations(secondDriver));
      second.close();
      assertEquals(0, registrations(secondDriver));
    }
  }
}