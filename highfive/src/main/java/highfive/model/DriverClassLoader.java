package highfive.model;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.InvocationTargetException;
import java.net.URL;
import java.net.URLClassLoader;

class DriverClassLoader extends URLClassLoader {

  private boolean closed;

  DriverClassLoader(URL[] urls, ClassLoader parent) {
    super(urls, parent);
  }

  private void deregisterDrivers() throws Exception {
    String name = DriverCleanup.class.getName();
    Class<?> cleanup = findLoadedClass(name);
    if (cleanup == null) {
      // DriverManager filters registrations by the caller's classloader. Define
      // this bridge locally rather than delegating it to the application loader.
      try (InputStream input = DriverCleanup.class.getResourceAsStream("DriverCleanup.class")) {
        if (input == null) {
          throw new IOException("Could not load the JDBC driver cleanup bridge.");
        }
        ByteArrayOutputStream output = new ByteArrayOutputStream();
        byte[] buffer = new byte[4096];
        int count;
        while ((count = input.read(buffer)) != -1) {
          output.write(buffer, 0, count);
        }
        byte[] bytes = output.toByteArray();
        cleanup = defineClass(name, bytes, 0, bytes.length);
      }
    }
    try {
      cleanup.getMethod("deregisterDrivers").invoke(null);
    } catch (InvocationTargetException e) {
      Throwable cause = e.getCause();
      if (cause instanceof Error) {
        throw (Error) cause;
      }
      if (cause instanceof Exception) {
        throw (Exception) cause;
      }
      throw e;
    }
  }

  @Override
  public synchronized void close() throws IOException {
    if (closed) {
      return;
    }
    closed = true;
    Throwable failure = null;
    try {
      deregisterDrivers();
    } catch (Exception | Error e) {
      failure = e;
    }
    try {
      super.close();
    } catch (IOException | RuntimeException | Error e) {
      if (failure == null) {
        failure = e;
      } else if (failure != e) {
        failure.addSuppressed(e);
      }
    }
    if (failure instanceof IOException) {
      throw (IOException) failure;
    } else if (failure instanceof RuntimeException) {
      throw (RuntimeException) failure;
    } else if (failure instanceof Error) {
      throw (Error) failure;
    } else if (failure != null) {
      throw new IOException("Could not deregister JDBC drivers.", failure);
    }
  }
}