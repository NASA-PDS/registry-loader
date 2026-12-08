package gov.nasa.pds.harvest.binding;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.util.Properties;

public record Version(String value) {
  private static final String RESOURCE = "/bindings.property";
  private static final String KEY = "pds.ops.version";
  public Version() {
    this(load());
  }
  private static String load() {
    var props = new Properties();
    try (InputStream in = Version.class.getResourceAsStream(RESOURCE)) {
      if (in == null) {
        throw new IllegalStateException("Missing classpath resource: " + RESOURCE);
      }
      props.load(in);
      String val = props.getProperty(KEY);
      if (val == null || val.isBlank() || val.startsWith("${")) {
        throw new IllegalStateException(
            "Unresolved or missing property '" + KEY + "' in " + RESOURCE);
      }
      return val.trim();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read " + RESOURCE, e);
    }
  }
  public String value() {
    return Version.KEY;
  }
}
