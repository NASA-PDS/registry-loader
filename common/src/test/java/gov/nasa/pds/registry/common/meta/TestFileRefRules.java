package gov.nasa.pds.registry.common.meta;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import gov.nasa.pds.registry.common.meta.cfg.FileRefRule;

public class TestFileRefRules {
  private static final String BASE_URL = "https://example.org/bundle";

  /** Keeps the label info so that the test can read the file reference. */
  private static class LabelMetadata extends Metadata {
    private Map<?, ?> labelInfo;

    LabelMetadata() {
      super("urn:nasa:pds:test", "1.0", "Product_Document", "Test", null);
    }

    @Override
    public void setLabelInfo(Object labelMetadata) {
      this.labelInfo = (Map<?, ?>) labelMetadata;
    }
  }

  /** Uses the path separator of the operating system, so it covers "C:\..." on Windows. */
  @Test
  void nativePathPrefixIsReplaced(@TempDir Path tempDir) throws Exception {
    assertEquals(BASE_URL + "/data/a.xml", extractFileRef(tempDir, tempDir.toString()));
  }

  @Test
  void forwardSlashPrefixIsReplaced(@TempDir Path tempDir) throws Exception {
    String prefix = tempDir.toString().replace(File.separatorChar, '/');
    assertEquals(BASE_URL + "/data/a.xml", extractFileRef(tempDir, prefix));
  }

  @Test
  void windowsPrefixIsConvertedToUriPath() {
    assertEquals("/C:/pds/my bundle", FileMetadataExtractor.toUriPath("C:\\pds\\my bundle"));
    assertEquals("/C:/pds/data/", FileMetadataExtractor.toUriPath("C:\\pds\\data/"));
    assertEquals("/C:/pds/data", FileMetadataExtractor.toUriPath("C:/pds/data"));
    assertEquals("//server/share/data", FileMetadataExtractor.toUriPath("\\\\server\\share\\data"));
  }

  @Test
  void otherPrefixesAreUnchanged() {
    assertEquals("/C:/pds/data", FileMetadataExtractor.toUriPath("/C:/pds/data"));
    assertEquals("/data/pds", FileMetadataExtractor.toUriPath("/data/pds"));
    assertEquals("/data/a\\b", FileMetadataExtractor.toUriPath("/data/a\\b"));
    assertEquals("", FileMetadataExtractor.toUriPath(""));
  }

  private static String extractFileRef(Path dir, String prefix) throws Exception {
    Path label = Files.createDirectories(dir.resolve("data")).resolve("a.xml");
    Files.writeString(label, "<Product/>");

    FileRefRule rule = new FileRefRule();
    rule.prefix = prefix;
    rule.replacement = BASE_URL;

    FileMetadataExtractor extractor = new FileMetadataExtractor();
    extractor.setProcessDataFiles(false);
    LabelMetadata meta = new LabelMetadata();
    extractor.extract(label.toFile(), meta, List.of(rule));
    return (String) meta.labelInfo.get("ops:file_ref");
  }
}
