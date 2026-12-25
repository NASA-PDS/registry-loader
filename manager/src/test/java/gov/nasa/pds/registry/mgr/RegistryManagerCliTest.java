package gov.nasa.pds.registry.mgr;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import gov.nasa.pds.registry.mgr.cmd.data.DeleteDataCmd;
import gov.nasa.pds.registry.mgr.cmd.data.ExportDataCmd;
import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.PrintStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.apache.commons.cli.CommandLine;
import org.apache.commons.cli.DefaultParser;
import org.apache.commons.cli.Options;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class RegistryManagerCliTest {
  private static final String UNREADABLE_AUTH = "missing-test-auth.properties";
  private static final String SAMPLE_ID = "urn:test:product::1.0";

  @TempDir Path directory;

  @Test
  void deleteHelpListsOnlySupportedSelectors() {
    String help = captureOutput(() -> new DeleteDataCmd().printHelp());
    assertTrue(hasHelpOption(help, "lidvid"), help);
    assertTrue(hasHelpOption(help, "packageId"), help);
    assertFalse(hasHelpOption(help, "lid"), help);
    assertFalse(hasHelpOption(help, "all"), help);
  }

  @Test
  void deleteHelpWorksBeforeAccessingRegistryConfiguration() throws Exception {
    CliResult result = runDelete("-help");
    assertEquals(0, result.exitCode(), result.output());
    assertTrue(result.output().contains("Usage: registry-manager delete-data"), result.output());
    assertFalse(result.output().contains(UNREADABLE_AUTH), result.output());
  }

  @ParameterizedTest
  @ValueSource(strings = {"lid", "all"})
  void deleteRejectsUnsupportedSelectorBeforeAccessingRegistryConfiguration(String selector)
      throws Exception {
    assertRejected("Unrecognized option: -" + selector, unsupportedSelector(selector));
  }

  @ParameterizedTest
  @ValueSource(strings = {"lid", "all"})
  void supportedSelectorDoesNotMaskUnsupportedSelector(String selector) throws Exception {
    List<String> options = new ArrayList<>(List.of("-packageId", "test-package"));
    options.addAll(List.of(unsupportedSelector(selector)));
    assertRejected("Unrecognized option: -" + selector, options.toArray(String[]::new));
  }

  @Test
  void bareLidIsNotTreatedAsALogFileOption() throws Exception {
    assertRejected("Missing argument for option: lid", "-lid", "-lidvid", SAMPLE_ID);
  }

  @Test
  void deleteCommandAlsoRejectsUnsupportedSelectorsWhenCalledDirectly() throws Exception {
    CommandLine line =
        parseSharedOptions(
            "-all", "-lidvid", SAMPLE_ID, "-registry", registryLocation(), "-auth", authLocation());
    var command = new DeleteDataCmd();
    var error = assertThrows(IllegalArgumentException.class, () -> command.run(line));
    assertEquals("Unrecognized option: -all", error.getMessage());
  }

  @Test
  void deleteRequiresASelectorBeforeAccessingRegistryConfiguration() throws Exception {
    assertRejected("One of the following options is required: -lidvid, -packageId");
  }

  @Test
  void deleteRejectsBothSupportedSelectorsBeforeAccessingRegistryConfiguration() throws Exception {
    assertRejected(
        "Only one of the following options may be used: -lidvid, -packageId",
        "-lidvid",
        SAMPLE_ID,
        "-packageId",
        "test-package");
  }

  @ParameterizedTest
  @ValueSource(strings = {"lidvid", "packageId"})
  void supportedSelectorsAndSharedOptionsStillParse(String selector) throws Exception {
    CommandLine line =
        parseSharedOptions(
            "delete-data",
            "-" + selector,
            SAMPLE_ID,
            "-registry",
            registryLocation(),
            "-auth",
            authLocation(),
            "-v",
            "WARN",
            "-l",
            "test.log");

    assertEquals(List.of("delete-data"), line.getArgList());
    assertEquals(SAMPLE_ID, line.getOptionValue(selector));
    assertEquals(registryLocation(), line.getOptionValue("registry"));
    assertEquals(authLocation(), line.getOptionValue("auth"));
    assertEquals("WARN", line.getOptionValue("v"));
    assertEquals("test.log", line.getOptionValue("l"));
  }

  @Test
  void exportDataStillSelectsAllWithSharedOptions() throws Exception {
    CommandLine line =
        parseSharedOptions(
            "-all",
            "-file",
            directory.resolve("out.json").toString(),
            "-registry",
            registryLocation(),
            "-auth",
            authLocation());

    // ExportDataCmd is not currently registered in the dispatcher. Exercise its existing
    // filter handling directly, stopping at the deliberately missing local auth file.
    String output =
        captureOutput(
            () -> assertThrows(FileNotFoundException.class, () -> new ExportDataCmd().run(line)));
    assertTrue(output.contains("Export all documents"), output);
    assertFalse(Files.exists(directory.resolve("out.json")));
  }

  private void assertRejected(String message, String... arguments) throws Exception {
    CliResult result = runDelete(arguments);
    assertEquals(1, result.exitCode(), result.output());
    assertTrue(result.output().contains("[ERROR] " + message), result.output());
    assertFalse(result.output().contains(UNREADABLE_AUTH), result.output());
  }

  private CliResult runDelete(String... arguments) throws Exception {
    Path output = directory.resolve("output.txt");
    String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
    String classpath =
        System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
    // An attempted connection must fail on local inputs before any client can be opened.
    List<String> command =
        new ArrayList<>(
            List.of(
                java,
                "-cp",
                classpath,
                RegistryManagerMain.class.getName(),
                "delete-data",
                "-registry",
                registryLocation(),
                "-auth",
                authLocation(),
                "-l",
                directory.resolve("manager.log").toString()));
    command.addAll(List.of(arguments));
    Process process =
        new ProcessBuilder(command)
            .redirectErrorStream(true)
            .redirectOutput(output.toFile())
            .start();
    try {
      assertTrue(process.waitFor(30, TimeUnit.SECONDS), "registry-manager timed out");
      return new CliResult(process.exitValue(), Files.readString(output));
    } finally {
      if (process.isAlive()) {
        process.destroyForcibly();
      }
    }
  }

  private String registryLocation() {
    return directory.resolve("missing-registry.xml").toUri().toString();
  }

  private String authLocation() {
    return directory.resolve(UNREADABLE_AUTH).toString();
  }

  private static CommandLine parseSharedOptions(String... args) throws Exception {
    // Use the dispatcher's real registrations without invoking any commands.
    var field = RegistryManagerCli.class.getDeclaredField("options");
    field.setAccessible(true);
    return new DefaultParser().parse((Options) field.get(new RegistryManagerCli()), args);
  }

  private static String[] unsupportedSelector(String name) {
    return name.equals("lid") ? new String[] {"-lid", "urn:test:product"} : new String[] {"-all"};
  }

  private static boolean hasHelpOption(String help, String name) {
    return Pattern.compile("(?m)^\\h+-" + Pattern.quote(name) + "(?=\\h|$)").matcher(help).find();
  }

  private static String captureOutput(Runnable action) {
    var bytes = new ByteArrayOutputStream();
    PrintStream original = System.out;
    try (var output = new PrintStream(bytes, true, StandardCharsets.UTF_8)) {
      System.setOut(output);
      action.run();
    } finally {
      System.setOut(original);
    }
    return bytes.toString(StandardCharsets.UTF_8);
  }

  private record CliResult(int exitCode, String output) {}
}
