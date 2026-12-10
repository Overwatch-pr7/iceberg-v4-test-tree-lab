package lab.v4tree.metrics;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardOpenOption;
import java.util.Map;
import org.apache.iceberg.metrics.CommitReport;
import org.apache.iceberg.metrics.CommitReportParser;
import org.apache.iceberg.metrics.MetricsReport;
import org.apache.iceberg.metrics.MetricsReporter;
import org.apache.iceberg.metrics.ScanReport;
import org.apache.iceberg.metrics.ScanReportParser;

/**
 * Iceberg MetricsReporter that appends every report as one JSON line to a file.
 *
 * <p>Iceberg emits two kinds of reports:
 *
 * <ul>
 *   <li>{@link ScanReport}: produced when a scan is planned. Contains planning duration, manifests
 *       scanned vs. skipped, data/delete files scanned vs. skipped, and bytes involved.
 *   <li>{@link CommitReport}: produced after a commit. Contains commit duration, attempts, and
 *       files/records added or removed.
 * </ul>
 *
 * <p>Iceberg's built-in LoggingMetricsReporter prints these as free-form text. This reporter uses
 * Iceberg's own JSON serializers (the same ones the REST catalog protocol uses) so the output is
 * machine-readable and stable.
 *
 * <p>Each line has the shape: {@code {"report_type": "scan"|"commit", "reported_at_ms": <epoch
 * ms>, "report": {...}}}
 *
 * <p>Enable it on a Spark catalog named {@code lab}:
 *
 * <pre>
 *   spark.sql.catalog.lab.metrics-reporter-impl  lab.v4tree.metrics.JsonLinesMetricsReporter
 *   spark.sql.catalog.lab.metrics-reporter.jsonl-path  /results/ground_truth/iceberg_metrics.jsonl
 * </pre>
 */
public class JsonLinesMetricsReporter implements MetricsReporter {

  /** Catalog property holding the output file path. */
  public static final String PATH_PROPERTY = "metrics-reporter.jsonl-path";

  private static final String DEFAULT_PATH = "/results/iceberg_metrics.jsonl";

  /** Shared lock: several reporter instances (one per catalog/table load) may write the file. */
  private static final Object WRITE_LOCK = new Object();

  // Stored as a String, not a Path: reporters can be serialized and Path is not Serializable.
  private String outputPath = DEFAULT_PATH;

  /** Called once by Iceberg with all catalog properties. */
  @Override
  public void initialize(Map<String, String> properties) {
    this.outputPath = properties.getOrDefault(PATH_PROPERTY, DEFAULT_PATH);
  }

  /** Called by Iceberg for every scan plan and every commit. */
  @Override
  public void report(MetricsReport report) {
    final String type;
    final String json;
    if (report instanceof ScanReport scanReport) {
      type = "scan";
      json = ScanReportParser.toJson(scanReport);
    } else if (report instanceof CommitReport commitReport) {
      type = "commit";
      json = CommitReportParser.toJson(commitReport);
    } else {
      return; // Unknown report type: ignore rather than fail the query.
    }

    String line =
        "{\"report_type\":\""
            + type
            + "\",\"reported_at_ms\":"
            + System.currentTimeMillis()
            + ",\"report\":"
            + json
            + "}\n";
    append(line);
  }

  /**
   * Appends one line to the output file. Errors are printed, never thrown: a metrics failure must
   * not fail the user's query or commit.
   */
  private void append(String line) {
    synchronized (WRITE_LOCK) {
      try {
        Path path = Paths.get(outputPath);
        Path parent = path.getParent();
        if (parent != null) {
          Files.createDirectories(parent);
        }
        Files.writeString(
            path,
            line,
            StandardCharsets.UTF_8,
            StandardOpenOption.CREATE,
            StandardOpenOption.APPEND);
      } catch (IOException e) {
        System.err.println("JsonLinesMetricsReporter: failed to write " + outputPath + ": " + e);
      }
    }
  }
}
