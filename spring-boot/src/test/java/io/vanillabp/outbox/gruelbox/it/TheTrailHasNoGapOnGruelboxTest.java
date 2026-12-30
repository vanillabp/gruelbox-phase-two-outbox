package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.regex.Pattern;

import javax.sql.DataSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.support.TransactionTemplate;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.AppenderBase;
import io.vanillabp.integration.spi.PhaseTwoCall;
import io.vanillabp.integration.spi.PhaseTwoOutbox;
import io.vanillabp.integration.spi.observability.DebugTrail;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.outbox.gruelbox.GruelboxPhaseTwoOutboxAutoConfiguration;
import io.vanillabp.spi.process.ProcessService;

/**
 * Holds that a reader can follow an action through this store without a gap, on a running
 * application. Each test compares the whole sequence of steps, those of the core and of the BPMS
 * double included. So it fails if a step of this store is missing, comes twice, or stands in the
 * wrong place. And it holds that VanillaBP says nothing at INFO meanwhile.
 * <p>
 * A step which says that an entry waits for the first poll cannot happen here, because this
 * application is running. <code>GruelboxHoldsEntriesBackUntilDispatchingStartedTest</code> holds it.
 */
@ExtendWith(SuppressOutputExtension.class)
@SuppressOutputExtension.SuppressBackgroundOutput
@SpringBootTest(
    classes = TestApplication.class,
    properties = {
        "spring.datasource.url=jdbc:h2:mem:outbox-gruelbox-trail;DB_CLOSE_DELAY=-1", "logging.level.io.vanillabp.trail=DEBUG"
    })
public class TheTrailHasNoGapOnGruelboxTest {

  /**
   * How long the test waits for the last step. It is a deadline, not a pause.
   */
  private static final long PATIENCE = 30000L;

  /**
   * Below this name the BPMS double logs. It is a test tool and says at INFO what it does.
   */
  private static final String THE_BPMS_DOUBLE = "io.vanillabp.bpmsdouble";

  @Autowired
  private ProcessService<Aggregate> processService;

  @Autowired
  private TransactionTemplate transactionTemplate;

  @Autowired
  private RecordingPhaseTwoListener listener;

  @Autowired
  private PhaseTwoOutbox outbox;

  @Autowired
  private DataSource dataSource;

  private final List<ILoggingEvent> events = new CopyOnWriteArrayList<>();

  private final Logger vanillaBp = (Logger) LoggerFactory.getLogger("io.vanillabp");

  private final AppenderBase<ILoggingEvent> appender = new AppenderBase<>() {

    @Override
    protected void append(
        final ILoggingEvent event) {

      events.add(event);

    }

  };

  @BeforeEach
  public void listenToTheLog() {

    listener.reset();
    appender.start();
    vanillaBp.addAppender(appender);

  }

  @AfterEach
  public void leaveNothingBehind() {

    vanillaBp.detachAppender(appender);
    appender.stop();
    listener.reset();

  }

  /**
   * The lines of one action about one workflow, in the order they were written. The call of the
   * application comes first, and it does not know the id of the aggregate yet.
   */
  private List<String> trailOf(
      final String action,
      final String aggregateId) {

    return events
        .stream()
        .filter(event -> event.getLoggerName().equals(DebugTrail.LOGGER_NAME))
        .map(ILoggingEvent::getFormattedMessage)
        .filter(line -> line.contains("[action=%s,".formatted(action)))
        .filter(line -> !line.contains("workflow.aggregate.id=") || line
            .matches(".*workflow\\.aggregate\\.id=%s[,\\]].*".formatted(aggregateId)))
        .toList();

  }

  private static List<String> stepsOf(
      final List<String> trail) {

    return trail
        .stream()
        .map(line -> line.substring(0, line.indexOf(':')))
        .toList();

  }

  /**
   * Waits for the whole sequence. If it does not come, the failure shows what came instead.
   */
  private List<String> awaitTheSteps(
      final String action,
      final String aggregateId,
      final String... steps) throws InterruptedException {

    final var deadline = System.currentTimeMillis() + PATIENCE;
    while ((trailOf(action, aggregateId).size() < steps.length) && (System.currentTimeMillis() < deadline)) {
      Thread.sleep(50);
    }
    final var trail = trailOf(action, aggregateId);
    assertEquals(List.of(steps), stepsOf(trail), trail.toString());
    return trail;

  }

  /**
   * The id of the entry which a line names.
   */
  private static String entryNamedBy(
      final String line) {

    final var matcher = Pattern
        .compile("outbox entry '([^']+)'")
        .matcher(line);
    assertTrue(matcher.find(), "the line names no outbox entry: "
        + line);
    return matcher.group(1);

  }

  /**
   * What VanillaBP logged at INFO or above, without the BPMS double.
   */
  private List<String> louderThanDebug() {

    return events
        .stream()
        .filter(event -> event.getLevel().isGreaterOrEqual(Level.INFO))
        .filter(event -> !event.getLoggerName().startsWith(THE_BPMS_DOUBLE))
        .map(event -> "%s %s".formatted(event.getLevel(), event.getFormattedMessage()))
        .toList();

  }

  private String startWorkflow(
      final String content) {

    final var aggregate = new Aggregate();
    aggregate.setContent(content);
    return String.valueOf(processService.startWorkflow(aggregate).getId());

  }

  private static PhaseTwoCall reportOf(
      final String aggregateId) {

    return SampleExtension.call("test-module", "SampleWorkflowService", aggregateId, "reported");

  }

  @Test
  @DisplayName("A start which fails once can be followed from the call to the second dispatch")
  public void aRepeatedStartHasNoGap() throws Exception {

    listener.failNextDispatches(1);
    final var aggregateId = transactionTemplate.execute(status -> startWorkflow("repeated"));

    final var trail = awaitTheSteps(
        "START_WORKFLOW",
        aggregateId,
        "CALLED_BY_APPLICATION",
        "AGGREGATE_SAVED",
        "BPMS_ELECTED",
        "CHECKED_BY_ADAPTER",
        "PLANNED_IN_OUTBOX",
        "DISPATCHED_FROM_OUTBOX",
        "HANDED_TO_ADAPTER",
        "CALLING_BPMS",
        "BPMS_REFUSED",
        "DISPATCH_FAILED",
        "PLANNED_AGAIN_IN_OUTBOX",
        "DISPATCHED_FROM_OUTBOX",
        "HANDED_TO_ADAPTER",
        "CALLING_BPMS",
        "BPMS_ANSWERED",
        "ADAPTER_RETURNED");
    assertEquals(entryNamedBy(trail.get(4)), entryNamedBy(trail.get(10)));
    assertTrue(louderThanDebug().isEmpty(), louderThanDebug().toString());

  }

  @Test
  @DisplayName("A start which can never work ends with the step that its entry is blocked")
  public void aBlockedStartHasNoGap() throws Exception {

    listener.failNextDispatchesPermanently(1);
    final var aggregateId = transactionTemplate.execute(status -> startWorkflow("blocked"));

    final var trail = awaitTheSteps(
        "START_WORKFLOW",
        aggregateId,
        "CALLED_BY_APPLICATION",
        "AGGREGATE_SAVED",
        "BPMS_ELECTED",
        "CHECKED_BY_ADAPTER",
        "PLANNED_IN_OUTBOX",
        "DISPATCHED_FROM_OUTBOX",
        "HANDED_TO_ADAPTER",
        "CALLING_BPMS",
        "BPMS_REFUSED",
        "DISPATCH_FAILED",
        "BLOCKED_IN_OUTBOX");
    assertEquals(entryNamedBy(trail.get(4)), entryNamedBy(trail.getLast()));
    assertEquals(1, louderThanDebug().size(), louderThanDebug().toString());
    assertTrue(louderThanDebug().getFirst().startsWith("ERROR "), louderThanDebug().toString());

  }

  /**
   * Both reports are planned in one transaction, so the first one surely still waits.
   */
  @Test
  @DisplayName("A younger report names the entry it replaced and the entry it became")
  public void aReplacedReportHasNoGap() throws Exception {

    final var aggregateId = transactionTemplate.execute(status -> {
      final var id = startWorkflow("replaced");
      assertTrue(outbox.scheduleReplacingWhatIsStillWaiting(reportOf(id)));
      assertTrue(outbox.scheduleReplacingWhatIsStillWaiting(reportOf(id)));
      return id;
    });

    final var trail = awaitTheSteps(
        SampleExtension.OPERATION_NAME,
        aggregateId,
        "PLANNED_IN_OUTBOX",
        "REPLACED_IN_OUTBOX",
        "PLANNED_IN_OUTBOX",
        "DISPATCHED_FROM_OUTBOX");
    assertEquals(entryNamedBy(trail.get(0)), entryNamedBy(trail.get(1)));
    assertNotEquals(entryNamedBy(trail.get(1)), entryNamedBy(trail.get(2)));
    assertEquals(
        1,
        entriesWithTheId(entryNamedBy(trail.get(2))),
        "the trail names an entry which is not in the table: "
            + trail);

  }

  @Test
  @DisplayName("A report which is dropped, because the same one still waits, says so")
  public void aDiscardedReportHasNoGap() throws Exception {

    final var aggregateId = transactionTemplate.execute(status -> {
      final var id = startWorkflow("discarded");
      assertTrue(outbox.schedule(reportOf(id)));
      assertFalse(outbox.schedule(reportOf(id)));
      return id;
    });

    awaitTheSteps(
        SampleExtension.OPERATION_NAME,
        aggregateId,
        "PLANNED_IN_OUTBOX",
        "DISCARDED_BY_OUTBOX",
        "DISPATCHED_FROM_OUTBOX");

  }

  /**
   * An entry with a unique request ID stays in the table after its dispatch, until the retention
   * has passed.
   */
  private long entriesWithTheId(
      final String entryId) throws SQLException {

    try (var connection = dataSource.getConnection(); var statement = connection
        .prepareStatement(
            "SELECT count(*) FROM %s WHERE id = ?"
                .formatted(GruelboxPhaseTwoOutboxAutoConfiguration.DEFAULT_OUTBOX_TABLE_NAME))) {
      statement.setString(1, entryId);
      try (var resultSet = statement.executeQuery()) {
        resultSet.next();
        return resultSet.getLong(1);
      }
    }

  }

}
