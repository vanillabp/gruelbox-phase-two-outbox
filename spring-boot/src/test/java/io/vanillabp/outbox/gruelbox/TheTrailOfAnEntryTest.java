package io.vanillabp.outbox.gruelbox;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicBoolean;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.slf4j.LoggerFactory;
import org.slf4j.MDC;
import org.springframework.jdbc.datasource.DataSourceTransactionManager;
import org.springframework.jdbc.datasource.SingleConnectionDataSource;

import com.gruelbox.transactionoutbox.DefaultPersistor;
import com.gruelbox.transactionoutbox.Dialect;
import com.gruelbox.transactionoutbox.Invocation;
import com.gruelbox.transactionoutbox.TransactionOutboxEntry;
import com.gruelbox.transactionoutbox.spring.SpringTransactionManager;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import io.vanillabp.integration.adapter.migration.config.PhaseTwoOutboxProperties;
import io.vanillabp.integration.adapter.migration.observability.VanillaBpMetrics;
import io.vanillabp.integration.spi.PhaseOperation;
import io.vanillabp.integration.spi.PhaseTwoBpmsBusy;
import io.vanillabp.integration.spi.PhaseTwoCall;
import io.vanillabp.integration.spi.PhaseTwoPermanentFailure;
import io.vanillabp.integration.spi.PhaseTwoRetryLater;
import io.vanillabp.integration.spi.observability.DebugTrail;
import io.vanillabp.integration.spi.observability.LogContext;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;

/**
 * Holds what the failure listener and the submitter write into the trail of an action. The core says
 * that an entry was dispatched, and that the dispatch failed. Only the store knows what becomes of
 * the entry after that: it is due again, or it is blocked. And only the store knows that an entry
 * waits because VanillaBP does not dispatch yet.
 * <p>
 * Each step says which workflow it is about, and none says more than ids and names. Nothing is
 * logged at INFO.
 */
@ExtendWith(SuppressOutputExtension.class)
public class TheTrailOfAnEntryTest {

  private static final int ATTEMPT_BUDGET = 3;

  /**
   * Stands for a value of the application in the message of an exception.
   */
  private static final String PERSONAL_DATA = "Jane Doe";

  private SingleConnectionDataSource dataSource;

  private DefaultPersistor persistor;

  private SpringTransactionManager transactionManager;

  private Logger vanillaBp;

  private Level levelBefore;

  private ListAppender<ILoggingEvent> log;

  @BeforeEach
  public void aTableAndALogOfThisTestsOwn() throws Exception {

    // one connection kept open: the in-memory database lives as long as it does
    dataSource = new SingleConnectionDataSource(
        "jdbc:h2:mem:%s;DB_CLOSE_DELAY=-1".formatted(UUID.randomUUID()), "sa", "", true);
    dataSource.setDriverClassName("org.h2.Driver");
    persistor = DefaultPersistor
        .builder()
        .dialect(Dialect.H2)
        .migrate(true)
        .build();
    transactionManager = new SpringTransactionManager(
        new DataSourceTransactionManager(dataSource), dataSource);
    persistor.migrate(transactionManager);

    vanillaBp = (Logger) LoggerFactory.getLogger("io.vanillabp");
    levelBefore = vanillaBp.getLevel();
    vanillaBp.setLevel(Level.DEBUG);
    log = new ListAppender<>();
    log.start();
    vanillaBp.addAppender(log);

  }

  @AfterEach
  public void leaveNothingBehind() {

    vanillaBp.detachAppender(log);
    vanillaBp.setLevel(levelBefore);
    log.stop();
    dataSource.destroy();

  }

  private GruelboxPhaseTwoFailureListener listener() {

    final var properties = PhaseTwoOutboxProperties
        .builder()
        .blockAfterAttempts(ATTEMPT_BUDGET)
        .build();
    properties.setWaitForVisibilityAtMost(Duration.ofMinutes(10));
    return new GruelboxPhaseTwoFailureListener(
        persistor, transactionManager, () -> VanillaBpMetrics.NONE, properties);

  }

  private TransactionOutboxEntry anEntry(
      final int attempts,
      final String serializedArgs,
      final Map<String, String> session) throws Exception {

    final var entry = TransactionOutboxEntry
        .builder()
        .id(UUID.randomUUID().toString())
        .invocation(
            new Invocation(
                "vanillaBpGruelboxPhaseTwoDispatch", "dispatch", new Class<?>[]{
                    String.class, String.class, String.class, String.class, String.class, String.class
                }, new Object[]{
                    PhaseOperation.COMPLETE_TASK.name(), "taxiride", "Ride", "4711", "camunda8", serializedArgs
                }, null, session))
        .attempts(attempts)
        // gruelbox blocks an entry once the attempt it just counted was the last one of the budget
        .blocked(attempts >= ATTEMPT_BUDGET)
        .nextAttemptTime(Instant.now().plusSeconds(30).truncatedTo(ChronoUnit.MILLIS))
        .build();
    transactionManager.inTransactionThrows(transaction -> persistor.save(transaction, entry));
    return entry;

  }

  private TransactionOutboxEntry anEntryWhoseAttemptFailed(
      final int attempts) throws Exception {

    return anEntry(
        attempts,
        PhaseTwoCall.serializeArgs(Map.of(PhaseTwoCall.ARG_TASK_ID, "task-1")),
        Map.of(GruelboxPhaseTwoFailureListener.WRITTEN_AT, Instant.now().toString()));

  }

  private List<String> trail() {

    return log.list
        .stream()
        .filter(event -> event.getLoggerName().equals(DebugTrail.LOGGER_NAME))
        .map(ILoggingEvent::getFormattedMessage)
        .toList();

  }

  /**
   * The one step an attempt has to leave. It names its workflow, and nothing which may be personal
   * data.
   */
  private String theOneStep() {

    final var trail = trail();
    assertEquals(1, trail.size(), trail.toString());
    final var step = trail.getFirst();
    assertTrue(
        step.endsWith(
            "[action=COMPLETE_TASK, adapter=camunda8, workflow.module=taxiride, bpmn.process=Ride, "
                + "workflow.aggregate.id=4711, task.id=task-1]"),
        step);
    assertFalse(step.contains(PERSONAL_DATA), step);
    assertNull(MDC.get(LogContext.WORKFLOW_AGGREGATE_ID), "the context of the entry is still open");
    return step;

  }

  private List<Level> levelsBesideTheTrail() {

    return log.list
        .stream()
        .filter(event -> !event.getLoggerName().equals(DebugTrail.LOGGER_NAME))
        .map(ILoggingEvent::getLevel)
        .toList();

  }

  @Test
  @DisplayName("The answer 'not yet' is a step which names the due time and the end of the wait, and nothing else")
  public void theAnswerNotYetIsOneStep() throws Exception {

    final var entry = anEntryWhoseAttemptFailed(1);
    final var writtenAt = GruelboxPhaseTwoFailureListener.writtenAtOf(entry);

    listener().failure(entry, new PhaseTwoRetryLater(PERSONAL_DATA, Duration.ofSeconds(10)));

    final var step = theOneStep();
    assertTrue(
        step.startsWith(
            "PLANNED_AGAIN_IN_OUTBOX: outbox entry '%s' is due again at %s after %s (0 of 3 attempts used), and it waits until %s at most ["
                .formatted(
                    entry.getId(),
                    entry.getNextAttemptTime(),
                    PhaseTwoRetryLater.class.getName(),
                    writtenAt.plus(Duration.ofMinutes(10)))),
        step);
    assertTrue(levelsBesideTheTrail().isEmpty(), levelsBesideTheTrail().toString());

  }

  @Test
  @DisplayName("A deadline the adapter names is the end of the wait in the step as well")
  public void theStepNamesTheDeadlineOfTheAdapter() throws Exception {

    final var deadline = Instant.now().plus(Duration.ofHours(1));

    listener()
        .failure(
            anEntryWhoseAttemptFailed(1),
            new PhaseTwoRetryLater(PERSONAL_DATA, Duration.ofSeconds(10), deadline));

    final var step = theOneStep();
    assertTrue(step.contains(", and it waits until %s at most [".formatted(deadline)), step);

  }

  @Test
  @DisplayName("An entry which does not know when it was written leaves the step as well, with its attempts")
  public void theAnswerNotYetOfAnOldEntryIsOneStep() throws Exception {

    final var entry = anEntry(
        1, PhaseTwoCall.serializeArgs(Map.of(PhaseTwoCall.ARG_TASK_ID, "task-1")), null);

    listener().failure(entry, new PhaseTwoRetryLater(PERSONAL_DATA, Duration.ofSeconds(10)));

    final var step = theOneStep();
    assertTrue(step.startsWith("PLANNED_AGAIN_IN_OUTBOX: "), step);
    assertTrue(step.contains("(1 of 3 attempts used) ["), step);
    assertTrue(levelsBesideTheTrail().isEmpty(), levelsBesideTheTrail().toString());

  }

  @Test
  @DisplayName("A busy BPMS stays a WARN, and the step says when the entry is due")
  public void aBusyBpmsIsAWarningAndAStep() throws Exception {

    final var entry = anEntryWhoseAttemptFailed(1);

    listener().failure(entry, new PhaseTwoBpmsBusy(PERSONAL_DATA, new IllegalStateException()));

    final var step = theOneStep();
    assertTrue(step.startsWith("PLANNED_AGAIN_IN_OUTBOX: "), step);
    assertTrue(step.contains("is due again at %s".formatted(entry.getNextAttemptTime())), step);
    assertTrue(step.contains("(0 of 3 attempts used) ["), step);
    assertEquals(List.of(Level.WARN), levelsBesideTheTrail());

  }

  /**
   * The plain failure is the one case where this store writes nothing onto the row and says
   * nothing itself. Gruelbox warns about it.
   */
  @Test
  @DisplayName("An ordinary failure leaves the step with the due time gruelbox chose")
  public void anOrdinaryFailureIsAStep() throws Exception {

    final var entry = anEntryWhoseAttemptFailed(2);

    listener().failure(entry, new IllegalStateException(PERSONAL_DATA));

    assertTrue(
        theOneStep()
            .startsWith(
                "PLANNED_AGAIN_IN_OUTBOX: outbox entry '%s' is due again at %s after java.lang.IllegalStateException (2 of 3 attempts used) ["
                    .formatted(entry.getId(), entry.getNextAttemptTime())),
        trail().toString());

  }

  @Test
  @DisplayName("A permanent failure stays an ERROR, and the step says that the entry is blocked")
  public void aPermanentFailureIsAnErrorAndAStep() throws Exception {

    final var entry = anEntryWhoseAttemptFailed(1);

    listener().failure(entry, new PhaseTwoPermanentFailure(PERSONAL_DATA, new IllegalStateException()));

    final var step = theOneStep();
    assertTrue(
        step.startsWith(
            "BLOCKED_IN_OUTBOX: outbox entry '%s' is not dispatched any more after %s ("
                .formatted(entry.getId(), PhaseTwoPermanentFailure.class.getName())),
        step);
    assertEquals(List.of(Level.ERROR), levelsBesideTheTrail());

  }

  @Test
  @DisplayName("Attempts which are used up stay an ERROR, and the step says that the entry is blocked")
  public void usedUpAttemptsAreAnErrorAndAStep() throws Exception {

    listener()
        .failure(anEntryWhoseAttemptFailed(ATTEMPT_BUDGET), new IllegalStateException(PERSONAL_DATA));

    final var step = theOneStep();
    assertTrue(step.startsWith("BLOCKED_IN_OUTBOX: "), step);
    assertTrue(step.contains("(3 of 3 attempts used)"), step);
    assertEquals(List.of(Level.ERROR), levelsBesideTheTrail());

  }

  @Test
  @DisplayName("Arguments nobody can read do not stop the listener")
  public void unreadableArgumentsDoNotStopTheListener() throws Exception {

    final var entry = anEntry(1, "no-arguments", null);

    listener().failure(entry, new IllegalStateException(PERSONAL_DATA));

    assertEquals(1, trail().size(), trail().toString());
    assertTrue(trail().getFirst().endsWith("workflow.aggregate.id=4711]"), trail().getFirst());

  }

  @Test
  @DisplayName("Work the application scheduled itself is no part of the trail")
  public void workOfTheApplicationLeavesNoStep() {

    final var entry = workOfTheApplication();

    listener().failure(entry, new IllegalStateException());
    aSubmitterWhichHoldsBack(new AtomicBoolean()).submit(entry, submitted -> {
    });

    assertTrue(trail().isEmpty(), trail().toString());
    assertEquals(List.of(Level.DEBUG), levelsBesideTheTrail());
    assertFalse(
        log.list.getFirst().getFormattedMessage().contains(PERSONAL_DATA),
        log.list.getFirst().getFormattedMessage());

  }

  @Test
  @DisplayName("An entry kept until VanillaBP dispatches leaves a step")
  public void anEntryWhichIsKeptLeavesAStep() throws Exception {

    final var submitted = new AtomicBoolean();
    final var entry = anEntryWhoseAttemptFailed(0);

    aSubmitterWhichHoldsBack(submitted).submit(entry, ignored -> {
    });

    assertFalse(submitted.get());
    final var step = theOneStep();
    assertTrue(
        step.startsWith("KEPT_FOR_THE_FIRST_POLL: outbox entry '%s' ".formatted(entry.getId())),
        step);
    assertTrue(levelsBesideTheTrail().isEmpty(), levelsBesideTheTrail().toString());

  }

  @Test
  @DisplayName("Without DEBUG nothing is written")
  public void nothingIsWrittenWithoutDebug() throws Exception {

    vanillaBp.setLevel(Level.INFO);

    listener()
        .failure(anEntryWhoseAttemptFailed(1), new PhaseTwoRetryLater(PERSONAL_DATA, Duration.ofSeconds(10)));
    aSubmitterWhichHoldsBack(new AtomicBoolean()).submit(anEntryWhoseAttemptFailed(0), ignored -> {
    });

    assertTrue(log.list.isEmpty(), log.list.toString());

  }

  private static GruelboxRedispatchAwareSubmitter aSubmitterWhichHoldsBack(
      final AtomicBoolean submitted) {

    final var submitter = new GruelboxRedispatchAwareSubmitter((
        entry,
        localExecutor) -> submitted.set(true));
    submitter.holdBackUntilDispatchingStarted();
    return submitter;

  }

  private static TransactionOutboxEntry workOfTheApplication() {

    return TransactionOutboxEntry
        .builder()
        .id(UUID.randomUUID().toString())
        .invocation(
            new Invocation(
                "mailService", "send", new Class<?>[]{
                    String.class
                }, new Object[]{
                    PERSONAL_DATA
                }, null, null))
        .attempts(1)
        .nextAttemptTime(Instant.now())
        .build();

  }

}
