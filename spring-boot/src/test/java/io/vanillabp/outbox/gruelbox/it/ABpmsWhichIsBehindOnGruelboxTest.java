package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicInteger;

import javax.sql.DataSource;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.context.annotation.Bean;
import org.springframework.transaction.support.TransactionTemplate;

import io.vanillabp.bpmsdouble.DummyTaskAwarenessSource;
import io.vanillabp.integration.adapter.spi.WorkflowAwareness;
import io.vanillabp.integration.adapter.spi.WorkflowVisibilityDelay;
import io.vanillabp.integration.test.utils.CapturedOutput;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.integration.test.utils.outbox.PhaseTwoOutboxReader;
import io.vanillabp.integration.test.utils.outbox.PhaseTwoOutboxReader.Entry;
import io.vanillabp.spi.process.ProcessService;

/**
 * Holds what every VanillaBP outbox does for a BPMS which is behind, on a running application with
 * this store. A BPMS may not report a workflow which was started moments ago, because its read
 * model is fed later. And a BPMS may refuse an operation because it is busy. Neither is a failure
 * of the entry. The entry is planned again, and it uses no attempt.
 * <p>
 * The first test is the everyday sequence: start a workflow, then correlate the message which lets
 * it go on. The caller does not wait for the read model. The dispatch asks again, and it hands the
 * entry back with the window the adapter named while the answer is still no. On this store,
 * {@link io.vanillabp.outbox.gruelbox.GruelboxPhaseTwoFailureListener} writes that window onto the
 * row of gruelbox.
 * <p>
 * The application runs on a database of its own, so nothing which another test left behind is
 * read here.
 */
@ExtendWith(SuppressOutputExtension.class)
@SuppressOutputExtension.SuppressBackgroundOutput
@SpringBootTest(
    classes = {
        TestApplication.class, ABpmsWhichIsBehindOnGruelboxTest.TheBpmsOfThisTest.class
    },
    properties = "spring.datasource.url=jdbc:h2:mem:outbox-gruelbox-bpms-behind;DB_CLOSE_DELAY=-1")
public class ABpmsWhichIsBehindOnGruelboxTest {

  /**
   * How many probes report the workflow as not visible yet. Three, so "one probe used up" and
   * "three probes left over" are different numbers.
   */
  private static final int INVISIBLE_PROBES = 3;

  /**
   * The window the adapter names while the workflow is not visible yet. Every probe which still
   * answers "unknown" makes the dispatch hand the entry back, due one window later.
   */
  private static final Duration VISIBILITY_WINDOW = Duration.ofSeconds(2);

  /**
   * How often the busy BPMS refuses the dispatch. More than one, so a store which counted the
   * refusals would show it in the counter.
   */
  private static final int REFUSALS = 3;

  /**
   * How long a test waits for a dispatch before it says that none is coming. It is a deadline, not
   * a pause. A passing test stops waiting as soon as the dispatch arrives.
   */
  private static final long PATIENCE = 30000L;

  @Autowired
  private ProcessService<Aggregate> processService;

  @Autowired
  private TransactionTemplate transactionTemplate;

  @Autowired
  private RecordingPhaseTwoListener listener;

  @Autowired
  private SteerableAwareness awareness;

  @Autowired
  private DataSource dataSource;

  @BeforeEach
  public void aBpmsWhichIsUpToDate() {

    listener.reset();
    awareness.reset();

  }

  /**
   * The answers of the BPMS are state of a bean in a context which the next test class may get
   * from the cache of Spring. So nothing is left behind.
   */
  @AfterEach
  public void leaveNothingBehind() {

    awareness.reset();

  }

  /**
   * Starts a workflow and returns right after the commit. It does NOT wait for phase two, because
   * the case below is an operation in the next transaction.
   */
  private Aggregate started(
      final String content) {

    final var aggregate = transactionTemplate.execute(status -> {
      final var created = new Aggregate();
      created.setContent(content);
      return processService.startWorkflow(created);
    });
    assertNotNull(aggregate);
    return aggregate;

  }

  @Test
  @DisplayName("Correlating right after the start returns at once and is dispatched once the BPMS caught up")
  public void aCorrelationIsDispatchedOnceTheWorkflowShowsUp() throws Exception {

    final var aggregate = started("visibility-delay");
    // the BPMS holds the workflow but reports it as unknown for the next three probes
    awareness.knowsTheWorkflowAfter(INVISIBLE_PROBES, VISIBILITY_WINDOW);

    final var probesLeftByPhaseOne = new AtomicInteger();
    transactionTemplate.executeWithoutResult(status -> {
      processService.correlateMessage(aggregate, "PaymentReceived");
      probesLeftByPhaseOne.set(awareness.remainingInvisibleProbes());
    });
    // the transaction of the caller holds a connection and the locks on the aggregate, so
    // nothing may wait in it. The probes it used up show whether it waited. The seconds it
    // took would not, on a machine which runs other builds
    assertEquals(INVISIBLE_PROBES - 1, probesLeftByPhaseOne.get(),
        "phase one asks once and leaves asking again to the dispatch");

    final var deadline = System.currentTimeMillis() + PATIENCE;
    while (listener
        .getCorrelatedMessages()
        .isEmpty()) {
      assertTrue(System.currentTimeMillis() < deadline, "the correlation was not dispatched");
      Thread.sleep(50);
    }
    assertTrue(listener
        .getCorrelatedMessages()
        .contains(aggregate.getId()
            + ":PaymentReceived:null"));
    assertEquals(0, awareness.remainingInvisibleProbes(),
        "the correlation went out before the BPMS reported the workflow");

  }

  @Test
  @DisplayName("A busy BPMS uses no attempt of the entry, and each refusal is a WARN")
  public void aBusyBpmsUsesNoAttempt(
      final CapturedOutput output) throws Exception {

    listener.failNextDispatchesWithABusyBpms(REFUSALS);

    final var aggregate = started("a-busy-bpms");
    final var entry = dispatchedStartOf(aggregate);

    assertEquals(
        REFUSALS + 1,
        listener
            .getInvocations()
            .stream()
            .filter(aggregate.getId()::equals)
            .count(),
        "the refusals and the attempt which went through");
    // gruelbox counts a failed attempt only, so an entry which went through on its first
    // real attempt carries none
    assertEquals(0, entry.attempts(), "the store counted a refusal of the busy BPMS as a failed attempt");
    final var busyLines = output
        .getAllOfThisTest()
        .lines()
        .filter(line -> line.contains("met a busy BPMS"))
        .toList();
    assertEquals(REFUSALS, busyLines.size(), "one line per refusal: "
        + busyLines);
    assertTrue(
        busyLines
            .stream()
            .allMatch(line -> line.contains(" WARN ") && line.contains("uses none of its attempts")),
        "each refusal is a WARN which says that it uses no attempt: "
            + busyLines);

  }

  /**
   * Waits until the start of the aggregate was dispatched, and returns its entry. The key of a
   * start ends with the id of its aggregate.
   */
  private Entry dispatchedStartOf(
      final Aggregate aggregate) throws InterruptedException {

    final var deadline = System.currentTimeMillis() + PATIENCE;
    while (true) {
      final var entries = PhaseTwoOutboxReader
          .ofTheGruelboxOutbox(dataSource)
          .entries()
          .stream()
          .filter(entry -> (entry.idempotencyKey() != null) && entry
              .idempotencyKey()
              .endsWith("|"
                  + aggregate.getId()))
          .toList();
      if ((entries.size() == 1) && entries
          .getFirst()
          .wasDispatched()) {
        return entries.getFirst();
      }
      assertTrue(System.currentTimeMillis() < deadline, "the start was not dispatched: "
          + entries);
      Thread.sleep(50);
    }

  }

  /**
   * Plays a BPMS whose read model is behind. By default it is up to date and knows no workflow,
   * which is what the double answers without it. A test which wants the BPMS behind says so.
   */
  public static class SteerableAwareness implements DummyTaskAwarenessSource {

    private volatile WorkflowAwareness answer = WorkflowAwareness.UNKNOWN_TO_BPMS;

    /**
     * How many workflow probes still answer "unknown" before the answer applies.
     */
    private final AtomicInteger invisibleProbes = new AtomicInteger();

    private volatile WorkflowVisibilityDelay visibilityDelay;

    /**
     * Makes the BPMS know the workflow, but report it as unknown for the next probes. Meanwhile
     * the adapter names the window.
     *
     * @param probes How many probes report the workflow as unknown
     * @param window The window the adapter names
     */
    public void knowsTheWorkflowAfter(
        final int probes,
        final Duration window) {

      answer = WorkflowAwareness.ACTIVE;
      invisibleProbes.set(probes);
      visibilityDelay = new WorkflowVisibilityDelay(window, Duration.ofMillis(20));

    }

    public void reset() {

      answer = WorkflowAwareness.UNKNOWN_TO_BPMS;
      invisibleProbes.set(0);
      visibilityDelay = null;

    }

    public int remainingInvisibleProbes() {

      return invisibleProbes.get();

    }

    @Override
    public WorkflowAwareness awarenessOfTask(
        final String adapterId,
        final Object workflowAggregateId,
        final String taskId) {

      return answer;

    }

    @Override
    public WorkflowAwareness awarenessOfWorkflow(
        final String adapterId,
        final Object workflowAggregateId) {

      if (invisibleProbes.getAndUpdate(remaining -> Math.max(0, remaining - 1)) > 0) {
        return WorkflowAwareness.UNKNOWN_TO_BPMS;
      }
      return answer;

    }

    @Override
    public WorkflowVisibilityDelay workflowVisibilityDelay(
        final String adapterId) {

      return visibilityDelay;

    }

  }

  /**
   * Adds the BPMS of this test to the application. It carries no annotation, so the scan of the
   * other tests does not pick it up.
   */
  public static class TheBpmsOfThisTest {

    @Bean
    public SteerableAwareness steerableAwareness() {

      return new SteerableAwareness();

    }

  }

}
