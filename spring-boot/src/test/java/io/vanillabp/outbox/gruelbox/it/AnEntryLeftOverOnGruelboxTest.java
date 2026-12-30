package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.ResolvableType;
import org.springframework.transaction.support.TransactionTemplate;

import io.vanillabp.bpmsdouble.DummyTaskAwarenessSource;
import io.vanillabp.integration.adapter.spi.WorkflowAwareness;
import io.vanillabp.integration.test.utils.CapturedOutput;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.spi.process.ProcessService;

/**
 * Holds two promises every VanillaBP outbox makes about an entry which an application left behind,
 * on this store. The next start dispatches it. And a START which was attempted before first asks
 * the adapter whether the workflow exists, so a crash after the BPMS took the start does not start
 * a second workflow.
 * <p>
 * Each test runs two applications on one database, one after the other. The first one fails every
 * dispatch, so it leaves an entry with a failed attempt behind, like an instance which crashed.
 * gruelbox counts that attempt in its row, and it stamps the time of the attempt. Both survive the
 * restart, and both tell the second application that the entry was attempted before.
 * <p>
 * Each test has a database of its own. Hibernate creates the table of the aggregates again at
 * every start, so a shared database would hand out an aggregate id which an older entry names.
 */
@ExtendWith(SuppressOutputExtension.class)
@SuppressOutputExtension.SuppressBackgroundOutput
public class AnEntryLeftOverOnGruelboxTest {

  private static final String DATASOURCE_URL_PATTERN = "jdbc:h2:mem:outbox-gruelbox-left-over-%s;DB_CLOSE_DELAY=-1";

  /**
   * How long a test waits for something it expects to happen. It is a deadline, not a pause.
   */
  private static final long PATIENCE = 30000L;

  /**
   * The step the core writes into the trail when it took the START for done because the adapter
   * knows the workflow.
   */
  private static final String THE_START_WAS_SKIPPED = "DISPATCH_SKIPPED: an earlier attempt started the workflow already";

  private static ConfigurableApplicationContext runApplication(
      final String database,
      final String pollInterval,
      final DummyTaskAwarenessSource awareness) {

    final var application = new SpringApplicationBuilder(TestApplication.class).web(WebApplicationType.NONE);
    if (awareness != null) {
      // the answer has to be there before the first poll, which runs while the
      // application starts
      application.initializers(context -> context
          .getBeanFactory()
          .registerSingleton("awarenessOfTheBpms", awareness));
    }
    return application.run(
        "--spring.datasource.url="
            + DATASOURCE_URL_PATTERN.formatted(database),
        "--vanillabp.outbox.poll-interval="
            + pollInterval,
        "--vanillabp.outbox.attempt-frequency=PT0.5S",
        "--logging.level.io.vanillabp.trail=DEBUG");

  }

  /**
   * Starts a workflow whose dispatch fails every time, and stops the application once the failed
   * attempt is in the row.
   *
   * @param database The database of the test
   * @return The id of the aggregate
   */
  private static Long leaveAFailedStartBehind(
      final String database) throws Exception {

    try (var context = runApplication(database, "PT1H", null)) {
      final var listener = context.getBean(RecordingPhaseTwoListener.class);
      listener.failNextDispatches(Integer.MAX_VALUE);
      @SuppressWarnings("unchecked")
      final var processService = (ProcessService<Aggregate>) context
          .getBeanProvider(ResolvableType.forClassWithGenerics(ProcessService.class, Aggregate.class))
          .getObject();
      final var aggregate = context
          .getBean(TransactionTemplate.class)
          .execute(status -> {
            final var created = new Aggregate();
            created.setContent("left-over");
            return processService.startWorkflow(created);
          });
      assertNotNull(aggregate);
      listener.awaitInvocations(1, PATIENCE);
      // the second application reads the attempt from the row. If this one stopped
      // sooner, the entry would come back as a first dispatch
      FailedAttempts.awaitWrittenDown(context, 1);
      return aggregate.getId();
    }

  }

  @Test
  @DisplayName("An entry left behind is dispatched by the next start")
  public void anEntryLeftBehindIsDispatchedByTheNextStart() throws Exception {

    final var aggregateId = leaveAFailedStartBehind("recovery");

    try (var context = runApplication("recovery", "PT1H", null)) {
      final var invocations = context
          .getBean(RecordingPhaseTwoListener.class)
          .awaitInvocations(1, PATIENCE);
      assertEquals(aggregateId, invocations.getFirst(), "the next start dispatched something else");
    }

  }

  @Test
  @DisplayName("A START attempted before is taken for done where the adapter already knows the workflow")
  public void aStartAttemptedBeforeAsksTheAdapterFirst(
      final CapturedOutput output) throws Exception {

    leaveAFailedStartBehind("mitigation");

    // the BPMS reports the workflow, like after a crash right after it took the start
    final DummyTaskAwarenessSource theBpmsKnowsTheWorkflow = (
        adapterId,
        workflowAggregateId,
        taskId) -> WorkflowAwareness.ACTIVE;
    try (var context = runApplication("mitigation", "PT1H", theBpmsKnowsTheWorkflow)) {
      final var deadline = System.currentTimeMillis() + PATIENCE;
      while (!output
          .getAll()
          .contains(THE_START_WAS_SKIPPED)) {
        assertTrue(System.currentTimeMillis() < deadline, "the start attempted before was not taken for done");
        Thread.sleep(50);
      }
      assertTrue(
          context
              .getBean(RecordingPhaseTwoListener.class)
              .getInvocations()
              .isEmpty(),
          "phase two of a start the BPMS already knows reached the adapter a second time");
    }

  }

}
