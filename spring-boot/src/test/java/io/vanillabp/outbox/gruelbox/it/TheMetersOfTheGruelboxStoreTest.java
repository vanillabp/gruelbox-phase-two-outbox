package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.support.TransactionTemplate;

import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import io.vanillabp.integration.adapter.migration.observability.MicrometerVanillaBpMetrics;
import io.vanillabp.integration.adapter.migration.observability.VanillaBpMetrics;
import io.vanillabp.integration.spi.PhaseOperation;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.outbox.gruelbox.GruelboxPhaseTwoOutbox;
import io.vanillabp.spi.process.ProcessService;

/**
 * What this store reports about itself on a running application. The stores VanillaBP writes
 * itself publish the same meters. Here they come from the table of gruelbox, so this test runs
 * against the real store and not against a double.
 * <p>
 * One meter is missing on purpose. This store cannot say how long its oldest waiting entry has
 * waited, because gruelbox keeps no moment of writing. The README says why, and the last test
 * holds that the gauge is not published instead of showing a number nobody can back.
 * <p>
 * The application runs on a database of its own, so the backlog starts at zero.
 */
@ExtendWith(SuppressOutputExtension.class)
@SuppressOutputExtension.SuppressBackgroundOutput
@SpringBootTest(
    classes = TestApplication.class,
    properties = "spring.datasource.url=jdbc:h2:mem:outbox-gruelbox-meters;DB_CLOSE_DELAY=-1")
public class TheMetersOfTheGruelboxStoreTest {

  /**
   * The name the meters of this store carry. It is the simple name of the store.
   */
  private static final String STORE = GruelboxPhaseTwoOutbox.class.getSimpleName();

  /**
   * How long an assertion waits for something which the outbox does on its own thread. It is a
   * deadline, not a pause.
   */
  private static final long PATIENCE = 30000L;

  @Autowired
  private ProcessService<Aggregate> processService;

  @Autowired
  private TransactionTemplate transactionTemplate;

  @Autowired
  private RecordingPhaseTwoListener listener;

  @Autowired
  private MicrometerVanillaBpMetrics metrics;

  private SimpleMeterRegistry registry;

  @BeforeEach
  public void aRegistryOfItsOwn() {

    listener.reset();
    registry = new SimpleMeterRegistry();
    metrics.bindTo(registry);

  }

  private Aggregate startWorkflow(
      final String content) {

    return transactionTemplate.execute(status -> {
      final var aggregate = new Aggregate();
      aggregate.setContent(content);
      return processService.startWorkflow(aggregate);
    });

  }

  @Test
  @DisplayName("The waiting entries are a gauge, every dispatch is counted, and its wait is measured")
  public void theStoreReportsItsBacklogAndItsDispatches() throws Exception {

    assertTrue(
        registry
            .get(VanillaBpMetrics.OUTBOX_PENDING)
            .tag(VanillaBpMetrics.TAG_STORE, STORE)
            .gauge()
            .value() >= 0.0,
        "the gauge of waiting entries reads no number");

    startWorkflow("counted");
    listener.awaitInvocations(1, PATIENCE);

    assertTrue(
        registry
            .get(VanillaBpMetrics.OUTBOX_DISPATCHES)
            .tag(VanillaBpMetrics.TAG_OPERATION, PhaseOperation.START_WORKFLOW.name())
            .counter()
            .count() >= 1.0,
        "the dispatch of phase two of the start was not counted");

    // the listener runs inside the dispatch, and the wait is reported when the dispatch
    // returned. So the meter says when the measurement is there, not the listener
    final var deadline = System.currentTimeMillis() + PATIENCE;
    while (true) {
      final var waited = registry
          .find(VanillaBpMetrics.OUTBOX_DISPATCH_LAG)
          .tag(VanillaBpMetrics.TAG_STORE, STORE)
          .tag(VanillaBpMetrics.TAG_OUTCOME, "succeeded")
          .timer();
      if ((waited != null) && (waited.count() >= 1L)) {
        break;
      }
      assertTrue(System.currentTimeMillis() < deadline, "the wait of the dispatched entry was never measured");
      Thread.sleep(50);
    }

  }

  @Test
  @DisplayName("A blocked entry is counted, and it stays in the gauge of waiting entries")
  public void aBlockedEntryIsCounted() throws Exception {

    listener.failNextDispatchesPermanently(1);

    startWorkflow("blocked");

    final var deadline = System.currentTimeMillis() + PATIENCE;
    while (true) {
      final var blocked = registry
          .find(VanillaBpMetrics.OUTBOX_BLOCKED)
          .tag(VanillaBpMetrics.TAG_STORE, STORE)
          .counter();
      if ((blocked != null) && (blocked.count() >= 1.0)) {
        break;
      }
      assertTrue(System.currentTimeMillis() < deadline, "the blocked entry was never counted");
      Thread.sleep(50);
    }
    // gruelbox leaves a blocked entry unprocessed. That is why the counter of blocked
    // entries stands next to the gauge: the gauge alone does not fall. The gauge reuses a
    // reading for a while, so the test waits for the next one
    while (registry
        .get(VanillaBpMetrics.OUTBOX_PENDING)
        .tag(VanillaBpMetrics.TAG_STORE, STORE)
        .gauge()
        .value() < 1.0) {
      assertTrue(System.currentTimeMillis() < deadline, "the blocked entry is not in the gauge of waiting entries");
      Thread.sleep(50);
    }

  }

  @Test
  @DisplayName("No age of the oldest waiting entry is published, because this store cannot read it")
  public void noAgeIsPublished() {

    assertNull(
        registry
            .find(VanillaBpMetrics.OUTBOX_OLDEST_PENDING_AGE)
            .tag(VanillaBpMetrics.TAG_STORE, STORE)
            .gauge(),
        "this store publishes an age which it cannot back");

  }

}
