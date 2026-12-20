package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.Optional;

import javax.sql.DataSource;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.transaction.support.TransactionTemplate;

import io.vanillabp.integration.spi.PhaseTwoOutbox;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.integration.test.utils.outbox.PhaseTwoOutboxReader;
import io.vanillabp.integration.test.utils.outbox.PhaseTwoOutboxReader.Entry;
import io.vanillabp.spi.process.ProcessService;

/**
 * Holds the first promises every VanillaBP outbox makes, on a running application with this store.
 * The entry is written in the transaction of the caller and dispatched after the commit. A dispatch
 * which fails is repeated, and what its handler wrote is rolled back with it. A key deduplicates
 * only what still waits. And a payload travels with its call and is gone once the call was
 * dispatched.
 * <p>
 * The stores VanillaBP writes itself hold the same promises in tests of their own. This store
 * reaches them another way: gruelbox opens the transaction around a dispatch, and the dispatch of
 * VanillaBP joins it. So these tests read what an application gets, not how the store gets there.
 * <p>
 * The application runs on a database of its own, so nothing which another test left behind is
 * read here. The operation of {@link SampleExtension} is the subject, because each call of it
 * carries a key which a test chooses.
 */
@ExtendWith(SuppressOutputExtension.class)
@SuppressOutputExtension.SuppressBackgroundOutput
@SpringBootTest(
    classes = TestApplication.class,
    properties = "spring.datasource.url=jdbc:h2:mem:outbox-gruelbox-dispatch;DB_CLOSE_DELAY=-1")
public class OutboxDispatchOnGruelboxTest {

  /**
   * How long an assertion waits for something which the outbox does on its own thread. It is a
   * deadline, not a pause.
   */
  private static final long PATIENCE = 30000L;

  private static final String MODULE = "test-module";

  private static final String PROCESS = SampleWorkflowService.class.getSimpleName();

  @Autowired
  private ProcessService<Aggregate> processService;

  @Autowired
  private TransactionTemplate transactionTemplate;

  @Autowired
  private PhaseTwoOutbox outbox;

  @Autowired
  private SampleExtension extension;

  @Autowired
  private AggregateRepository aggregates;

  @Autowired
  private DataSource dataSource;

  @BeforeEach
  public void resetExtension() {

    extension.reset();

  }

  private static String keyOf(
      final Aggregate aggregate,
      final String event) {

    return "%s|%s|%s|%s".formatted(MODULE, PROCESS, aggregate.getId(), event);

  }

  private Optional<Entry> entryOf(
      final String key) {

    return PhaseTwoOutboxReader
        .ofTheGruelboxOutbox(dataSource)
        .entries()
        .stream()
        .filter(entry -> key.equals(entry.idempotencyKey()))
        .findFirst();

  }

  /**
   * Starts a workflow and plans the operation of the extension in the same transaction.
   */
  private Aggregate startAndNotify(
      final String content,
      final String event,
      final byte[] payload) {

    return transactionTemplate.execute(status -> {
      final var aggregate = new Aggregate();
      aggregate.setContent(content);
      final var attached = processService.startWorkflow(aggregate);
      assertTrue(outbox.schedule(SampleExtension.call(MODULE, PROCESS, attached.getId().toString(), event, payload)));
      return attached;
    });

  }

  /**
   * Waits until the entry of the key was ticked off. The handler runs inside the dispatch, so a
   * call the extension recorded is not committed yet.
   */
  private void awaitDispatchedEntry(
      final String key) throws InterruptedException {

    final var deadline = System.currentTimeMillis() + PATIENCE;
    while (!entryOf(key)
        .map(Entry::wasDispatched)
        .orElse(false)) {
      assertTrue(System.currentTimeMillis() < deadline, "the entry of '%s' was never ticked off".formatted(key));
      Thread.sleep(50);
    }

  }

  @Test
  @DisplayName("The entry is written in the transaction of the caller and dispatched after the commit")
  public void theEntryIsDispatchedAfterTheCommit() throws Exception {

    final var aggregate = startAndNotify("after-the-commit", "created", null);

    final var dispatched = extension.awaitDispatched(1, PATIENCE);
    assertEquals(aggregate.getId().toString(), dispatched.getFirst().workflowAggregateId());
    awaitDispatchedEntry(keyOf(aggregate, "created"));

  }

  @Test
  @DisplayName("On rollback no entry remains and nothing is dispatched")
  public void aRollbackLeavesNoEntry() throws Exception {

    final var key = transactionTemplate.execute(status -> {
      final var aggregate = new Aggregate();
      aggregate.setContent("rolled-back");
      final var attached = processService.startWorkflow(aggregate);
      outbox.schedule(SampleExtension.call(MODULE, PROCESS, attached.getId().toString(), "created"));
      status.setRollbackOnly();
      return keyOf(attached, "created");
    });

    assertTrue(entryOf(key).isEmpty(), "the entry of a transaction which rolled back is in the table");
    // a commit hands the entry to the submitter at once, so a rollback which leaked would
    // show up as an attempt by now. The table above is the proof, this is the second half
    assertEquals(0, extension.getAttempts(), "an entry whose transaction rolled back was dispatched");

  }

  @Test
  @DisplayName("A dispatch which fails behind the handler takes the handler's write with it")
  public void aFailedDispatchRollsTheHandlersWriteBack() throws Exception {

    extension.writeAndFailNextDispatches(1);

    final var aggregate = startAndNotify("written-once", "created", null);

    // the first attempt wrote and threw. So waiting for a dispatch waits for the attempt
    // after the failed one
    extension.awaitDispatched(1, PATIENCE);
    awaitDispatchedEntry(keyOf(aggregate, "created"));
    assertEquals(2, extension.getAttempts(), "the attempt which was to fail never ran");
    assertNull(
        aggregates
            .findById(aggregate.getId())
            .orElseThrow()
            .getReported(),
        "what the handler wrote committed although the attempt failed");

  }

  @Test
  @DisplayName("A dispatch which succeeds keeps what the handler wrote")
  public void aSucceedingDispatchKeepsTheHandlersWrite() throws Exception {

    extension.writeWhileDispatching();

    final var aggregate = startAndNotify("written-and-kept", "created", null);

    awaitDispatchedEntry(keyOf(aggregate, "created"));
    assertEquals(
        SampleExtension.REPORTED_BY_THE_HANDLER,
        aggregates
            .findById(aggregate.getId())
            .orElseThrow()
            .getReported(),
        "the entry is ticked off, but what the handler wrote with it is gone");

  }

  @Test
  @DisplayName("A failing dispatch is repeated")
  public void aFailingDispatchIsRepeated() throws Exception {

    extension.failNextDispatches(1);

    final var aggregate = startAndNotify("repeated", "created", null);

    extension.awaitDispatched(1, PATIENCE);
    awaitDispatchedEntry(keyOf(aggregate, "created"));
    assertEquals(2, extension.getAttempts(), "the failed attempt and the one which went through");

  }

  @Test
  @DisplayName("A second plan of the same key while the first one waits is discarded")
  public void aDuplicateWhileTheFirstWaitsIsDiscarded() throws Exception {

    final var aggregate = transactionTemplate.execute(status -> {
      final var created = new Aggregate();
      created.setContent("planned-twice");
      final var attached = processService.startWorkflow(created);
      final var call = SampleExtension.call(MODULE, PROCESS, attached.getId().toString(), "created");
      assertTrue(outbox.schedule(call), "the first plan was not written");
      // the first entry is not committed yet, so it waits for sure
      assertFalse(outbox.schedule(call), "the second plan of a waiting key was written");
      return attached;
    });

    awaitDispatchedEntry(keyOf(aggregate, "created"));
    assertEquals(1, extension.getDispatched().size(), "a key which waited was dispatched twice");

  }

  @Test
  @DisplayName("The same key after the dispatch is a new operation")
  public void theSameKeyAfterTheDispatchIsANewOperation() throws Exception {

    final var aggregate = startAndNotify("planned-again", "created", null);
    final var key = keyOf(aggregate, "created");
    awaitDispatchedEntry(key);

    transactionTemplate.executeWithoutResult(status -> assertTrue(
        outbox.schedule(SampleExtension.call(MODULE, PROCESS, aggregate.getId().toString(), "created")),
        "the key of a dispatched entry still blocks the next round"));

    extension.awaitDispatched(2, PATIENCE);
    awaitDispatchedEntry(key);

  }

  @Test
  @DisplayName("A payload travels with its call and is gone once the call was dispatched")
  public void aPayloadTravelsWithItsCall() throws Exception {

    final var payload = "the state the caller saw".getBytes(java.nio.charset.StandardCharsets.UTF_8);

    final var aggregate = startAndNotify("with-a-payload", "created", payload);

    final var dispatched = extension.awaitDispatched(1, PATIENCE);
    assertArrayEquals(payload, dispatched.getFirst().payload(), "the handler did not get the bytes of its call");
    awaitDispatchedEntry(keyOf(aggregate, "created"));
    // removed in the transaction which ticks the entry off
    assertTrue(
        PhaseTwoOutboxReader
            .ofTheGruelboxOutbox(dataSource)
            .payloads()
            .isEmpty(),
        "the payload of a dispatched call is still there");

  }

}
