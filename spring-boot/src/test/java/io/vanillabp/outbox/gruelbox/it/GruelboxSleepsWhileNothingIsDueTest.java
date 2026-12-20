package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Timestamp;
import java.time.Instant;
import java.util.concurrent.atomic.AtomicLong;

import javax.sql.DataSource;

import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.ResolvableType;
import org.springframework.transaction.support.TransactionTemplate;

import com.zaxxer.hikari.HikariDataSource;
import com.zaxxer.hikari.metrics.IMetricsTracker;

import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.integration.test.utils.outbox.PhaseTwoOutboxReader;
import io.vanillabp.integration.test.utils.outbox.PhaseTwoOutboxReader.Entry;
import io.vanillabp.outbox.gruelbox.GruelboxPhaseTwoOutboxAutoConfiguration;
import io.vanillabp.spi.process.ProcessService;

/**
 * What a quiet application costs on this store, counted in connections, not measured in seconds. A
 * flush of gruelbox is three database commands, whether anything waits or not. So the poller
 * sleeps until the table says that the next entry is due, and at most until the cap,
 * <code>vanillabp.outbox.poll-interval</code>.
 * <p>
 * The test counts connections, not statements, because a connection is the lower bound. If none
 * was taken, none was used, whatever the code would have sent over it. The pool of the application
 * reports every one of them.
 * <p>
 * The test does not claim that the poller sleeps. It claims that the database is not touched while
 * nothing is due. Each test boots its own application on its own database, because each test sets
 * a different cap.
 */
@ExtendWith(SuppressOutputExtension.class)
@SuppressOutputExtension.SuppressBackgroundOutput
public class GruelboxSleepsWhileNothingIsDueTest {

  private static final String DATASOURCE_URL_PATTERN = "jdbc:h2:mem:outbox-gruelbox-sleeping-%s;DB_CLOSE_DELAY=-1";

  /**
   * How long a test waits for something it expects to happen. It is a deadline, not a pause.
   */
  private static final long PATIENCE = 30000L;

  /**
   * How long the store is watched after it went quiet. Three seconds are long enough for a poller
   * with a rhythm of its own to come back at least once. The shortest rhythm here is the half
   * second of <code>vanillabp.outbox.attempt-frequency</code>.
   * <p>
   * Nobody has to be faster than this number. Afterwards the test asserts that nothing was asked
   * at all. A machine which leaves this JVM without a turn only makes the silence longer.
   */
  private static final long SILENCE_MEASURED_OVER_MS = 3000;

  /**
   * How long the pool must stay untouched before the work counts as over. It is below
   * {@link #SILENCE_MEASURED_OVER_MS}. So the wait catches a poller which asks on a shorter rhythm,
   * instead of letting it pass.
   */
  private static final long QUIET_FOR_MS = 500;

  /**
   * How often a connection was taken out of the pool. Hikari reports this to any tracker it is
   * given. So this test watches the pool of the application, not a pool of its own.
   */
  private final AtomicLong connectionsTaken = new AtomicLong();

  private void countConnectionsOf(
      final DataSource dataSource) {

    final IMetricsTracker tracker = new IMetricsTracker() {

      @Override
      public void recordConnectionAcquiredNanos(
          final long elapsedAcquiredNanos) {

        connectionsTaken.incrementAndGet();

      }

    };
    ((HikariDataSource) dataSource).setMetricsTrackerFactory((
        poolName,
        poolStats) -> tracker);

  }

  private static ConfigurableApplicationContext runApplication(
      final String database,
      final String longestSleep) {

    return new SpringApplicationBuilder(TestApplication.class)
        .web(WebApplicationType.NONE)
        .run(
            "--spring.datasource.url="
                + DATASOURCE_URL_PATTERN.formatted(database),
            "--vanillabp.outbox.poll-interval="
                + longestSleep,
            "--vanillabp.outbox.attempt-frequency=PT0.5S");

  }

  private static void startAWorkflow(
      final ConfigurableApplicationContext context,
      final String content) {

    @SuppressWarnings("unchecked")
    final var processService = (ProcessService<Aggregate>) context
        .getBeanProvider(ResolvableType.forClassWithGenerics(ProcessService.class, Aggregate.class))
        .getObject();
    final var attached = context
        .getBean(TransactionTemplate.class)
        .execute(status -> {
          final var aggregate = new Aggregate();
          aggregate.setContent(content);
          return processService.startWorkflow(aggregate);
        });
    assertNotNull(attached);

  }

  private static PhaseTwoOutboxReader outboxTableOf(
      final DataSource dataSource) {

    return PhaseTwoOutboxReader.ofTheGruelboxOutbox(dataSource);

  }

  /**
   * Waits until the outbox has dispatched everything it holds. These tests start counting from
   * this state of "nothing is due".
   */
  private static void awaitNothingLeftUndone(
      final DataSource dataSource) throws Exception {

    final var deadline = System.currentTimeMillis() + PATIENCE;
    while (outboxTableOf(dataSource).entriesWaiting() > 0) {
      assertTrue(System.currentTimeMillis() < deadline, "an entry of the outbox was never dispatched");
      Thread.sleep(50);
    }

  }

  /**
   * Waits until the poll which brought the store into the state above has stopped taking
   * connections.
   * <p>
   * The poll does not end when nothing is left to dispatch. It reads when to wake up again, and
   * gruelbox deletes what the retention lets go. These statements run AFTER the wait above has
   * returned. If the counter were set back to zero in between, this test would sometimes turn red
   * on a run where nothing was wrong.
   * <p>
   * The wait only reads the counter and asks the database nothing. A question of its own would be
   * exactly the traffic it waits out.
   */
  private void awaitTheWorkWentQuiet() throws Exception {

    final var deadline = System.currentTimeMillis() + PATIENCE;
    var takenSeen = connectionsTaken.get();
    var quietSince = System.currentTimeMillis();
    while ((System.currentTimeMillis() - quietSince) < QUIET_FOR_MS) {
      assertTrue(System.currentTimeMillis() < deadline, "connections were taken over and over while nothing was due");
      Thread.sleep(20);
      final var takenNow = connectionsTaken.get();
      if (takenNow != takenSeen) {
        takenSeen = takenNow;
        quietSince = System.currentTimeMillis();
      }
    }

  }

  private void assertNothingIsAskedFor(
      final String why) throws Exception {

    awaitTheWorkWentQuiet();
    connectionsTaken.set(0);
    Thread.sleep(SILENCE_MEASURED_OVER_MS);
    assertEquals(0L, connectionsTaken.get(), why);

  }

  @Test
  @DisplayName("No connection is taken while the store owes nothing")
  public void aQuietStoreIsAskedNothing() throws Exception {

    try (var context = runApplication("quiet", "PT1H")) {
      final var dataSource = context.getBean(DataSource.class);
      countConnectionsOf(dataSource);
      startAWorkflow(context, "quiet-store");
      awaitNothingLeftUndone(dataSource);
      // the zero below is a measurement, and not just silence, only if the counter sees
      // connections at all
      assertTrue(connectionsTaken.get() > 0, "the pool has to report what this test itself took");

      assertNothingIsAskedFor(
          "a store with nothing to do must not take a connection, and a connection is what every statement needs");
    }

  }

  @Test
  @DisplayName("A blocked entry does not keep the poller awake")
  public void aBlockedEntryIsNotSomethingToWakeUpFor() throws Exception {

    try (var context = runApplication("blocked", "PT1H")) {
      final var dataSource = context.getBean(DataSource.class);
      countConnectionsOf(dataSource);
      // a failure the adapter calls permanent is blocked at the first attempt. That is the
      // shortest way to an entry which waits for a person, not for a clock
      context
          .getBean(RecordingPhaseTwoListener.class)
          .failNextDispatchesPermanently(Integer.MAX_VALUE);
      startAWorkflow(context, "blocked-entry");

      final var deadline = System.currentTimeMillis() + PATIENCE;
      while (outboxTableOf(dataSource)
          .entries()
          .stream()
          .noneMatch(Entry::isBlocked)) {
        assertTrue(System.currentTimeMillis() < deadline, "the entry was never blocked");
        Thread.sleep(50);
      }
      assertTrue(connectionsTaken.get() > 0, "the pool has to report what this test itself took");

      assertNothingIsAskedFor("an entry nobody can dispatch until it is repaired must not be asked about");
    }

  }

  @Test
  @DisplayName("An entry nobody told this node about is dispatched within the cap")
  public void theCapPicksUpWhatNobodyToldThisNodeAbout() throws Exception {

    // nothing tells a sleeping node about a row another node wrote. The cap covers it
    try (var context = runApplication("cap", "PT2S")) {
      final var dataSource = context.getBean(DataSource.class);
      final var listener = context.getBean(RecordingPhaseTwoListener.class);
      startAWorkflow(context, "capped-sleep");
      awaitNothingLeftUndone(dataSource);
      assertEquals(1, listener.getInvocations().size());

      // the dispatched row becomes due again behind the back of this node. That looks like
      // a row which another node wrote and then went away. The moment is written the way
      // gruelbox writes it, on a connection of the application
      try (var connection = dataSource.getConnection(); var statement = connection
          .prepareStatement("UPDATE %s SET processed = FALSE, nextAttemptTime = ?"
              .formatted(GruelboxPhaseTwoOutboxAutoConfiguration.DEFAULT_OUTBOX_TABLE_NAME))) {
        statement.setTimestamp(1, Timestamp.from(Instant.now().minusSeconds(1)));
        statement.executeUpdate();
      }

      final var deadline = System.currentTimeMillis() + PATIENCE;
      while (listener.getInvocations().size() < 2) {
        assertTrue(System.currentTimeMillis() < deadline, "the row which became due was not dispatched within the cap");
        Thread.sleep(50);
      }
    }

  }

}
