package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.SQLException;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.temporal.ChronoUnit;
import java.util.UUID;

import org.h2.jdbcx.JdbcDataSource;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.Mockito;
import org.springframework.boot.WebApplicationType;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.ResolvableType;
import org.springframework.transaction.support.TransactionTemplate;

import io.vanillabp.integration.spi.PhaseTwoOutbox;
import io.vanillabp.integration.spi.PhaseTwoPayloadStore;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.integration.test.utils.SuppressOutputExtension.SuppressBackgroundOutput;
import io.vanillabp.outbox.gruelbox.GruelboxPhaseTwoOutbox;
import io.vanillabp.outbox.gruelbox.GruelboxPhaseTwoOutboxAutoConfiguration;
import io.vanillabp.spi.process.ProcessService;

/**
 * The two queries which tell a scaler from outside whether this store owes work: the moment the
 * earliest entry is due, and the number of entries which are due now. The README gives them to an
 * operator. This test runs them word for word against the table which gruelbox creates.
 * <p>
 * The store asks the first question itself. Its poller sleeps until the moment the store answers.
 * So the test compares both answers. If the store changes what it waits for, the query in the
 * README has to follow.
 * <p>
 * gruelbox writes its moments with <code>Timestamp.from</code>. So the column holds a time of day
 * without a zone, and the zone is the one of the writer. H2 converts a timestamp in the zone of its
 * session, and that is the zone of the JVM unless the URL names one. The URL below names
 * Europe/Vienna for every connection of the application. So the writer runs in Vienna on every
 * machine, whatever zone that machine runs in, and the test does not depend on the clock of the
 * machine. Most other drivers, the one of PostgreSQL among them, convert in the zone of the JVM.
 * The rule for a scaler is the same: its session runs in the zone of the writer.
 */
@ExtendWith(SuppressOutputExtension.class)
@SuppressBackgroundOutput
public class TheScalerQueryOfTheGruelboxStoreTest {

  private static final String TABLE = GruelboxPhaseTwoOutboxAutoConfiguration.DEFAULT_OUTBOX_TABLE_NAME;

  /**
   * The zone of the application. It is far from UTC, so a session in UTC gets a wrong count as
   * well.
   */
  private static final String ZONE_OF_THE_APPLICATION = "Europe/Vienna";

  /**
   * The database of the application. Only this test uses it, and it stays alive after the
   * application stopped, the way a database outlives a pod which was scaled to zero.
   */
  private static final String DATABASE = "outbox-gruelbox-scaler";

  private static final String URL_OF_THE_APPLICATION = "jdbc:h2:mem:%s;DB_CLOSE_DELAY=-1;TIME ZONE=%s"
      .formatted(DATABASE, ZONE_OF_THE_APPLICATION);

  /**
   * The user Spring Boot creates an embedded H2 database with. A connection which names another
   * user is refused.
   */
  private static final String USER = "sa";

  private static final String PASSWORD = "";

  /**
   * How a scaler connects. The URL names no zone, so the session gets the zone of whatever machine
   * runs the test. Each query below sets the zone it needs.
   */
  private static final String URL_OF_THE_SCALER = "jdbc:h2:mem:%s".formatted(DATABASE);

  /**
   * The earliest due moment, as the README writes it. It needs no clock, so it has no time zone
   * trap. Its answer is a time of day in the zone of the application.
   */
  private static final String EARLIEST_DUE = """
      SELECT MIN(nextAttemptTime) FROM %s \
      WHERE blocked = FALSE AND processed = FALSE"""
      .formatted(TABLE);

  /**
   * What is due now, as the README writes it. A KEDA SQL trigger accepts only a number, so this
   * is the form a scaler uses. It compares with the time of day of the session, so the session
   * has to run in the zone of the application.
   */
  private static final String DUE_NOW = """
      SELECT COUNT(*) FROM %s \
      WHERE blocked = FALSE AND processed = FALSE \
      AND nextAttemptTime <= LOCALTIMESTAMP"""
      .formatted(TABLE);

  private static final String INSERT_ENTRY = """
      INSERT INTO %s (id, invocation, nextAttemptTime, attempts, blocked, processed, version) \
      VALUES (?, '{}', ?, ?, ?, ?, 1)"""
      .formatted(TABLE);

  /**
   * The distance gruelbox plans a failed attempt at. It is long, so the retry stays in the future
   * while the test reads it.
   */
  private static final Duration FIRST_RETRY_AFTER = Duration.ofMinutes(10);

  /**
   * How long a test waits for something it expects to happen. It guards against a machine which
   * leaves the JVM without a turn. It does not measure speed.
   */
  private static final long UNTIL_IT_HAPPENED = 30000;

  private static ConfigurableApplicationContext runApplication() {

    return new SpringApplicationBuilder(TestApplication.class)
        .web(WebApplicationType.NONE)
        .run(
            "--spring.datasource.url="
                + URL_OF_THE_APPLICATION,
            "--vanillabp.outbox.poll-interval=PT1H",
            "--vanillabp.outbox.attempt-frequency="
                + FIRST_RETRY_AFTER);

  }

  /**
   * Starts the application once and stops it again, so the table exists in the form gruelbox
   * creates it, index included.
   */
  @BeforeAll
  public static void theTableGruelboxCreates() {

    runApplication().close();

  }

  @BeforeEach
  public void anEmptyTable() throws SQLException {

    try (var connection = asTheApplication(); var statement = connection.createStatement()) {
      statement.executeUpdate("DELETE FROM %s".formatted(TABLE));
    }

  }

  private static Connection asTheApplication() throws SQLException {

    return DriverManager.getConnection(URL_OF_THE_APPLICATION, USER, PASSWORD);

  }

  /**
   * Opens a connection of its own, the way a scaler does, and sets the zone of its session.
   * Nothing it reads comes from the objects of the store.
   */
  private static Connection asAScalerIn(
      final String zone) throws SQLException {

    final var connection = DriverManager.getConnection(URL_OF_THE_SCALER, USER, PASSWORD);
    try (var statement = connection.createStatement()) {
      statement.execute("SET TIME ZONE '%s'".formatted(zone));
    }
    return connection;

  }

  /**
   * Writes an entry the way gruelbox does, with <code>Timestamp.from</code> on a connection of
   * the application.
   */
  private static void anEntry(
      final Instant nextAttemptTime,
      final int attempts,
      final boolean blocked,
      final boolean processed) throws SQLException {

    try (var connection = asTheApplication(); var statement = connection.prepareStatement(INSERT_ENTRY)) {
      statement.setString(1, UUID.randomUUID().toString());
      statement.setTimestamp(2, Timestamp.from(nextAttemptTime));
      statement.setInt(3, attempts);
      statement.setBoolean(4, blocked);
      statement.setBoolean(5, processed);
      statement.executeUpdate();
    }

  }

  /**
   * The earliest due moment the scaler reads, turned into a moment. The scaler knows the zone of
   * the application, because it has to run its session in that zone anyway.
   */
  private static Instant earliestDue(
      final Connection connection) throws SQLException {

    try (var statement = connection.createStatement(); var resultSet = statement.executeQuery(EARLIEST_DUE)) {
      assertTrue(resultSet.next());
      final var timeOfDay = resultSet.getObject(1, java.time.LocalDateTime.class);
      return timeOfDay == null
          ? null
          : timeOfDay
              .atZone(ZoneId.of(ZONE_OF_THE_APPLICATION))
              .toInstant();
    }

  }

  private static long dueNow(
      final Connection connection) throws SQLException {

    try (var statement = connection.createStatement(); var resultSet = statement.executeQuery(DUE_NOW)) {
      assertTrue(resultSet.next());
      return resultSet.getLong(1);
    }

  }

  /**
   * The store as the application builds it, on a connection of the application. Only its
   * question about the next moment is asked, and that question reads the table alone.
   */
  private static GruelboxPhaseTwoOutbox theStore() {

    final var dataSource = new JdbcDataSource();
    dataSource.setURL(URL_OF_THE_APPLICATION);
    dataSource.setUser(USER);
    dataSource.setPassword(PASSWORD);
    return new GruelboxPhaseTwoOutbox(null, dataSource, TABLE, Mockito.mock(PhaseTwoPayloadStore.class));

  }

  private static int attemptsOfTheOnlyEntry() throws SQLException {

    try (var connection = asTheApplication(); var statement = connection.createStatement(); var resultSet = statement
        .executeQuery("SELECT attempts FROM %s".formatted(TABLE))) {
      return resultSet.next()
          ? resultSet.getInt(1)
          : -1;
    }

  }

  @Test
  @DisplayName("After the application stopped, the query names the retry which the store planned")
  public void theQueryNamesThePlannedRetryWhileNoApplicationRuns() throws Exception {

    final Instant plannedByTheStore;
    try (var context = runApplication()) {
      context
          .getBean(RecordingPhaseTwoListener.class)
          .failNextDispatches(1);
      @SuppressWarnings("unchecked")
      final var processService = (ProcessService<Aggregate>) context
          .getBeanProvider(ResolvableType.forClassWithGenerics(ProcessService.class, Aggregate.class))
          .getObject();
      context
          .getBean(TransactionTemplate.class)
          .executeWithoutResult(status -> {
            final var aggregate = new Aggregate();
            aggregate.setContent("scaled-to-zero");
            processService.startWorkflow(aggregate);
          });
      final var deadline = System.currentTimeMillis() + UNTIL_IT_HAPPENED;
      while (attemptsOfTheOnlyEntry() != 1) {
        assertTrue(System.currentTimeMillis() < deadline, "the first attempt never ended");
        Thread.sleep(50);
      }
      plannedByTheStore = ((GruelboxPhaseTwoOutbox) context.getBean(PhaseTwoOutbox.class)).earliestDueAt();
    }
    assertNotNull(plannedByTheStore, "the store waits for nothing, although its entry failed once");
    assertTrue(
        plannedByTheStore.isAfter(Instant.now().plus(FIRST_RETRY_AFTER).minus(Duration.ofMinutes(1))),
        "gruelbox planned the retry one attempt frequency ahead, not at "
            + plannedByTheStore);

    // the application is gone. Only the database answers now
    try (var connection = asAScalerIn(ZONE_OF_THE_APPLICATION)) {
      assertEquals(plannedByTheStore, earliestDue(connection),
          "the query and the store disagree about the next moment");
      assertEquals(0, dueNow(connection), "the retry is minutes ahead, so nothing is due now");
    }

  }

  @Test
  @DisplayName("The count takes what was due a second ago, and nothing in an hour, nothing blocked, nothing dispatched")
  public void theCountIsRightAtTheEdges() throws Exception {

    // whole milliseconds, because the test compares them. The database rounds to microseconds, and
    // a moment just below a millisecond would come back as the next one
    final var now = Instant.now().truncatedTo(ChronoUnit.MILLIS);
    anEntry(now.minusSeconds(1), 0, false, false);
    anEntry(now.plus(Duration.ofHours(1)), 0, false, false);
    // both of these are older than the one which counts, so the minimum shows whether the
    // query really leaves them out. A blocked entry waits for a person. However it got
    // there, by gruelbox' attempt budget or by a block this store wrote, the flag says it
    anEntry(now.minus(Duration.ofHours(2)), 3, true, false);
    // a dispatched entry carries the moment its retention runs out. Housekeeping is no
    // reason to start a pod
    anEntry(now.minus(Duration.ofHours(3)), 0, false, true);

    try (var connection = asAScalerIn(ZONE_OF_THE_APPLICATION)) {
      assertEquals(1, dueNow(connection), "only the entry which was due a second ago is owed now");
      assertEquals(
          now.minusSeconds(1).toEpochMilli(),
          earliestDue(connection).toEpochMilli(),
          "the earliest due entry is the one of a second ago");
    }
    // the store wakes up for the retention as well, because a flush of gruelbox deletes
    // what has run out. The scaler leaves that to the next pod which runs anyway
    assertEquals(
        now.minus(Duration.ofHours(3)).toEpochMilli(),
        theStore().earliestDueAt().toEpochMilli(),
        "the store no longer wakes up for a dispatched entry whose retention ran out");

  }

  @Test
  @DisplayName("Both queries are answered from the index which gruelbox creates")
  public void bothQueriesUseTheIndexOfGruelbox() throws Exception {

    // enough dispatched entries that reading the whole table costs more than the index
    try (var connection = asTheApplication(); var statement = connection.createStatement()) {
      statement.executeUpdate("""
          INSERT INTO %s (id, invocation, nextAttemptTime, attempts, blocked, processed, version) \
          SELECT RANDOM_UUID(), '{}', LOCALTIMESTAMP, 0, FALSE, TRUE, 1 \
          FROM SYSTEM_RANGE(1, 20000)""".formatted(TABLE));
      statement.execute("ANALYZE TABLE %s".formatted(TABLE));
    }
    anEntry(Instant.now().minusSeconds(1), 0, false, false);

    try (var connection = asAScalerIn(ZONE_OF_THE_APPLICATION)) {
      for (final var query : new String[]{
          EARLIEST_DUE, DUE_NOW
      }) {
        final var plan = planOf(connection, query).toUpperCase();
        assertTrue(
            plan.contains("IX_TXNO_OUTBOX_1") && !plan.contains("TABLESCAN"),
            "'%s' is not answered from the index of gruelbox:%n%s".formatted(query, plan));
      }
    }

  }

  private static String planOf(
      final Connection connection,
      final String query) throws SQLException {

    final var plan = new StringBuilder();
    try (var statement = connection.createStatement(); var resultSet = statement.executeQuery("EXPLAIN "
        + query)) {
      while (resultSet.next()) {
        plan.append(resultSet.getString(1)).append('\n');
      }
    }
    return plan.toString();

  }

  /**
   * The column has no zone, and gruelbox writes the time of day of the application. A session of
   * the database has a zone of its own, and <code>LOCALTIMESTAMP</code> is the time of day in that
   * zone. So the count is off by the difference between the two zones. Kiritimati is fourteen
   * hours ahead of UTC, so an entry due in an hour already counts there. Los Angeles is eight
   * hours behind, so an entry due a second ago does not count yet. UTC is behind Vienna as well.
   * Only a session in the zone of the application counts right.
   */
  @ParameterizedTest(name = "session in {0}")
  @ValueSource(strings = {
      ZONE_OF_THE_APPLICATION, "Pacific/Kiritimati", "America/Los_Angeles", "UTC"
  })
  @DisplayName("Only a session in the zone of the application counts right")
  public void theCountIsRightOnlyInTheZoneOfTheApplication(
      final String zoneOfTheSession) throws Exception {

    final var now = Instant.now();
    anEntry(now.minusSeconds(1), 0, false, false);
    anEntry(now.plus(Duration.ofHours(1)), 0, false, false);

    final var hoursAheadOfTheApplication = (ZoneId
        .of(zoneOfTheSession)
        .getRules()
        .getOffset(now)
        .getTotalSeconds() - ZoneId
            .of(ZONE_OF_THE_APPLICATION)
            .getRules()
            .getOffset(now)
            .getTotalSeconds()) / 3600;
    try (var connection = asAScalerIn(zoneOfTheSession)) {
      final var counted = dueNow(connection);
      if (hoursAheadOfTheApplication > 1) {
        assertEquals(2, counted, "ahead of the application, the count takes an entry which is not due yet");
      } else if (hoursAheadOfTheApplication < 0) {
        assertEquals(0, counted, "behind the application, the count misses an entry which is due");
      } else {
        assertEquals(1, counted, "in the zone of the application, the count is right");
      }
    }

  }

}
