package io.vanillabp.outbox.gruelbox.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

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
import io.vanillabp.integration.spi.observability.DebugTrail;
import io.vanillabp.integration.test.utils.SuppressOutputExtension;
import io.vanillabp.spi.process.ProcessService;

/**
 * Holds that a reader can follow one workflow through this store without a gap, on a running
 * application: planned, dispatched, failed, planned again, dispatched again, handed to the adapter.
 * And it holds that VanillaBP says nothing at INFO meanwhile.
 * <p>
 * The core writes most of these steps, for every store. They are listed here because the steps of
 * this store have to stand in the right place between them.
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
   * The names of the steps about one workflow, in the order they were written.
   */
  private List<String> stepsOf(
      final Aggregate aggregate) {

    return events
        .stream()
        .filter(event -> event.getLoggerName().equals(DebugTrail.LOGGER_NAME))
        .map(ILoggingEvent::getFormattedMessage)
        .filter(line -> line.contains("workflow.aggregate.id=%s]".formatted(aggregate.getId())) || line
            .contains("workflow.aggregate.id=%s,".formatted(aggregate.getId())))
        .map(line -> line.substring(0, line.indexOf(':')))
        .toList();

  }

  @Test
  @DisplayName("A start which fails once can be followed from the call to the second dispatch, and nothing is at INFO")
  public void aRepeatedStartHasNoGap() throws Exception {

    listener.failNextDispatches(1);

    final var aggregate = transactionTemplate.execute(status -> {
      final var created = new Aggregate();
      created.setContent("trail");
      return processService.startWorkflow(created);
    });
    assertNotNull(aggregate);

    final var deadline = System.currentTimeMillis() + PATIENCE;
    while (!stepsOf(aggregate).contains("ADAPTER_RETURNED")) {
      assertTrue(System.currentTimeMillis() < deadline, "the start was not dispatched: "
          + stepsOf(aggregate));
      Thread.sleep(50);
    }

    final var ofTheOutbox = stepsOf(aggregate)
        .stream()
        .filter(step -> step.contains("OUTBOX") || step.equals("DISPATCH_FAILED") || step
            .equals("ADAPTER_RETURNED"))
        .toList();
    assertEquals(
        List
            .of(
                "PLANNED_IN_OUTBOX",
                "DISPATCHED_FROM_OUTBOX",
                "DISPATCH_FAILED",
                "PLANNED_AGAIN_IN_OUTBOX",
                "DISPATCHED_FROM_OUTBOX",
                "ADAPTER_RETURNED"),
        ofTheOutbox,
        stepsOf(aggregate).toString());

    final var atInfo = events
        .stream()
        .filter(event -> event.getLevel() == Level.INFO)
        .filter(event -> !event.getLoggerName().startsWith(THE_BPMS_DOUBLE))
        .map(event -> event.getLoggerName()
            + ": "
            + event.getFormattedMessage())
        .toList();
    assertTrue(atInfo.isEmpty(), atInfo.toString());

  }

}
