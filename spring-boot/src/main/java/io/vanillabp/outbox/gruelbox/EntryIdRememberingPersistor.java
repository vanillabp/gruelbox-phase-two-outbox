package io.vanillabp.outbox.gruelbox;

import java.sql.SQLException;
import java.util.concurrent.atomic.AtomicReference;

import com.gruelbox.transactionoutbox.DefaultPersistor;
import com.gruelbox.transactionoutbox.Transaction;
import com.gruelbox.transactionoutbox.TransactionOutboxEntry;

import lombok.experimental.SuperBuilder;

/**
 * The persistor of gruelbox, which also tells the id of the entry a schedule wrote. Gruelbox makes
 * up that id while it schedules and does not return it. The store names it in the trail, so a
 * reader finds the entry again after a failed attempt, and in the table.
 * <p>
 * The id is taken where gruelbox writes the entry. So no statement is needed to ask for it, and it
 * is known for an entry without a unique request ID as well.
 */
@SuperBuilder
class EntryIdRememberingPersistor extends DefaultPersistor {

  /**
   * Where the id goes. It is only set while {@link #idOfTheEntryWrittenBy(Runnable)} runs. So work
   * the application schedules itself leaves nothing behind on its thread.
   */
  private static final ThreadLocal<AtomicReference<String>> WRITTEN = new ThreadLocal<>();

  /**
   * Runs a schedule and tells which entry it wrote.
   *
   * @param schedule Schedules one operation on the current thread
   * @return The id of the entry. <code>null</code> if the outbox has another persistor, because the
   *         application brings a gruelbox of its own
   */
  static String idOfTheEntryWrittenBy(
      final Runnable schedule) {

    final var written = new AtomicReference<String>();
    WRITTEN.set(written);
    try {
      schedule.run();
      return written.get();
    } finally {
      WRITTEN.remove();
    }

  }

  @Override
  public void save(
      final Transaction transaction,
      final TransactionOutboxEntry entry) throws SQLException {

    super.save(transaction, entry);
    final var written = WRITTEN.get();
    if (written != null) {
      written.set(entry.getId());
    }

  }

}
