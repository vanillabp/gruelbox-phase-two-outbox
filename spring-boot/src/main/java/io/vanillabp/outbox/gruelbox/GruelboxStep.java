package io.vanillabp.outbox.gruelbox;

import io.vanillabp.integration.spi.observability.TrailStep;

/**
 * The steps this store adds to the trail of an action, see
 * {@link io.vanillabp.integration.spi.observability.DebugTrail}. The core writes the others for
 * every store: that an operation was planned, that it was dispatched, and that a dispatch failed.
 * What becomes of the entry in between is known here only.
 */
public enum GruelboxStep implements TrailStep {

  /**
   * The transaction which planned the operation committed, but VanillaBP does not dispatch yet.
   * The entry waits for the first poll.
   */
  KEPT_FOR_THE_FIRST_POLL,

  /**
   * A dispatch failed, and the entry is due again. The line names when.
   */
  PLANNED_AGAIN_IN_OUTBOX,

  /**
   * A dispatch failed, and the entry is not dispatched any more. An ERROR says so as well, because
   * somebody has to act on it.
   */
  BLOCKED_IN_OUTBOX

}
