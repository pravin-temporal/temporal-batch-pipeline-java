package com.demo.batch.model;

import org.jspecify.annotations.Nullable;

/**
 * Task queues and deterministic workflow / update IDs.
 *
 * <p>IDs are derived only from the batch id, so a scheduler rerun of {@code start} or
 * {@code release} attaches to the same batch instead of creating duplicate work.
 */
public final class BatchIds {

  /** Workflows, planning and audit activities. */
  public static final String TASK_QUEUE_ORCHESTRATION = "batch-orchestration";

  /** Extract + Transform submit/poll activities only. */
  public static final String TASK_QUEUE_EXTERNAL_IO = "batch-external-io";

  private BatchIds() {}

  /** Parent workflow ID: {@code batch-{batchId}}. */
  public static String batchWorkflowId(String batchId) {
    return "batch-" + requireText(batchId, "batchId");
  }

  /**
   * Partition child workflow ID: {@code batch-{batchId}-p-{partitionKey}}, with suffix
   * {@code -r{attempt}} for operator-triggered retry children (attempt &gt; 0).
   */
  public static String partitionWorkflowId(String batchId, String partitionKey, int attempt) {
    if (attempt < 0) {
      throw new IllegalArgumentException("attempt must be >= 0");
    }
    String id = batchWorkflowId(batchId) + "-p-" + requireText(partitionKey, "partitionKey");
    return attempt == 0 ? id : id + "-r" + attempt;
  }

  /** Update ID used by the scheduler's {@code start} job (Update-With-Start of awaitSubmitted). */
  public static String startUpdateId(String batchId) {
    return "start-" + requireText(batchId, "batchId");
  }

  /** Update ID used by the scheduler's {@code release} job. */
  public static String releaseUpdateId(String batchId) {
    return "release-" + requireText(batchId, "batchId");
  }

  private static String requireText(@Nullable String value, String name) {
    if (value == null || value.isBlank()) {
      throw new IllegalArgumentException(name + " must not be blank");
    }
    return value;
  }
}
