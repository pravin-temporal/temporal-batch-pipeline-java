package com.demo.batch.model;

import io.temporal.common.SearchAttributeKey;
import java.util.List;

/**
 * Custom search attributes. Each must be registered by
 * {@code ops/register-search-attributes.sh} before workflows can upsert it.
 *
 * <p>Batch and partition identity need no custom attributes: the parent is {@code WorkflowId =
 * 'batch-{batchId}'} and its children match the built-in {@code RootWorkflowId}.
 */
public final class BatchSearchAttributes {

  // Parent
  /** As-of date of the run, formatted yyyy-MM-dd (sorts and ranges correctly as a Keyword). */
  public static final SearchAttributeKey<String> BUSINESS_DATE = SearchAttributeKey.forKeyword("BatchBusinessDate");
  public static final SearchAttributeKey<String> STAGE = SearchAttributeKey.forKeyword("BatchStage");
  public static final SearchAttributeKey<String> SLA_STATUS = SearchAttributeKey.forKeyword("BatchSlaStatus");

  // Partition child
  /** Registered as type Int; the Java SDK models Int as Long. */
  public static final SearchAttributeKey<Long> UNITS_FAILED = SearchAttributeKey.forLong("PartitionUnitsFailed");

  /** All keys, in registration order. A test keeps the ops script in sync with this list. */
  public static final List<SearchAttributeKey<?>> ALL = List.of(BUSINESS_DATE, STAGE, SLA_STATUS, UNITS_FAILED);

  private BatchSearchAttributes() {}
}
