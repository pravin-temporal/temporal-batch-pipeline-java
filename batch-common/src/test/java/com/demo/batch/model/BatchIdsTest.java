package com.demo.batch.model;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class BatchIdsTest {

  @Test
  void batchWorkflowIdFollowsSpecFormat() {
    assertThat(BatchIds.batchWorkflowId("B20260915")).isEqualTo("batch-B20260915");
  }

  @Test
  void partitionWorkflowIdAddsRetrySuffixOnlyForRetries() {
    assertThat(BatchIds.partitionWorkflowId("B20260915", "P00001", 0))
        .isEqualTo("batch-B20260915-p-P00001");
    assertThat(BatchIds.partitionWorkflowId("B20260915", "P00001", 2))
        .isEqualTo("batch-B20260915-p-P00001-r2");
  }

  @Test
  void updateIdsAreFixedPerBatch() {
    assertThat(BatchIds.startUpdateId("B20260915")).isEqualTo("start-B20260915");
    assertThat(BatchIds.releaseUpdateId("B20260915")).isEqualTo("release-B20260915");
  }

  @Test
  void rejectsBlankIdentity() {
    assertThatThrownBy(() -> BatchIds.batchWorkflowId(" ")).isInstanceOf(IllegalArgumentException.class);
    assertThatThrownBy(() -> BatchIds.partitionWorkflowId("B1", "P1", -1))
        .isInstanceOf(IllegalArgumentException.class);
  }
}
