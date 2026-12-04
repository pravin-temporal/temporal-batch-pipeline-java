package com.demo.batch;

import static org.assertj.core.api.Assertions.assertThat;

import com.demo.batch.config.PipelineProperties;
import com.demo.batch.model.BatchIds;
import io.temporal.spring.boot.autoconfigure.properties.TemporalProperties;
import io.temporal.spring.boot.autoconfigure.properties.WorkerProperties;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

/**
 * Boots the worker against the starter's in-process test server and checks that application.yml
 * binds to the starter's properties. Unknown property names are silently ignored by Spring, so
 * this guards the capacity / virtual-thread settings the design depends on.
 */
@SpringBootTest(properties = {
    "spring.temporal.test-server.enabled=true",
    "pipeline.startup-check.enabled=false"
})
class WorkerConfigTest {

  @Autowired TemporalProperties temporal;
  @Autowired PipelineProperties pipeline;

  @Test
  void declaresBothTaskQueuesWithCapacity() {
    assertThat(temporal.getWorkers())
        .extracting(WorkerProperties::getTaskQueue)
        .containsExactly(BatchIds.TASK_QUEUE_ORCHESTRATION, BatchIds.TASK_QUEUE_EXTERNAL_IO);

    WorkerProperties orchestration = temporal.getWorkers().get(0);
    assertThat(orchestration.getCapacity().getMaxConcurrentWorkflowTaskExecutors()).isEqualTo(200);
    assertThat(orchestration.getCapacity().getMaxConcurrentActivityExecutors()).isEqualTo(50);

    WorkerProperties externalIo = temporal.getWorkers().get(1);
    assertThat(externalIo.getCapacity().getMaxConcurrentActivityExecutors()).isEqualTo(1200);
    assertThat(externalIo.getVirtualThreads().isUsingVirtualThreadsOnActivityWorker()).isTrue();
  }

  @Test
  void bindsDownstreamEndpoints() {
    assertThat(pipeline.endpoints().catalog()).isEqualTo("http://localhost:8090");
    assertThat(pipeline.endpoints().extract()).isEqualTo("http://localhost:8090");
    assertThat(pipeline.endpoints().transform()).isEqualTo("http://localhost:8090");
    assertThat(pipeline.endpoints().audit()).isEqualTo("http://localhost:8090");
  }
}
