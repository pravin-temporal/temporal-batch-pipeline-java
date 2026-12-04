package com.demo.batch.config;

import io.temporal.api.workflowservice.v1.DescribeNamespaceRequest;
import io.temporal.api.workflowservice.v1.DescribeNamespaceResponse;
import io.temporal.api.workflowservice.v1.GetSystemInfoRequest;
import io.temporal.client.WorkflowClient;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.ApplicationArguments;
import org.springframework.boot.ApplicationRunner;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBooleanProperty;
import org.springframework.stereotype.Component;

/**
 * Fails fast at startup if the worker cannot reach its Temporal namespace, and logs what it
 * connected to. Pollers only start for task queues that have registered types, so this is the
 * worker's connectivity proof until workflows and activities exist (P1).
 */
@Component
@ConditionalOnBooleanProperty(name = "pipeline.startup-check.enabled", matchIfMissing = true)
public class TemporalStartupCheck implements ApplicationRunner {

  private static final Logger log = LoggerFactory.getLogger(TemporalStartupCheck.class);

  private final WorkflowClient client;

  public TemporalStartupCheck(WorkflowClient client) {
    this.client = client;
  }

  @Override
  public void run(ApplicationArguments args) {
    var stubs = client.getWorkflowServiceStubs();
    String namespace = client.getOptions().getNamespace();
    var systemInfo = stubs.blockingStub().getSystemInfo(GetSystemInfoRequest.getDefaultInstance());
    DescribeNamespaceResponse ns = stubs.blockingStub()
        .describeNamespace(DescribeNamespaceRequest.newBuilder().setNamespace(namespace).build());
    log.info("Connected to Temporal: namespace={} state={} serverVersion={}",
        namespace, ns.getNamespaceInfo().getState(), systemInfo.getServerVersion());
  }
}
