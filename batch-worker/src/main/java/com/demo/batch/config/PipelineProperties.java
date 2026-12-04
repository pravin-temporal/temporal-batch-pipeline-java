package com.demo.batch.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;

/**
 * Worker settings under {@code pipeline.*}, for activities only: workflows get their configuration
 * through their input.
 */
@ConfigurationProperties(prefix = "pipeline")
public record PipelineProperties(Endpoints endpoints, @DefaultValue StartupCheck startupCheck) {

  /** Base URLs of the downstream services (all served by mock-services locally). */
  public record Endpoints(String catalog, String extract, String transform, String audit) {}

  /** Describe the namespace at startup and fail fast if Temporal is unreachable. */
  public record StartupCheck(@DefaultValue("true") boolean enabled) {}
}
