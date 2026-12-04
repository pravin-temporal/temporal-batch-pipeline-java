package com.demo.batch.mock;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

/**
 * Local stand-ins for the downstream systems: the catalog, the Extract and Transform job
 * services, the audit store, and a stats endpoint. Staging tables live in an in-memory H2 database.
 * Runs as a separate process, like real services.
 */
@SpringBootApplication
public class MockServicesApplication {

  public static void main(String[] args) {
    SpringApplication.run(MockServicesApplication.class, args);
  }
}
