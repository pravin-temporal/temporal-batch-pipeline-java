package com.demo.batch.mock;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.resttestclient.autoconfigure.AutoConfigureRestTestClient;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.core.ParameterizedTypeReference;
import org.springframework.test.web.servlet.client.RestTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureRestTestClient
class MockServicesApplicationTest {

  private static final ParameterizedTypeReference<Map<String, Object>> JSON_OBJECT =
      new ParameterizedTypeReference<>() {};

  @Autowired RestTestClient http;

  @Test
  @SuppressWarnings("unchecked")
  void healthReportsUpAndAllStagingTablesExist() {
    Map<String, Object> body = http.get().uri("/mock/health")
        .exchange()
        .expectStatus().isOk()
        .expectBody(JSON_OBJECT)
        .returnResult().getResponseBody();

    assertThat(body).containsEntry("status", "UP");
    assertThat((Map<String, Object>) body.get("tables")).containsOnlyKeys(StatsController.TABLES);
  }

  @Test
  void statsFiltersByBatch() {
    Map<String, Object> body = http.get().uri("/mock/stats?batchId=B20260915")
        .header("API-Version", "1")
        .exchange()
        .expectStatus().isOk()
        .expectBody(JSON_OBJECT)
        .returnResult().getResponseBody();

    assertThat(body).containsEntry("batchId", "B20260915");
  }

  @Test
  void rejectsUnsupportedApiVersion() {
    http.get().uri("/mock/health")
        .header("API-Version", "2")
        .exchange()
        .expectStatus().isBadRequest();
  }
}
