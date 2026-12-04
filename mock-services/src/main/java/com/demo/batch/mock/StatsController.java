package com.demo.batch.mock;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.jspecify.annotations.Nullable;
import org.springframework.jdbc.core.simple.JdbcClient;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

/**
 * Health and per-batch stats. The stats feed the perf report and chaos assertions, so no
 * observability stack is needed. P0 reports staging row counts; P1+ adds job counters.
 * Versioned through the {@code API-Version} header, not the path.
 */
@RestController
@RequestMapping(path = "/mock", version = "1")
class StatsController {

  static final List<String> TABLES = List.of("STG_EXTRACT", "STG_TRANSFORM", "BATCH_AUDIT");

  private final JdbcClient jdbc;

  StatsController(JdbcClient jdbc) {
    this.jdbc = jdbc;
  }

  @GetMapping("/health")
  Map<String, Object> health() {
    return Map.of("status", "UP", "tables", rowCounts(null));
  }

  @GetMapping("/stats")
  Map<String, Object> stats(@RequestParam(required = false) @Nullable String batchId) {
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("batchId", batchId);
    out.put("rowCounts", rowCounts(batchId));
    return out;
  }

  private Map<String, Long> rowCounts(@Nullable String batchId) {
    Map<String, Long> counts = new LinkedHashMap<>();
    for (String table : TABLES) { // fixed allow-list, never user input
      var query = batchId == null
          ? jdbc.sql("SELECT COUNT(*) FROM " + table)
          : jdbc.sql("SELECT COUNT(*) FROM " + table + " WHERE batch_id = ?").param(batchId);
      counts.put(table, query.query(Long.class).single());
    }
    return counts;
  }
}
