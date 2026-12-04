package com.demo.batch.model;

import static org.assertj.core.api.Assertions.assertThat;

import io.temporal.api.enums.v1.IndexedValueType;
import io.temporal.common.SearchAttributeKey;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.regex.Pattern;
import org.junit.jupiter.api.Test;

class BatchSearchAttributesTest {

  private static final Path SCRIPT = Path.of("../ops/register-search-attributes.sh");
  private static final Pattern ENTRY = Pattern.compile("^\\s*\"(\\w+)=(\\w+)\"\\s*$");

  /** The ops script must register exactly the keys the code upserts, with matching types. */
  @Test
  void opsScriptRegistersEveryKeyWithMatchingType() throws IOException {
    List<String> scriptEntries = Files.readAllLines(SCRIPT).stream()
        .map(ENTRY::matcher)
        .filter(m -> m.matches())
        .map(m -> m.group(1) + "=" + m.group(2))
        .toList();

    List<String> codeEntries = BatchSearchAttributes.ALL.stream()
        .map(k -> k.getName() + "=" + cliType(k))
        .toList();

    assertThat(scriptEntries).containsExactlyElementsOf(codeEntries);
  }

  private static String cliType(SearchAttributeKey<?> key) {
    IndexedValueType t = key.getValueType();
    return switch (t) {
      case INDEXED_VALUE_TYPE_KEYWORD -> "Keyword";
      case INDEXED_VALUE_TYPE_INT -> "Int";
      default -> throw new IllegalStateException("Unmapped search attribute type " + t);
    };
  }
}
