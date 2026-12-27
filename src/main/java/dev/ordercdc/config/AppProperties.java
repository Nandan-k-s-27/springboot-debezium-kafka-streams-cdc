package dev.ordercdc.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.boot.context.properties.bind.DefaultValue;
import org.springframework.validation.annotation.Validated;

/**
 * The service's own settings.
 *
 * @param schemaRegistryProperties further settings of the registry client, such as credentials
 */
@Validated
@ConfigurationProperties("app")
record AppProperties(
    @NotBlank String schemaRegistryUrl,
    @DefaultValue Map<String, String> schemaRegistryProperties,
    @NotNull Duration dedupeWindow,
    @NotNull Duration windowGrace,
    @NotNull Duration idleTimeout) {

  Map<String, String> registryConfig() {
    Map<String, String> config = new HashMap<>(schemaRegistryProperties);
    config.put("schema.registry.url", schemaRegistryUrl);
    return config;
  }
}
