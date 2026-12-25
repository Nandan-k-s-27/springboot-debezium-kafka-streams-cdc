package dev.ordercdc.config;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.HashMap;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.core.env.StandardEnvironment;
import org.springframework.core.env.SystemEnvironmentPropertySource;

class AppPropertiesTest {

  @Test
  void registryNeedsOnlyItsUrl() {
    assertThat(bind(Map.of()).registryConfig())
        .containsExactlyEntriesOf(Map.of("schema.registry.url", "https://registry"));
  }

  @Test
  void registryCredentialsCanComeFromEnvironmentVariables() {
    AppProperties app =
        bind(
            Map.of(
                "APP_SCHEMAREGISTRYPROPERTIES_BASIC_AUTH_CREDENTIALS_SOURCE", "USER_INFO",
                "APP_SCHEMAREGISTRYPROPERTIES_BASIC_AUTH_USER_INFO", "user:secret"));

    assertThat(app.registryConfig())
        .containsOnly(
            Map.entry("schema.registry.url", "https://registry"),
            Map.entry("basic.auth.credentials.source", "USER_INFO"),
            Map.entry("basic.auth.user.info", "user:secret"));
  }

  private static AppProperties bind(Map<String, Object> variables) {
    Map<String, Object> all = new HashMap<>(variables);
    all.put("APP_SCHEMAREGISTRYURL", "https://registry");
    all.put("APP_DEDUPEWINDOW", "PT24H");
    all.put("APP_WINDOWGRACE", "PT1M");
    all.put("APP_IDLETIMEOUT", "PT5M");
    String source = StandardEnvironment.SYSTEM_ENVIRONMENT_PROPERTY_SOURCE_NAME;
    StandardEnvironment environment = new StandardEnvironment();
    environment
        .getPropertySources()
        .replace(source, new SystemEnvironmentPropertySource(source, all));
    return Binder.get(environment).bind("app", AppProperties.class).get();
  }
}
