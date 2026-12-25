package dev.ordercdc.config;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import java.time.Duration;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

@Validated
@ConfigurationProperties("app")
record AppProperties(
    @NotBlank String schemaRegistryUrl,
    @NotNull Duration dedupeWindow,
    @NotNull Duration windowGrace,
    @NotNull Duration idleTimeout) {}
