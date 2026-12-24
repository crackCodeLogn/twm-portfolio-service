package com.vv.personal.twm.portfolio.config;

import java.util.List;
import lombok.Getter;
import lombok.Setter;
import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.context.annotation.Configuration;

/**
 * @author Vivek
 * @since 2026-12-22
 */
@Getter
@Setter
@Configuration
@ConfigurationProperties(prefix = "fx")
public class FxConfig {
  private List<String> frontLoad;
}
