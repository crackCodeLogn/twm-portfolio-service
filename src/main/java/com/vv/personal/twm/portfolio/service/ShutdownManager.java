package com.vv.personal.twm.portfolio.service;

import lombok.RequiredArgsConstructor;
import org.springframework.boot.SpringApplication;
import org.springframework.context.ApplicationContext;
import org.springframework.stereotype.Component;

/**
 * @author Vivek
 * @since 2026-12-23
 */
@Component
@RequiredArgsConstructor
public class ShutdownManager {

  private final ApplicationContext context;

  public void shutdown(int returnCode) {
    int exitCode = SpringApplication.exit(context, () -> returnCode);
    System.exit(exitCode);
  }
}
