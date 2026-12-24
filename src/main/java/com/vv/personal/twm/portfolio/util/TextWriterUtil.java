package com.vv.personal.twm.portfolio.util;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import lombok.extern.slf4j.Slf4j;

/**
 * @author Vivek
 * @since 2026-12-24
 */
@Slf4j
public final class TextWriterUtil {

  private TextWriterUtil() {}

  public static boolean write(List<String> data, Path outputFile) {
    try {
      Files.write(outputFile, data, StandardCharsets.UTF_8);
      return true;
    } catch (Exception e) {
      log.error("Failed to write to output file: {}", outputFile, e);
    }
    return false;
  }
}
