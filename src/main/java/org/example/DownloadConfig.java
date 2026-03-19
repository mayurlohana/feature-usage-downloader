package org.example;

import java.time.Duration;

/**
 * Configuration for the ParallelFileDownloader.
 */
public record DownloadConfig(int numConnections, Duration timeout) {
    public DownloadConfig {
        if (numConnections < 1) {
            throw new IllegalArgumentException("Number of connections must be at least 1");
        }
    }
}
