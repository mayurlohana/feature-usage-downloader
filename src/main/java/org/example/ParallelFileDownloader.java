package org.example;

import java.io.IOException;
import java.io.InputStream;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.ByteBuffer;
import java.nio.channels.FileChannel;
import java.nio.file.AtomicMoveNotSupportedException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

public class ParallelFileDownloader {

    private final HttpClient client;
    private final DownloadConfig config;

    public ParallelFileDownloader(DownloadConfig config) {
        this.config = config;
        this.client = HttpClient.newBuilder()
                .connectTimeout(config.timeout())
                .followRedirects(HttpClient.Redirect.NEVER)
                .build();
    }

    public void download(String url, Path destination) {
        URI uri = validateUrl(url);
        Path normalizedDestination = prepareDestination(destination);
        Path parentDirectory = normalizedDestination.toAbsolutePath().getParent();
        Path tempFile = null;

        try {
            // 1. Send HEAD request
            var headRequest = HttpRequest.newBuilder(uri)
                    .method("HEAD", HttpRequest.BodyPublishers.noBody())
                    .timeout(config.timeout())
                    .build();

            var headResponse = client.send(headRequest, HttpResponse.BodyHandlers.discarding());
            ensureNoRedirect(headResponse);

            if (headResponse.statusCode() >= 400) {
                throw new DownloadException("Failed to fetch file info. HTTP Status: " + headResponse.statusCode());
            }

            boolean supportsRanges = headResponse.headers()
                    .firstValue("Accept-Ranges")
                    .map(val -> val.equals("bytes"))
                    .orElse(false);

            long contentLength = headResponse.headers()
                    .firstValueAsLong("Content-Length")
                    .orElseThrow(() -> new DownloadException("Server did not return Content-Length"));

            System.out.printf("Starting download. Size: %d bytes. Parallel support: %b%n", contentLength, supportsRanges);

            // 2. Prepare destination
            tempFile = Files.createTempFile(parentDirectory, normalizedDestination.getFileName().toString(), ".part");
            try (var fileChannel = FileChannel.open(tempFile,
                    StandardOpenOption.WRITE, StandardOpenOption.TRUNCATE_EXISTING)) {

                if (contentLength == 0) {
                    moveIntoPlace(tempFile, normalizedDestination);
                    System.out.println("Download complete: " + normalizedDestination.toAbsolutePath());
                    return;
                }

                if (!supportsRanges) {
                    System.out.println("Falling back to single-stream download...");
                    downloadChunk(uri, 0, contentLength - 1, fileChannel, false, false).join();
                    moveIntoPlace(tempFile, normalizedDestination);
                    return;
                }

                // 3. Start parallel downloads
                List<ChunkRange> ranges = partition(contentLength, config.numConnections());
                var futures = new ArrayList<CompletableFuture<Void>>();

                for (ChunkRange range : ranges) {
                    futures.add(downloadChunk(uri, range.start(), range.end(), fileChannel, true, true));
                }

                // 4. Wait for completion
                CompletableFuture.allOf(futures.toArray(new CompletableFuture[0])).join();
                moveIntoPlace(tempFile, normalizedDestination);
                System.out.println("Download complete: " + normalizedDestination.toAbsolutePath());
            }
        } catch (CompletionException e) {
            cleanupTempFile(tempFile);
            Throwable cause = e.getCause() == null ? e : e.getCause();
            throw new DownloadException("Download failed for URL: " + uri, cause);
        } catch (Exception e) {
            cleanupTempFile(tempFile);
            throw new DownloadException("Download failed for URL: " + uri, e);
        }
    }

    static List<ChunkRange> partition(long contentLength, int numConnections) {
        if (contentLength < 0) {
            throw new IllegalArgumentException("Content length must be non-negative");
        }
        if (numConnections < 1) {
            throw new IllegalArgumentException("Number of connections must be at least 1");
        }
        if (contentLength == 0) {
            return List.of();
        }

        int chunkCount = (int) Math.min(contentLength, numConnections);
        long baseChunkSize = contentLength / chunkCount;
        long remainder = contentLength % chunkCount;
        var ranges = new ArrayList<ChunkRange>();
        long start = 0;

        for (int i = 0; i < chunkCount; i++) {
            long currentChunkSize = baseChunkSize + (i < remainder ? 1 : 0);
            long end = start + currentChunkSize - 1;
            ranges.add(new ChunkRange(start, end));
            start = end + 1;
        }

        return ranges;
    }

    private CompletableFuture<Void> downloadChunk(
            URI uri,
            long start,
            long end,
            FileChannel fileChannel,
            boolean expectPartialContent,
            boolean includeRangeHeader
    ) {
        var requestBuilder = HttpRequest.newBuilder(uri)
                .GET()
                .timeout(config.timeout());
        if (includeRangeHeader) {
            requestBuilder.header("Range", "bytes=" + start + "-" + end);
        }
        var getRequest = requestBuilder.build();

        return client.sendAsync(getRequest, HttpResponse.BodyHandlers.ofInputStream())
                .thenAccept(response -> {
                    ensureNoRedirect(response);
                    validateChunkResponse(response, start, end, expectPartialContent);
                    try (InputStream is = response.body()) {
                        byte[] buffer = new byte[8192];
                        int bytesRead;
                        long currentPosition = start;

                        while ((bytesRead = is.read(buffer)) != -1) {
                            var byteBuffer = ByteBuffer.wrap(buffer, 0, bytesRead);
                            currentPosition = writeFully(fileChannel, byteBuffer, currentPosition);
                        }
                    } catch (IOException e) {
                        throw new DownloadException("Failed to write chunk to disk", e);
                    }
                });
    }

    private static URI validateUrl(String url) {
        URI uri = URI.create(url).normalize();
        String scheme = uri.getScheme();

        if (scheme == null || (!scheme.equalsIgnoreCase("http") && !scheme.equalsIgnoreCase("https"))) {
            throw new DownloadException("Only HTTP and HTTPS URLs are supported");
        }
        if (uri.getHost() == null || uri.getHost().isBlank()) {
            throw new DownloadException("URL must include a valid host");
        }
        if (uri.getUserInfo() != null) {
            throw new DownloadException("URLs with embedded credentials are not allowed");
        }

        return uri;
    }

    private static Path prepareDestination(Path destination) {
        Path absoluteDestination = destination.toAbsolutePath().normalize();
        Path parentDirectory = absoluteDestination.getParent();

        if (parentDirectory == null) {
            throw new DownloadException("Destination must include a parent directory");
        }

        try {
            Files.createDirectories(parentDirectory);
            if (Files.isSymbolicLink(absoluteDestination)) {
                throw new DownloadException("Refusing to write to a symbolic link destination");
            }
        } catch (IOException e) {
            throw new DownloadException("Failed to prepare destination path", e);
        }

        return absoluteDestination;
    }

    private static void moveIntoPlace(Path tempFile, Path destination) throws IOException {
        try {
            Files.move(tempFile, destination, StandardCopyOption.ATOMIC_MOVE, StandardCopyOption.REPLACE_EXISTING);
        } catch (AtomicMoveNotSupportedException e) {
            Files.move(tempFile, destination, StandardCopyOption.REPLACE_EXISTING);
        }
    }

    private static void cleanupTempFile(Path tempFile) {
        if (tempFile == null) {
            return;
        }

        try {
            Files.deleteIfExists(tempFile);
        } catch (IOException ignored) {
            // Best-effort cleanup only.
        }
    }

    private static void ensureNoRedirect(HttpResponse<?> response) {
        int statusCode = response.statusCode();
        if (statusCode >= 300 && statusCode < 400) {
            throw new DownloadException("Redirect responses are not allowed");
        }
    }

    private static void validateChunkResponse(HttpResponse<?> response, long start, long end, boolean expectPartialContent) {
        int statusCode = response.statusCode();
        if (expectPartialContent) {
            if (statusCode != 206) {
                throw new DownloadException("Expected HTTP 206 for ranged download but received " + statusCode);
            }

            String expectedContentRange = "bytes " + start + "-" + end + "/";
            String actualContentRange = response.headers()
                    .firstValue("Content-Range")
                    .orElseThrow(() -> new DownloadException("Missing Content-Range header for ranged download"))
                    .toLowerCase(Locale.ROOT);
            if (!actualContentRange.startsWith(expectedContentRange.toLowerCase(Locale.ROOT))) {
                throw new DownloadException("Unexpected Content-Range header: " + actualContentRange);
            }
            return;
        }

        if (statusCode != 200 && statusCode != 206) {
            throw new DownloadException("Unexpected status: " + statusCode);
        }
    }

    static long writeFully(FileChannel fileChannel, ByteBuffer byteBuffer, long position) throws IOException {
        long currentPosition = position;
        while (byteBuffer.hasRemaining()) {
            int written = fileChannel.write(byteBuffer, currentPosition);
            if (written <= 0) {
                throw new IOException("Failed to make forward progress while writing to disk");
            }
            currentPosition += written;
        }
        return currentPosition;
    }

    record ChunkRange(long start, long end) {
    }
}
