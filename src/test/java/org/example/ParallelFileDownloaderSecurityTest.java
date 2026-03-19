package org.example;

import com.sun.net.httpserver.Headers;
import com.sun.net.httpserver.HttpExchange;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpServer;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.channels.FileChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Duration;
import java.util.List;
import java.util.Comparator;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ParallelFileDownloaderSecurityTest {

    @TempDir
    Path tempDir;

    @Test
    void rejectsEmbeddedCredentialsInUrls() {
        var downloader = new ParallelFileDownloader(new DownloadConfig(2, Duration.ofSeconds(2)));

        DownloadException exception = assertThrows(
                DownloadException.class,
                () -> downloader.download("http://user:pass@example.com/file.txt", tempDir.resolve("out.txt"))
        );

        assertTrue(exception.getMessage().contains("embedded credentials"));
    }

    @Test
    void rejectsRedirectResponses() throws Exception {
        try (TestServer server = new TestServer(exchange -> {
            exchange.getResponseHeaders().add("Location", "/final");
            exchange.sendResponseHeaders(302, -1);
            exchange.close();
        })) {
            var downloader = new ParallelFileDownloader(new DownloadConfig(2, Duration.ofSeconds(5)));

            DownloadException exception = assertThrows(
                    DownloadException.class,
                    () -> downloader.download(server.url("/redirect"), tempDir.resolve("out.txt"))
            );

            assertTrue(exception.getMessage().contains("Download failed"));
        }
    }

    @Test
    void rejectsSymlinkDestinations() throws Exception {
        Path realFile = tempDir.resolve("real.txt");
        Files.writeString(realFile, "safe", StandardCharsets.UTF_8);

        Path symlink = tempDir.resolve("link.txt");
        Files.createSymbolicLink(symlink, realFile.getFileName());

        var downloader = new ParallelFileDownloader(new DownloadConfig(2, Duration.ofSeconds(2)));

        DownloadException exception = assertThrows(
                DownloadException.class,
                () -> downloader.download("http://example.com/file.txt", symlink)
        );

        assertTrue(exception.getMessage().contains("symbolic link"));
        assertEquals("safe", Files.readString(realFile, StandardCharsets.UTF_8));
    }

    @Test
    void cleansUpPartialFileWhenRangedResponseIsInvalid() throws Exception {
        byte[] payload = "0123456789".repeat(8).getBytes(StandardCharsets.UTF_8);
        Path destination = tempDir.resolve("payload.txt");

        try (TestServer server = new TestServer(new InvalidRangeHandler(payload))) {
            var downloader = new ParallelFileDownloader(new DownloadConfig(4, Duration.ofSeconds(5)));

            assertThrows(
                    DownloadException.class,
                    () -> downloader.download(server.url("/payload"), destination)
            );
        }

        assertTrue(Files.notExists(destination));
        try (var files = Files.list(tempDir)) {
            assertEquals(0L, files.filter(path -> path.getFileName().toString().endsWith(".part")).count());
        }
    }

    @Test
    void downloadsFileWhenServerSupportsRanges() throws Exception {
        byte[] payload = "parallel-download-payload-".repeat(128).getBytes(StandardCharsets.UTF_8);
        Path destination = tempDir.resolve("parallel.txt");
        var handler = new RangeAwareHandler(payload);

        try (TestServer server = new TestServer(handler)) {
            var downloader = new ParallelFileDownloader(new DownloadConfig(4, Duration.ofSeconds(5)));
            downloader.download(server.url("/parallel"), destination);
        }

        assertTrue(Files.exists(destination));
        assertEquals(new String(payload, StandardCharsets.UTF_8), Files.readString(destination, StandardCharsets.UTF_8));
        assertEquals(
                List.of("bytes=0-831", "bytes=832-1663", "bytes=1664-2495", "bytes=2496-3327"),
                handler.recordedRanges().stream().sorted(Comparator.comparingInt(ParallelFileDownloaderSecurityTest::rangeStart)).toList()
        );
    }

    @Test
    void fallsBackToSingleStreamWhenRangesAreUnsupported() throws Exception {
        byte[] payload = "single-stream-content".repeat(64).getBytes(StandardCharsets.UTF_8);
        Path destination = tempDir.resolve("single.txt");

        try (TestServer server = new TestServer(new SingleStreamHandler(payload))) {
            var downloader = new ParallelFileDownloader(new DownloadConfig(4, Duration.ofSeconds(5)));
            downloader.download(server.url("/single"), destination);
        }

        assertTrue(Files.exists(destination));
        assertEquals(new String(payload, StandardCharsets.UTF_8), Files.readString(destination, StandardCharsets.UTF_8));
    }

    @Test
    void rejectsNonHttpSchemes() {
        var downloader = new ParallelFileDownloader(new DownloadConfig(2, Duration.ofSeconds(2)));

        DownloadException exception = assertThrows(
                DownloadException.class,
                () -> downloader.download("file:///tmp/test.txt", tempDir.resolve("out.txt"))
        );

        assertTrue(exception.getMessage().contains("Only HTTP and HTTPS"));
    }

    @Test
    void partitionCreatesNonOverlappingRangesThatCoverTheWholeFile() {
        assertEquals(
                List.of(
                        new ParallelFileDownloader.ChunkRange(0, 2),
                        new ParallelFileDownloader.ChunkRange(3, 5),
                        new ParallelFileDownloader.ChunkRange(6, 7),
                        new ParallelFileDownloader.ChunkRange(8, 9)
                ),
                ParallelFileDownloader.partition(10, 4)
        );
    }

    @Test
    void partitionLimitsRangesWhenFileIsSmallerThanConnectionCount() {
        assertEquals(
                List.of(
                        new ParallelFileDownloader.ChunkRange(0, 0),
                        new ParallelFileDownloader.ChunkRange(1, 1),
                        new ParallelFileDownloader.ChunkRange(2, 2)
                ),
                ParallelFileDownloader.partition(3, 8)
        );
    }

    @Test
    void downloadsTinyFileWithMoreConnectionsThanBytes() throws Exception {
        byte[] payload = "abc".getBytes(StandardCharsets.UTF_8);
        Path destination = tempDir.resolve("tiny.txt");
        var handler = new RangeAwareHandler(payload);

        try (TestServer server = new TestServer(handler)) {
            var downloader = new ParallelFileDownloader(new DownloadConfig(8, Duration.ofSeconds(5)));
            downloader.download(server.url("/tiny"), destination);
        }

        assertEquals("abc", Files.readString(destination, StandardCharsets.UTF_8));
        assertEquals(
                List.of("bytes=0-0", "bytes=1-1", "bytes=2-2"),
                handler.recordedRanges().stream().sorted(Comparator.comparingInt(ParallelFileDownloaderSecurityTest::rangeStart)).toList()
        );
    }

    @Test
    void createsEmptyFileForZeroLengthResponse() throws Exception {
        Path destination = tempDir.resolve("empty.txt");

        try (TestServer server = new TestServer(new EmptyFileHandler())) {
            var downloader = new ParallelFileDownloader(new DownloadConfig(4, Duration.ofSeconds(5)));
            downloader.download(server.url("/empty"), destination);
        }

        assertTrue(Files.exists(destination));
        assertEquals(0L, Files.size(destination));
    }

    @Test
    void rejectsNonPositiveTimeouts() {
        assertThrows(IllegalArgumentException.class, () -> new DownloadConfig(2, Duration.ZERO));
        assertThrows(IllegalArgumentException.class, () -> new DownloadConfig(2, Duration.ofSeconds(-1)));
    }

    @Test
    void writeFullyPersistsEntireBuffer() throws Exception {
        Path file = tempDir.resolve("write-fully.bin");
        byte[] payload = "write-fully-check".getBytes(StandardCharsets.UTF_8);

        try (FileChannel fileChannel = FileChannel.open(
                file,
                StandardOpenOption.CREATE_NEW,
                StandardOpenOption.WRITE,
                StandardOpenOption.READ
        )) {
            long finalPosition = ParallelFileDownloader.writeFully(fileChannel, java.nio.ByteBuffer.wrap(payload), 0);
            assertEquals(payload.length, finalPosition);
        }

        assertEquals("write-fully-check", Files.readString(file, StandardCharsets.UTF_8));
    }

    private static final class InvalidRangeHandler implements HttpHandler {
        private final byte[] payload;

        private InvalidRangeHandler(byte[] payload) {
            this.payload = payload;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
                Headers headers = exchange.getResponseHeaders();
                headers.add("Content-Length", String.valueOf(payload.length));
                headers.add("Accept-Ranges", "bytes");
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }

            Headers headers = exchange.getResponseHeaders();
            headers.add("Content-Length", String.valueOf(payload.length));
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream outputStream = exchange.getResponseBody()) {
                outputStream.write(payload);
            }
        }
    }

    private static final class RangeAwareHandler implements HttpHandler {
        private final byte[] payload;
        private final CopyOnWriteArrayList<String> recordedRanges = new CopyOnWriteArrayList<>();

        private RangeAwareHandler(byte[] payload) {
            this.payload = payload;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
                Headers headers = exchange.getResponseHeaders();
                headers.add("Content-Length", String.valueOf(payload.length));
                headers.add("Accept-Ranges", "bytes");
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }

            String rangeHeader = exchange.getRequestHeaders().getFirst("Range");
            if (rangeHeader == null || !rangeHeader.startsWith("bytes=")) {
                exchange.sendResponseHeaders(416, -1);
                exchange.close();
                return;
            }
            recordedRanges.add(rangeHeader);

            String[] parts = rangeHeader.substring("bytes=".length()).split("-", 2);
            int start = Integer.parseInt(parts[0]);
            int end = Integer.parseInt(parts[1]);
            int length = end - start + 1;

            Headers headers = exchange.getResponseHeaders();
            headers.add("Accept-Ranges", "bytes");
            headers.add("Content-Length", String.valueOf(length));
            headers.add("Content-Range", "bytes " + start + "-" + end + "/" + payload.length);
            exchange.sendResponseHeaders(206, length);
            try (OutputStream outputStream = exchange.getResponseBody()) {
                outputStream.write(payload, start, length);
            }
        }

        private List<String> recordedRanges() {
            return List.copyOf(recordedRanges);
        }
    }

    private static final class SingleStreamHandler implements HttpHandler {
        private final byte[] payload;

        private SingleStreamHandler(byte[] payload) {
            this.payload = payload;
        }

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
                Headers headers = exchange.getResponseHeaders();
                headers.add("Content-Length", String.valueOf(payload.length));
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }

            Headers headers = exchange.getResponseHeaders();
            headers.add("Content-Length", String.valueOf(payload.length));
            exchange.sendResponseHeaders(200, payload.length);
            try (OutputStream outputStream = exchange.getResponseBody()) {
                outputStream.write(payload);
            }
        }
    }

    private static final class EmptyFileHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            Headers headers = exchange.getResponseHeaders();
            headers.add("Content-Length", "0");
            if ("HEAD".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(200, -1);
                exchange.close();
                return;
            }

            exchange.sendResponseHeaders(200, -1);
            exchange.close();
        }
    }

    private static final class TestServer implements AutoCloseable {
        private final HttpServer server;

        private TestServer(HttpHandler handler) throws IOException {
            server = HttpServer.create(new InetSocketAddress(0), 0);
            server.createContext("/", handler);
            server.start();
        }

        private String url(String path) {
            return "http://127.0.0.1:" + server.getAddress().getPort() + path;
        }

        @Override
        public void close() {
            server.stop(0);
        }
    }

    private static int rangeStart(String rangeHeader) {
        String value = rangeHeader.substring("bytes=".length());
        return Integer.parseInt(value.substring(0, value.indexOf('-')));
    }
}
