# Feature Usage Downloader

This project is a Java-based file downloader that fetches files over HTTP or HTTPS.
It supports parallel chunk downloads when the server exposes byte-range support and falls back to a single-stream download otherwise.

## What We Did

- Built a downloader that:
  - validates input URLs
  - fetches file metadata with `HEAD`
  - downloads file chunks in parallel when `Accept-Ranges: bytes` is available
  - combines those chunks into the final file using positional file writes
  - falls back to a single-stream download when ranged downloads are not supported
- Added integrity and security protections:
  - blocks redirects
  - rejects non-HTTP(S) URLs
  - rejects URLs with embedded credentials
  - refuses symbolic-link destinations
  - writes to a temporary file and moves it into place after success
  - validates ranged responses before accepting chunk data
  - handles partial `FileChannel.write(...)` calls correctly
- Added automated tests for:
  - successful parallel downloads
  - single-stream fallback
  - tiny-file and empty-file handling
  - chunk partitioning
  - invalid ranged responses
  - timeout validation
  - security-sensitive cases such as redirects and symlink destinations

## How To Run

### Prerequisites

- Java 23
- Maven 3.x

### Run From Source

```bash
mvn compile
java -cp target/classes org.example.Main <URL> <DestinationFile>
```

Example:

```bash
java -cp target/classes org.example.Main http://localhost:8080/my-local-file.txt ./output.txt
```

### Build A Jar

```bash
mvn package
```

Then run the jar using your preferred packaging setup. The current project entry point is:

```text
org.example.Main
```

## How To Test

### Standard Maven Test Run

```bash
mvn test
```

### What The Tests Cover

The test suite verifies:

- parallel chunk download correctness
- final file reconstruction
- fallback behavior when ranged downloads are unavailable
- zero-length and very small file handling
- chunk partition logic
- validation of unsafe URLs and destinations
- cleanup of partial files on failure

## Notes

- Some tests start a local loopback HTTP server to verify end-to-end downloader behavior.
- In restricted sandboxes, those tests may require permission to bind a local port.
