package org.example;

import java.nio.file.Path;
import java.time.Duration;

public class Main {
    public static void main(String[] args) {
        if (args.length < 2) {
            System.out.println("Usage: java -jar downloader.jar <URL> <DestinationFile>");
            System.out.println("Example: java -jar downloader.jar http://localhost:8080/my-local-file.txt ./output.txt");
            System.exit(1);
        }

        String url = args[0];
        Path destination = Path.of(args[1]);

        // In a real app, you might read these from application.properties
        var config = new DownloadConfig(4, Duration.ofSeconds(15));
        var downloader = new ParallelFileDownloader(config);

        try {
            downloader.download(url, destination);
        } catch (Exception e) {
            System.err.println("Error: " + e.getMessage());
            e.printStackTrace();
        }
    }
}