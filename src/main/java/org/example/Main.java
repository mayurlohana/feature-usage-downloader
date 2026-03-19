package org.example;

import java.nio.file.Path;
import java.time.Duration;
import java.util.logging.Level;
import java.util.logging.Logger;

public class Main {
    private static final Logger LOGGER = Logger.getLogger(Main.class.getName());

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
            LOGGER.log(Level.SEVERE, "Download failed: " + e.getMessage(), e);
            System.exit(1);
        }
    }
}
