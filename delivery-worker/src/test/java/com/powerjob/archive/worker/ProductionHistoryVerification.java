package com.powerjob.archive.worker;

import java.nio.file.Files;
import java.nio.file.Path;

/** Standalone launcher for the same strict external verifier used by the production registry. */
public final class ProductionHistoryVerification {
    private ProductionHistoryVerification() {}

    public static void main(String[] args) throws Exception {
        // Use only the reviewed test and helper scripts bundled on the executing Worker.
        var verifier = new RealExternalVerificationTest();
        if (args.length == 1 && "--probe".equals(args[0])) {
            if (!Files.isReadable(Path.of("/workspace/scripts/verify_archive_content.py"))
                    || !Files.isReadable(Path.of("/workspace/nodes/python/ftp_download_verify.py"))) {
                throw new IllegalStateException("Strict verification helpers are missing");
            }
            System.out.println("HISTORY VERIFIER CLASSPATH READY");
            return;
        }
        if (args.length != 0) {
            throw new IllegalArgumentException("Unknown history verifier command");
        }
        // This directory is a private tmpfs inside a short-lived verifier and isolated from Worker data.
        verifier.temp = Files.createTempDirectory("archive-history-real-verifier-");
        verifier.verifyRealDelivery();
    }
}
