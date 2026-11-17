package com.marketdata.observability.logging;

import ch.qos.logback.core.rolling.RollingFileAppender;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.zip.GZIPOutputStream;
import java.util.stream.Stream;

public final class RetainingRollingFileAppender<E> extends RollingFileAppender<E> {

    private String archiveDirectory;
    private String serviceName;
    private int maxArchiveFiles = 10;

    @Override
    public void start() {
        super.start();
        compressRotatedFiles();
        pruneArchives();
    }

    @Override
    public void rollover() {
        super.rollover();
        compressRotatedFiles();
        pruneArchives();
    }

    public void setArchiveDirectory(String archiveDirectory) {
        this.archiveDirectory = archiveDirectory;
    }

    public void setServiceName(String serviceName) {
        this.serviceName = serviceName;
    }

    public void setMaxArchiveFiles(int maxArchiveFiles) {
        this.maxArchiveFiles = maxArchiveFiles;
    }

    void pruneArchives() {
        if (!isRetentionConfigured()) {
            addError("Archive retention is not configured correctly");
            return;
        }
        String activeFileName = getRollingPolicy() == null ? null : getRollingPolicy().getActiveFileName();
        Path activeFile = activeFileName == null
                ? null : Path.of(activeFileName).toAbsolutePath().normalize();
        Path directory = Path.of(archiveDirectory);
        List<Archive> archives = new ArrayList<>();
        try (Stream<Path> files = Files.list(directory)) {
            for (Path file : files.toList()) {
                String name = file.getFileName().toString();
                if (!Files.isRegularFile(file)
                        || !name.startsWith(serviceName + "-")
                        || !name.endsWith(".jsonl.gz")
                        || (activeFile != null && file.toAbsolutePath().normalize().equals(activeFile))) {
                    continue;
                }
                archives.add(new Archive(file, Files.getLastModifiedTime(file)));
            }
        } catch (IOException e) {
            addError("Unable to inspect rolled log files for retention", e);
            return;
        }
        archives.sort(Comparator.comparing(Archive::modifiedAt).reversed()
                .thenComparing(archive -> archive.path().getFileName().toString()));
        for (int index = maxArchiveFiles; index < archives.size(); index++) {
            try {
                Files.deleteIfExists(archives.get(index).path());
            } catch (IOException e) {
                addError("Unable to remove expired rolled log file", e);
            }
        }
    }

    void compressRotatedFiles() {
        if (!isRetentionConfigured()) {
            addError("Archive compression is not configured correctly");
            return;
        }
        String activeFileName = getRollingPolicy() == null ? null : getRollingPolicy().getActiveFileName();
        Path activeFile = activeFileName == null
                ? null : Path.of(activeFileName).toAbsolutePath().normalize();
        try (Stream<Path> files = Files.list(Path.of(archiveDirectory))) {
            for (Path source : files.toList()) {
                String name = source.getFileName().toString();
                if (!Files.isRegularFile(source)
                        || !name.startsWith(serviceName + "-")
                        || !name.endsWith(".jsonl")
                        || (activeFile != null && source.toAbsolutePath().normalize().equals(activeFile))) {
                    continue;
                }
                compress(source);
            }
        } catch (IOException e) {
            addError("Unable to inspect uncompressed rolled log files", e);
        }
    }

    private boolean isRetentionConfigured() {
        return archiveDirectory != null && serviceName != null && maxArchiveFiles >= 0;
    }

    private void compress(Path source) {
        Path target = nextCompressedPath(source);
        boolean created = false;
        try {
            try (OutputStream output = new GZIPOutputStream(Files.newOutputStream(
                    target, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE))) {
                created = true;
                Files.copy(source, output);
            }
            Files.delete(source);
        } catch (IOException e) {
            if (created) {
                try {
                    Files.deleteIfExists(target);
                } catch (IOException cleanupError) {
                    e.addSuppressed(cleanupError);
                }
            }
            addError("Unable to compress rolled log file", e);
        }
    }

    private Path nextCompressedPath(Path source) {
        String name = source.getFileName().toString();
        Path target = source.resolveSibling(name + ".gz");
        if (!Files.exists(target)) {
            return target;
        }
        String stem = name.substring(0, name.length() - ".jsonl".length());
        int index = 1;
        do {
            target = source.resolveSibling(stem + "." + index++ + ".jsonl.gz");
        } while (Files.exists(target));
        return target;
    }

    private record Archive(Path path, FileTime modifiedAt) {
    }
}
