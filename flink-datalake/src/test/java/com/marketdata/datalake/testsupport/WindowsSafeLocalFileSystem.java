package com.marketdata.datalake.testsupport;

import org.apache.hadoop.fs.LocalFileSystem;
import org.apache.hadoop.fs.Path;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.hadoop.fs.permission.FsPermission;

import java.io.IOException;

/**
 * Hadoop {@code LocalFileSystem} variant that skips POSIX permission changes.
 *
 * <p>Iceberg's {@code HadoopFileIO} (used by {@code JdbcCatalog} for non-S3,
 * local-filesystem warehouse locations, as in our automated tests) ultimately calls
 * {@code RawLocalFileSystem.setPermission}, which on Windows requires a real
 * {@code winutils.exe} binary (via {@code HADOOP_HOME}) that is not present in this
 * environment and should not be auto-downloaded/executed as part of a test run.
 * Since test-local file permissions are irrelevant to proving Iceberg/Parquet
 * correctness, this class simply no-ops the permission call rather than failing the
 * test with {@code FileNotFoundException: HADOOP_HOME and hadoop.home.dir are unset}.
 * Used only in this module's test {@code Configuration}, never in production
 * (production uses {@code S3FileIO} against Garage, not {@code HadoopFileIO}).</p>
 */
public final class WindowsSafeLocalFileSystem extends LocalFileSystem {

    public WindowsSafeLocalFileSystem() {
        super(new NoPermissionRawLocalFileSystem());
    }

    private static final class NoPermissionRawLocalFileSystem extends RawLocalFileSystem {
        @Override
        public void setPermission(Path p, FsPermission permission) throws IOException {
            // Intentionally no-op; see class-level Javadoc above.
        }
    }
}
