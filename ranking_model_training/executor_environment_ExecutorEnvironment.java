package diagnostics;

import java.io.InputStream;
import java.util.Scanner;
import java.util.concurrent.TimeUnit;
import org.apache.spark.SparkEnv;
import org.apache.spark.SparkFiles;
import org.apache.spark.sql.api.java.UDF1;

/** Run the bootstrap on an Executor JVM, without a Python Worker. */
public final class ExecutorEnvironment implements UDF1<String, String> {
    private static final long serialVersionUID = 1L;
    public String call(String request) throws Exception {
        // Serialize installs in the same Executor; they share the target cache.
        synchronized (ExecutorEnvironment.class) {
            int split = request.indexOf('\n');
            long seconds = Long.parseLong(request.substring(0, split));
            ProcessBuilder builder = new ProcessBuilder("/bin/sh", "-c", request.substring(split + 1));
            builder.redirectErrorStream(true);
            builder.environment().put("RECOMMEND_SPARK_FILES_ROOT", SparkFiles.getRootDirectory());
            builder.environment().put("RECOMMEND_EXECUTOR_ID", SparkEnv.get().executorId());
            Process process = builder.start();
            if (!process.waitFor(seconds, TimeUnit.SECONDS)) {
                process.destroyForcibly();
                return "BOOTSTRAP_TIMEOUT";
            }
            try (InputStream input = process.getInputStream(); Scanner scanner = new Scanner(input, "UTF-8")) {
                scanner.useDelimiter("\\A");
                String output = scanner.hasNext() ? scanner.next() : "";
                return process.exitValue() == 0 ? output : "BOOTSTRAP_FAILED\n" + output;
            }
        }
    }
}
