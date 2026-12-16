package dev.jbroker;

import dev.jbroker.server.Broker;
import dev.jbroker.server.BrokerConfig;

import java.nio.file.Path;
import java.util.concurrent.CountDownLatch;

/** Command-line entry point: {@code java -jar jbroker.jar [options]}. */
public final class Main {
    private static final String USAGE = """
            Usage: java -jar jbroker.jar [options]

              --port N                 listen port (default 9092; 0 picks a free port)
              --host ADDR              bind address (default 0.0.0.0)
              --advertised-host NAME   host name given to clients in metadata (default localhost)
              --data-dir DIR           where partition logs are stored (default ./data)
              --topic NAME[:PARTS]     create a topic at startup (repeatable)
              --partitions N           partitions for auto-created topics (default 1)
              --no-auto-create         do not create unknown topics on metadata requests
              --segment-bytes N        roll to a new segment file after N bytes (default 128 MiB)
              --fsync                  fsync the log after every produce request
              --node-id N              broker id reported to clients (default 0)
              --verbose                log every request
            """;

    public static void main(String[] args) throws Exception {
        System.setProperty("java.util.logging.SimpleFormatter.format", "%1$tT.%1$tL %4$-7s %5$s%6$s%n");
        BrokerConfig cfg;
        try {
            cfg = parse(args);
        } catch (IllegalArgumentException e) {
            System.err.println("error: " + e.getMessage());
            System.err.print(USAGE);
            System.exit(2);
            return;
        }
        Broker broker = new Broker(cfg);
        int port = broker.start();
        // Tests and scripts wait for this line.
        System.out.println("jbroker listening on " + cfg.bindHost + ":" + port + " (data: "
                + cfg.dataDir.toAbsolutePath() + ")");
        System.out.flush();

        CountDownLatch stopped = new CountDownLatch(1);
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            try {
                broker.close();
            } catch (Exception e) {
                System.err.println("shutdown: " + e);
            }
            stopped.countDown();
        }));
        stopped.await();
    }

    static BrokerConfig parse(String[] args) {
        BrokerConfig c = new BrokerConfig();
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            switch (a) {
                case "--port" -> c.port = intArg(args, ++i, a);
                case "--host" -> c.bindHost = arg(args, ++i, a);
                case "--advertised-host" -> c.advertisedHost = arg(args, ++i, a);
                case "--data-dir" -> c.dataDir = Path.of(arg(args, ++i, a));
                case "--partitions" -> c.defaultPartitions = intArg(args, ++i, a);
                case "--no-auto-create" -> c.autoCreateTopics = false;
                case "--segment-bytes" -> c.segmentBytes = Long.parseLong(arg(args, ++i, a));
                case "--fsync" -> c.fsync = true;
                case "--node-id" -> c.nodeId = intArg(args, ++i, a);
                case "--verbose" -> c.verbose = true;
                case "--topic" -> {
                    String spec = arg(args, ++i, a);
                    int colon = spec.lastIndexOf(':');
                    String name = colon < 0 ? spec : spec.substring(0, colon);
                    int parts = colon < 0 ? 1 : Integer.parseInt(spec.substring(colon + 1));
                    c.topics.put(name, parts);
                }
                case "-h", "--help" -> {
                    System.out.print(USAGE);
                    System.exit(0);
                }
                default -> throw new IllegalArgumentException("unknown option " + a);
            }
        }
        if (c.defaultPartitions < 1) throw new IllegalArgumentException("--partitions must be at least 1");
        if (c.segmentBytes < 1024) throw new IllegalArgumentException("--segment-bytes must be at least 1024");
        return c;
    }

    private static String arg(String[] args, int i, String opt) {
        if (i >= args.length) throw new IllegalArgumentException(opt + " needs a value");
        return args[i];
    }

    private static int intArg(String[] args, int i, String opt) {
        try {
            return Integer.parseInt(arg(args, i, opt));
        } catch (NumberFormatException e) {
            throw new IllegalArgumentException(opt + " needs a number");
        }
    }
}
