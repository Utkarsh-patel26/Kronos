package io.kronos.cli;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;

/**
 * Command-line client for a Kronos cluster. Speaks the node HTTP API and follows
 * leader redirects, so any command may be aimed at any node.
 *
 * <pre>
 * kronos [--server URL] [--stale] &lt;command&gt; [args]
 *
 *   put     &lt;key&gt; &lt;value&gt;            write a value (redirects to leader)
 *   get     &lt;key&gt;                    read a value (linearizable; --stale for local)
 *   del     &lt;key&gt;                    delete a key
 *   cas     &lt;key&gt; &lt;expected&gt; &lt;new&gt;   atomic compare-and-swap
 *   batch   &lt;op&gt;...                  atomic multi-key write, e.g. batch put a 1 del b
 *   watch   &lt;key&gt;                    stream the key's changes (--once for a single event)
 *   list    [prefix]                 list keys (optionally by prefix)
 *   cluster                          print cluster state (roles, term, peers)
 *   health                           print this node's liveness
 *   help                             show this help
 * </pre>
 *
 * <p>The target node defaults to {@code http://localhost:8081} and can be set
 * with {@code --server URL} or the {@code KRONOS_SERVER} environment variable.
 */
public final class KronosCli {

    private static final String DEFAULT_SERVER = "http://localhost:8081";

    private static final int EXIT_OK     = 0;
    private static final int EXIT_ERROR  = 1;
    private static final int EXIT_USAGE  = 2;

    private static final int HTTP_OK        = 200;
    private static final int HTTP_NOT_FOUND = 404;

    /** Server-side long-poll window per watch round-trip. */
    private static final long WATCH_POLL_MS = 10_000;

    private KronosCli() {}

    public static void main(String[] args) {
        int code = run(args);
        if (code != EXIT_OK) {
            System.exit(code);
        }
    }

    /** Runs one CLI invocation and returns a process exit code (does not call {@code System.exit}). */
    static int run(String[] args) {
        String server = envServer();
        boolean stale = false;
        boolean once  = false;
        List<String> rest = new ArrayList<>();

        // Parse global options; collect the command and its operands.
        int i = 0;
        while (i < args.length) {
            String a = args[i];
            if (("--server".equals(a) || "-s".equals(a)) && i + 1 < args.length) {
                server = args[i + 1];
                i += 2;
            } else if (a.startsWith("--server=")) {
                server = a.substring("--server=".length());
                i++;
            } else if ("--stale".equals(a)) {
                stale = true;
                i++;
            } else if ("--once".equals(a)) {
                once = true;
                i++;
            } else {
                rest.add(a);
                i++;
            }
        }

        if (rest.isEmpty()) {
            printUsage();
            return EXIT_USAGE;
        }

        String command = rest.get(0);
        List<String> ops = rest.subList(1, rest.size());
        HttpKvClient client = new HttpKvClient(parseEndpoints(server));

        try {
            return dispatch(command, ops, client, stale, once);
        } catch (CliException e) {
            System.err.println("error: " + e.getMessage());
            return EXIT_ERROR;
        } catch (IOException e) {
            System.err.println("error: cannot reach " + server + ": " + describe(e));
            return EXIT_ERROR;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            System.err.println("error: interrupted");
            return EXIT_ERROR;
        }
    }

    private static int dispatch(String command, List<String> ops, HttpKvClient client,
                                boolean stale, boolean once)
            throws IOException, InterruptedException {
        switch (command) {
            case "put"             -> { return doPut(ops, client); }
            case "get"             -> { return doGet(ops, client, stale); }
            case "del", "delete"   -> { return doDelete(ops, client); }
            case "cas"             -> { return doCas(ops, client); }
            case "batch"           -> { return doBatch(ops, client); }
            case "watch"           -> { return doWatch(ops, client, once); }
            case "list", "keys"    -> { return doList(ops, client, stale); }
            case "cluster", "status" -> { return doCluster(client); }
            case "health"          -> { return doHealth(client); }
            case "fsck"            -> { return doFsck(ops); }
            case "bench"           -> { return doBench(ops, client); }
            case "help", "--help", "-h" -> { printUsage(); return EXIT_OK; }
            default -> {
                System.err.println("unknown command: " + command);
                printUsage();
                return EXIT_USAGE;
            }
        }
    }

    // -----------------------------------------------------------------------
    // Commands
    // -----------------------------------------------------------------------

    private static int doPut(List<String> ops, HttpKvClient client)
            throws IOException, InterruptedException {
        requireArgs(ops, 2, "put <key> <value>");
        HttpKvClient.Response r = client.put(ops.get(0), ops.get(1).getBytes(StandardCharsets.UTF_8));
        return reportWrite(r, "put");
    }

    private static int doGet(List<String> ops, HttpKvClient client, boolean stale)
            throws IOException, InterruptedException {
        requireArgs(ops, 1, "get <key>");
        HttpKvClient.Response r = client.get(ops.get(0), stale);
        if (r.status() == HTTP_OK) {
            // Write the raw value bytes straight through so binary values survive.
            System.out.write(r.body(), 0, r.body().length);
            System.out.flush();
            System.out.println();
            return EXIT_OK;
        }
        if (r.status() == HTTP_NOT_FOUND) {
            System.err.println("key not found");
            return EXIT_ERROR;
        }
        return reportFailure(r, "get");
    }

    private static int doDelete(List<String> ops, HttpKvClient client)
            throws IOException, InterruptedException {
        requireArgs(ops, 1, "del <key>");
        HttpKvClient.Response r = client.delete(ops.get(0));
        return reportWrite(r, "del");
    }

    private static int doCas(List<String> ops, HttpKvClient client)
            throws IOException, InterruptedException {
        requireArgs(ops, 3, "cas <key> <expected> <new>");
        HttpKvClient.Response r = client.cas(
            ops.get(0),
            ops.get(1).getBytes(StandardCharsets.UTF_8),
            ops.get(2).getBytes(StandardCharsets.UTF_8));
        // The CAS command always commits; the swap itself is conditional inside the
        // state machine, so a committed response means "applied", not "matched".
        return reportWrite(r, "cas");
    }

    /**
     * {@code batch put k1 v1 del k2 put k3 v3 ...} — all operations commit as one
     * Raft log entry, so they apply atomically.
     */
    private static int doBatch(List<String> ops, HttpKvClient client)
            throws IOException, InterruptedException {
        List<String> lines = parseBatchOps(ops);
        HttpKvClient.Response r = client.batch(lines);
        if (r.status() == HTTP_OK) {
            long index = extractLong(r.text(), "index");
            System.out.println("OK (" + lines.size() + " ops"
                + (index >= 0 ? ", index " + index : "") + ")");
            return EXIT_OK;
        }
        return reportFailure(r, "batch");
    }

    /** Translates CLI batch operands into the server's base64 line format. */
    static List<String> parseBatchOps(List<String> ops) {
        if (ops.isEmpty()) {
            throw new CliException("usage: batch put <key> <value> [put <k> <v> | del <k>]...");
        }
        List<String> lines = new ArrayList<>();
        int i = 0;
        while (i < ops.size()) {
            String op = ops.get(i);
            if ("put".equals(op)) {
                if (i + 2 >= ops.size()) {
                    throw new CliException("batch: 'put' needs <key> <value>");
                }
                lines.add("put " + b64(ops.get(i + 1)) + " " + b64(ops.get(i + 2)));
                i += 3;
            } else if ("del".equals(op)) {
                if (i + 1 >= ops.size()) {
                    throw new CliException("batch: 'del' needs <key>");
                }
                lines.add("del " + b64(ops.get(i + 1)));
                i += 2;
            } else {
                throw new CliException("batch: expected 'put' or 'del', got '" + op + "'");
            }
        }
        return lines;
    }

    /**
     * Long-polls the key in a loop, printing one line per observed change. With
     * {@code --once}, exits after the first change (useful for scripting).
     */
    private static int doWatch(List<String> ops, HttpKvClient client, boolean once)
            throws IOException, InterruptedException {
        requireArgs(ops, 1, "watch <key>");
        String key = ops.get(0);
        long rev = 0;

        while (true) {
            HttpKvClient.Response r = client.watch(key, rev, WATCH_POLL_MS);
            if (r.status() != HTTP_OK) {
                return reportFailure(r, "watch");
            }
            String body = r.text();
            long newRev = extractLong(body, "rev");
            if (newRev > rev) {
                rev = newRev;
            }
            if (body.contains("\"timeout\":true")) {
                continue; // no change this round — poll again from the same revision
            }
            if (body.contains("\"deleted\":true")) {
                System.out.println("DEL " + key + " (rev " + rev + ")");
            } else {
                String enc = extractStringField(body, "value");
                String val = enc == null
                    ? "" : new String(Base64.getDecoder().decode(enc), StandardCharsets.UTF_8);
                System.out.println("PUT " + key + " = " + val + " (rev " + rev + ")");
            }
            if (once) {
                return EXIT_OK;
            }
        }
    }

    private static int doList(List<String> ops, HttpKvClient client, boolean stale)
            throws IOException, InterruptedException {
        String prefix = ops.isEmpty() ? "" : ops.get(0);
        HttpKvClient.Response r = client.list(prefix, stale);
        if (r.status() == HTTP_OK) {
            System.out.println(r.text());
            return EXIT_OK;
        }
        return reportFailure(r, "list");
    }

    private static int doCluster(HttpKvClient client) throws IOException, InterruptedException {
        HttpKvClient.Response r = client.cluster();
        if (r.status() == HTTP_OK) {
            System.out.println(r.text());
            return EXIT_OK;
        }
        return reportFailure(r, "cluster");
    }

    private static int doHealth(HttpKvClient client) throws IOException, InterruptedException {
        HttpKvClient.Response r = client.health();
        System.out.println(r.text());
        return r.status() == HTTP_OK ? EXIT_OK : EXIT_ERROR;
    }

    // -----------------------------------------------------------------------
    // Item 126 — Offline fsck
    // -----------------------------------------------------------------------

    private static int doFsck(List<String> ops) {
        if (ops.isEmpty()) {
            System.err.println("usage: fsck <data-dir>");
            return EXIT_USAGE;
        }
        java.nio.file.Path dataDir = java.nio.file.Path.of(ops.get(0));
        if (!java.nio.file.Files.isDirectory(dataDir)) {
            System.err.println("[ERROR] not a directory: " + dataDir);
            return EXIT_ERROR;
        }
        boolean[] hasErrors = {false};

        // 1. Check term.meta
        java.nio.file.Path termMeta = dataDir.resolve("term.meta");
        if (!java.nio.file.Files.exists(termMeta)) {
            System.out.println("[WARN]  term.meta not found (fresh node?)");
        } else {
            try {
                byte[] bytes = java.nio.file.Files.readAllBytes(termMeta);
                if (bytes.length < 29) {
                    System.out.println("[WARN]  term.meta too short: " + bytes.length + " bytes");
                } else {
                    java.io.DataInputStream in = new java.io.DataInputStream(
                        new java.io.ByteArrayInputStream(bytes));
                    long magic = in.readLong();
                    if (magic != 0x4B524F4E5445524DL) {
                        System.out.printf("[ERROR] term.meta invalid magic: %x%n", magic);
                        hasErrors[0] = true;
                    } else {
                        long term = in.readLong();
                        boolean hasVote = in.readBoolean();
                        String votedFor = in.readUTF();
                        long commitIndex = in.readLong();
                        // Read CRC — payload up to this point
                        byte[] payload = new byte[bytes.length - 4];
                        System.arraycopy(bytes, 0, payload, 0, payload.length);
                        java.util.zip.CRC32 crc = new java.util.zip.CRC32();
                        crc.update(payload);
                        long computed = crc.getValue();
                        in = new java.io.DataInputStream(new java.io.ByteArrayInputStream(
                            bytes, bytes.length - 4, 4));
                        long stored = in.readInt() & 0xFFFFFFFFL;
                        if (computed != stored) {
                            System.out.printf("[ERROR] term.meta CRC mismatch (computed=%x stored=%x)%n",
                                computed, stored);
                            hasErrors[0] = true;
                        } else {
                            System.out.printf("[OK]    term.meta: term=%d hasVote=%b votedFor=%s"
                                + " commitIndex=%d%n", term, hasVote, votedFor, commitIndex);
                        }
                    }
                }
            } catch (IOException e) {
                System.out.println("[ERROR] term.meta read error: " + e.getMessage());
                hasErrors[0] = true;
            }
        }

        // 2. Check WAL segments
        java.nio.file.Path walDir = dataDir.resolve("wal");
        if (!java.nio.file.Files.isDirectory(walDir)) {
            System.out.println("[WARN]  wal/ directory not found");
        } else {
            try (java.nio.file.DirectoryStream<java.nio.file.Path> ds =
                     java.nio.file.Files.newDirectoryStream(walDir, "*.wal")) {
                java.util.List<java.nio.file.Path> segs = new java.util.ArrayList<>();
                for (java.nio.file.Path p : ds) {
                    segs.add(p);
                }
                segs.sort(java.util.Comparator.naturalOrder());
                if (segs.isEmpty()) {
                    System.out.println("[OK]    wal/ empty (fresh node or fully snapshotted)");
                }
                for (java.nio.file.Path seg : segs) {
                    if (!fsckWalSegment(seg)) {
                        hasErrors[0] = true;
                    }
                }
            } catch (IOException e) {
                System.out.println("[ERROR] wal/ scan error: " + e.getMessage());
                hasErrors[0] = true;
            }
        }

        // 3. Check snapshots
        java.nio.file.Path snapDir = dataDir.resolve("snapshots");
        if (!java.nio.file.Files.isDirectory(snapDir)) {
            System.out.println("[WARN]  snapshots/ directory not found");
        } else {
            try (java.nio.file.DirectoryStream<java.nio.file.Path> ds =
                     java.nio.file.Files.newDirectoryStream(snapDir, "*.snap")) {
                java.util.List<java.nio.file.Path> snaps = new java.util.ArrayList<>();
                for (java.nio.file.Path p : ds) {
                    snaps.add(p);
                }
                if (snaps.isEmpty()) {
                    System.out.println("[OK]    snapshots/ empty");
                }
                for (java.nio.file.Path snap : snaps) {
                    if (!fsckSnapshot(snap)) {
                        hasErrors[0] = true;
                    }
                }
            } catch (IOException e) {
                System.out.println("[ERROR] snapshots/ scan error: " + e.getMessage());
                hasErrors[0] = true;
            }
        }

        // 4. Check cluster.uuid
        java.nio.file.Path uuidFile = dataDir.resolve("cluster.uuid");
        if (java.nio.file.Files.exists(uuidFile)) {
            try {
                String uuid = java.nio.file.Files.readString(uuidFile,
                    StandardCharsets.UTF_8).trim();
                System.out.println("[OK]    cluster.uuid: " + uuid);
            } catch (IOException e) {
                System.out.println("[WARN]  cluster.uuid read error: " + e.getMessage());
            }
        } else {
            System.out.println("[WARN]  cluster.uuid not found");
        }

        if (hasErrors[0]) {
            System.out.println("fsck completed WITH ERRORS");
            return EXIT_ERROR;
        }
        System.out.println("fsck OK — no errors found");
        return EXIT_OK;
    }

    private static boolean fsckWalSegment(java.nio.file.Path seg) {
        try {
            byte[] bytes = java.nio.file.Files.readAllBytes(seg);
            if (bytes.length < 32) {
                System.out.println("[WARN]  WAL segment too short: " + seg.getFileName());
                return true;
            }
            java.nio.ByteBuffer hdr = java.nio.ByteBuffer.wrap(bytes, 0, 32);
            long magic = hdr.getLong();
            if (magic != 0x4B524F4E4F530000L) {
                System.out.printf("[ERROR] WAL segment %s invalid magic: %x%n", seg.getFileName(), magic);
                return false;
            }
            long firstIndex = hdr.getLong();
            int pos = 32;
            int records = 0;
            while (pos + 24 <= bytes.length) {
                java.nio.ByteBuffer rb = java.nio.ByteBuffer.wrap(bytes, pos, Math.min(24, bytes.length - pos));
                int recLen = rb.getInt();
                if (recLen <= 0) {
                    break;
                }
                if (pos + recLen > bytes.length) {
                    System.out.printf("[WARN]  WAL segment %s has torn tail at offset %d%n",
                        seg.getFileName(), pos);
                    break;
                }
                // [4 recLen][8 term][8 index][4 pLen][payload][4 CRC]
                if (recLen < 25) {
                    System.out.printf("[WARN]  WAL segment %s record too short at %d%n",
                        seg.getFileName(), pos);
                    break;
                }
                int pLen = java.nio.ByteBuffer.wrap(bytes, pos + 20, 4).getInt();
                if (pLen < 0 || pos + 24 + pLen + 4 > bytes.length) {
                    System.out.printf("[WARN]  WAL segment %s torn payload at %d%n",
                        seg.getFileName(), pos);
                    break;
                }
                java.util.zip.CRC32 crc = new java.util.zip.CRC32();
                crc.update(bytes, pos + 4, 16 + pLen);
                long computed = crc.getValue();
                long stored   = java.nio.ByteBuffer.wrap(bytes, pos + 24 + pLen, 4).getInt() & 0xFFFFFFFFL;
                if (computed != stored) {
                    System.out.printf("[ERROR] WAL segment %s CRC mismatch at offset %d%n",
                        seg.getFileName(), pos);
                    return false;
                }
                pos += recLen;
                records++;
            }
            System.out.printf("[OK]    WAL segment %s: firstIndex=%d records=%d%n",
                seg.getFileName(), firstIndex, records);
            return true;
        } catch (IOException e) {
            System.out.println("[ERROR] WAL segment " + seg.getFileName() + ": " + e.getMessage());
            return false;
        }
    }

    private static boolean fsckSnapshot(java.nio.file.Path snap) {
        try {
            byte[] bytes = java.nio.file.Files.readAllBytes(snap);
            if (bytes.length < 52) {
                System.out.println("[WARN]  snapshot too short: " + snap.getFileName());
                return true;
            }
            java.nio.ByteBuffer hdr = java.nio.ByteBuffer.wrap(bytes, 0, 48);
            long magic = hdr.getLong();
            if (magic != 0x534E415053484F54L) {
                System.out.printf("[ERROR] snapshot %s invalid magic: %x%n", snap.getFileName(), magic);
                return false;
            }
            long index   = hdr.getLong();
            long term    = hdr.getLong();
            long bodyLen = hdr.getLong();
            if (bodyLen < 0 || 48 + bodyLen + 4 > bytes.length) {
                System.out.printf("[ERROR] snapshot %s invalid bodyLen: %d%n",
                    snap.getFileName(), bodyLen);
                return false;
            }
            java.util.zip.CRC32 crc = new java.util.zip.CRC32();
            crc.update(bytes, 0, (int)(48 + bodyLen));
            long computed = crc.getValue();
            long stored   = java.nio.ByteBuffer.wrap(bytes, (int)(48 + bodyLen), 4).getInt() & 0xFFFFFFFFL;
            if (computed != stored) {
                System.out.printf("[ERROR] snapshot %s CRC mismatch%n", snap.getFileName());
                return false;
            }
            System.out.printf("[OK]    snapshot %s: index=%d term=%d bodyLen=%d%n",
                snap.getFileName(), index, term, bodyLen);
            return true;
        } catch (IOException e) {
            System.out.println("[ERROR] snapshot " + snap.getFileName() + ": " + e.getMessage());
            return false;
        }
    }

    // -----------------------------------------------------------------------
    // Helpers
    // -----------------------------------------------------------------------

    private static int reportWrite(HttpKvClient.Response r, String op) {
        if (r.status() == HTTP_OK) {
            long index = extractIndex(r.text());
            System.out.println(index >= 0 ? "OK (index " + index + ")" : "OK");
            return EXIT_OK;
        }
        return reportFailure(r, op);
    }

    private static int reportFailure(HttpKvClient.Response r, String op) {
        String body = r.text();
        System.err.println(op + " failed: HTTP " + r.status()
            + (body.isEmpty() ? "" : " " + body));
        return EXIT_ERROR;
    }

    private static void requireArgs(List<String> ops, int n, String usage) {
        if (ops.size() < n) {
            throw new CliException("usage: " + usage);
        }
    }

    /** Pulls the committed index out of a write response; -1 if absent. */
    static long extractIndex(String json) {
        return extractLong(json, "index");
    }

    /**
     * Pulls a non-negative numeric field out of a flat JSON response. Returns -1 if
     * absent — kept deliberately tiny to avoid pulling in a JSON parser.
     */
    static long extractLong(String json, String field) {
        String needle = "\"" + field + "\":";
        int at = json.indexOf(needle);
        if (at < 0) {
            return -1;
        }
        int i = at + needle.length();
        while (i < json.length() && json.charAt(i) == ' ') {
            i++;
        }
        int start = i;
        while (i < json.length() && Character.isDigit(json.charAt(i))) {
            i++;
        }
        if (i == start) {
            return -1;
        }
        try {
            return Long.parseLong(json.substring(start, i));
        } catch (NumberFormatException e) {
            return -1;
        }
    }

    /**
     * Pulls a quoted string field out of a flat JSON response; null if absent or not
     * a string. Only used for base64 payloads, which never contain escapes.
     */
    static String extractStringField(String json, String field) {
        String needle = "\"" + field + "\":\"";
        int at = json.indexOf(needle);
        if (at < 0) {
            return null;
        }
        int start = at + needle.length();
        int end = json.indexOf('"', start);
        return end < 0 ? null : json.substring(start, end);
    }

    private static String b64(String s) {
        return Base64.getEncoder().encodeToString(s.getBytes(StandardCharsets.UTF_8));
    }

    /** A human-readable description of a failure — some IOExceptions (e.g. connection
     *  refused) carry a null message, so fall back to the exception's simple class name. */
    private static String describe(Throwable t) {
        String msg = t.getMessage();
        return (msg != null && !msg.isBlank()) ? msg : t.getClass().getSimpleName();
    }

    private static String envServer() {
        String env = System.getenv("KRONOS_SERVER");
        return (env != null && !env.isBlank()) ? env.trim() : DEFAULT_SERVER;
    }

    /**
     * Splits a comma-separated endpoint list (item 36) into individual base URLs,
     * trimming blanks. {@code "http://a:8081, http://b:8082"} → two endpoints the
     * client tries in order, failing over when a node is unreachable.
     */
    static List<String> parseEndpoints(String server) {
        List<String> out = new ArrayList<>();
        for (String part : server.split(",")) {
            String s = part.trim();
            if (!s.isEmpty()) {
                out.add(s);
            }
        }
        if (out.isEmpty()) {
            out.add(DEFAULT_SERVER);
        }
        return out;
    }

    // -----------------------------------------------------------------------
    // Item 78 — Micro-benchmark
    // -----------------------------------------------------------------------

    /**
     * Simple throughput benchmark: writes N key-value pairs and measures latency.
     * Usage: bench [n=1000] [size=64]
     * n    = number of operations
     * size = value size in bytes
     */
    private static int doBench(List<String> ops, HttpKvClient client)
            throws IOException, InterruptedException {
        int n    = 1_000;
        int size = 64;
        if (ops.size() >= 1) {
            try { n    = Integer.parseInt(ops.get(0)); } catch (NumberFormatException e) { /* default */ }
        }
        if (ops.size() >= 2) {
            try { size = Integer.parseInt(ops.get(1)); } catch (NumberFormatException e) { /* default */ }
        }
        if (n <= 0 || size <= 0) {
            System.err.println("usage: bench [n=1000] [size=64]");
            return EXIT_USAGE;
        }

        byte[] value = new byte[size];
        java.util.Arrays.fill(value, (byte) 'x');

        long errors = 0;
        long latencyTotal = 0;
        long latencyMin   = Long.MAX_VALUE;
        long latencyMax   = 0;

        System.out.printf("bench: %d PUT operations, %d-byte values%n", n, size);
        long wallStart = System.nanoTime();

        for (int i = 0; i < n; i++) {
            String key = "bench:" + i;
            long t0 = System.nanoTime();
            HttpKvClient.Response r;
            try {
                r = client.put(key, value);
            } catch (IOException e) {
                errors++;
                continue;
            }
            long elapsed = System.nanoTime() - t0;
            if (r.status() == HTTP_OK || r.status() == 202) {
                latencyTotal += elapsed;
                if (elapsed < latencyMin) latencyMin = elapsed;
                if (elapsed > latencyMax) latencyMax = elapsed;
            } else {
                errors++;
            }
        }

        long wallMs = (System.nanoTime() - wallStart) / 1_000_000L;
        long ok = n - errors;
        double throughput = ok > 0 && wallMs > 0 ? (ok * 1000.0 / wallMs) : 0;
        double avgUs = ok > 0 ? latencyTotal / 1_000.0 / ok : 0;
        double minUs = latencyMin == Long.MAX_VALUE ? 0 : latencyMin / 1_000.0;
        double maxUs = latencyMax / 1_000.0;

        System.out.printf("results: ok=%d errors=%d wall=%dms throughput=%.1f ops/s%n",
            ok, errors, wallMs, throughput);
        System.out.printf("latency: avg=%.0fus min=%.0fus max=%.0fus%n", avgUs, minUs, maxUs);
        return errors > 0 ? EXIT_ERROR : EXIT_OK;
    }

    private static void printUsage() {
        System.out.println("""
            kronos - command-line client for a Kronos cluster

            usage: kronos [--server URL] [--stale] <command> [args]

              put     <key> <value>            write a value (redirects to leader)
              get     <key>                    read a value (linearizable; --stale for local)
              del     <key>                    delete a key
              cas     <key> <expected> <new>   atomic compare-and-swap
              batch   <op>...                  atomic multi-key write:
                                                 batch put k1 v1 del k2 put k3 v3
              watch   <key>                    stream changes (--once: exit after first)
              list    [prefix]                 list keys (--stale for local)
              cluster                          print cluster state
              health                           print this node's liveness
              bench   [n=1000] [size=64]       throughput micro-benchmark (PUT)
              help                             show this help

            The target node defaults to http://localhost:8081 and may be set with
            --server URL or the KRONOS_SERVER environment variable. --server accepts a
            comma-separated list of node URLs; the client fails over to the next node
            when one is unreachable (e.g. --server http://a:8081,http://b:8081).""");
    }
}
