package dev.jbroker.server;

import dev.jbroker.log.LogManager;
import dev.jbroker.protocol.ApiKeys;
import dev.jbroker.protocol.Errors;
import dev.jbroker.protocol.ProtocolException;
import dev.jbroker.protocol.Reader;

import java.io.BufferedInputStream;
import java.io.BufferedOutputStream;
import java.io.DataInputStream;
import java.io.DataOutputStream;
import java.io.EOFException;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.nio.BufferUnderflowException;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * A single Kafka-protocol broker node. Each client connection is served by its own virtual
 * thread, which reads one request, answers it and reads the next, so responses on a connection
 * always come back in request order, as the protocol requires.
 */
public final class Broker implements AutoCloseable {
    private static final Logger LOG = Logger.getLogger(Broker.class.getName());

    private final BrokerConfig config;
    private final LogManager logs;
    private final AppendSignal appendSignal = new AppendSignal();
    private final Set<Socket> clients = ConcurrentHashMap.newKeySet();
    private ServerSocket server;
    private RequestHandler handler;
    private Thread acceptor;
    private volatile boolean running;

    public Broker(BrokerConfig config) throws IOException {
        this.config = config;
        this.logs = new LogManager(config.dataDir, config.segmentBytes, config.fsync);
        for (Map.Entry<String, Integer> t : config.topics.entrySet()) {
            logs.createTopic(t.getKey(), t.getValue());
        }
    }

    public LogManager logs() { return logs; }

    /** Binds the listening socket and starts accepting connections. Returns the bound port. */
    public int start() throws IOException {
        server = new ServerSocket();
        server.setReuseAddress(true);
        server.bind(new InetSocketAddress(config.bindHost, config.port));
        int port = server.getLocalPort();
        handler = new RequestHandler(config, logs, appendSignal, port);
        running = true;
        acceptor = Thread.ofPlatform().name("jbroker-acceptor").start(this::acceptLoop);
        return port;
    }

    private void acceptLoop() {
        while (running) {
            try {
                Socket s = server.accept();
                s.setTcpNoDelay(true);
                clients.add(s);
                Thread.ofVirtual().name("conn-" + s.getRemoteSocketAddress()).start(() -> serve(s));
            } catch (IOException e) {
                if (running) LOG.warning("accept failed: " + e);
            }
        }
    }

    private void serve(Socket socket) {
        String peer = String.valueOf(socket.getRemoteSocketAddress());
        try (socket;
             DataInputStream in = new DataInputStream(new BufferedInputStream(socket.getInputStream(), 64 * 1024));
             DataOutputStream out = new DataOutputStream(new BufferedOutputStream(socket.getOutputStream(), 64 * 1024))) {
            while (running) {
                int size;
                try {
                    size = in.readInt();
                } catch (EOFException eof) {
                    return; // client closed the connection
                }
                if (size < 8 || size > config.maxRequestBytes) {
                    LOG.warning(peer + ": request size " + size + " out of range, closing connection");
                    return;
                }
                byte[] request = new byte[size];
                in.readFully(request);
                if (!handleRequest(peer, request, out)) return;
            }
        } catch (SocketException e) {
            if (running && config.verbose) LOG.info(peer + ": " + e.getMessage());
        } catch (IOException e) {
            if (running) LOG.warning(peer + ": " + e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            clients.remove(socket);
        }
    }

    /** Handles one request. Returns false if the connection must be closed. */
    private boolean handleRequest(String peer, byte[] request, DataOutputStream out)
            throws IOException, InterruptedException {
        Reader r = new Reader(request);
        short apiKey = r.int16();
        short version = r.int16();
        int correlationId = r.int32();
        ApiKeys api = ApiKeys.forId(apiKey);
        if (api == null) {
            LOG.warning(peer + ": unsupported API key " + apiKey + " (v" + version + "), closing connection");
            return false;
        }
        if (!api.supports(version)) {
            if (api == ApiKeys.API_VERSIONS) {
                // Answer in v0 format with UNSUPPORTED_VERSION and our ranges; the client retries.
                writeResponse(out, correlationId, handler.apiVersions((short) 0, Errors.UNSUPPORTED_VERSION));
                return true;
            }
            LOG.warning(peer + ": " + api + " v" + version + " is not supported, closing connection");
            return false;
        }
        byte[] body;
        try {
            r.string(); // client_id. Supported versions all use request header v1 (no tagged fields).
            body = handler.handle(api, version, r);
        } catch (BufferUnderflowException | ProtocolException e) {
            LOG.warning(peer + ": malformed " + api + " v" + version + " request (" + e + "), closing connection");
            return false;
        }
        if (config.verbose) LOG.info(peer + ": " + api + " v" + version + " correlation=" + correlationId);
        if (body != null) writeResponse(out, correlationId, body);
        return true;
    }

    private static void writeResponse(DataOutputStream out, int correlationId, byte[] body) throws IOException {
        out.writeInt(4 + body.length);
        out.writeInt(correlationId); // response header v0
        out.write(body);
        out.flush();
    }

    @Override
    public void close() throws IOException {
        running = false;
        if (server != null) server.close();
        for (Socket s : clients) {
            try { s.close(); } catch (IOException ignored) { }
        }
        if (acceptor != null) {
            try { acceptor.join(2000); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        }
        logs.close();
    }
}
