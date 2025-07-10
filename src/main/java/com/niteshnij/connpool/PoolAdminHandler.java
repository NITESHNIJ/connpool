package com.niteshnij.connpool;

import com.sun.net.httpserver.*;
import io.prometheus.client.exporter.HTTPServer;
import io.prometheus.client.hotspot.DefaultExports;

import java.io.*;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;

/**
 * Lightweight HTTP admin server exposing:
 * <ul>
 *   <li>{@code GET /pool/stats} — JSON snapshot of pool statistics</li>
 *   <li>{@code GET /metrics}    — Prometheus text format</li>
 * </ul>
 *
 * <pre>{@code
 * PoolAdminHandler admin = new PoolAdminHandler(pool, metrics, 9090);
 * admin.start();
 * }</pre>
 */
public final class PoolAdminHandler<C> {

    private final Pool<C>        pool;
    private final PoolMetrics<C> poolMetrics;
    private final int            port;

    private HttpServer adminServer;

    public PoolAdminHandler(Pool<C> pool, PoolMetrics<C> metrics, int port) {
        this.pool        = pool;
        this.poolMetrics = metrics;
        this.port        = port;
    }

    public void start() throws IOException {
        // Prometheus metrics endpoint (uses built-in HTTPServer)
        DefaultExports.initialize();
        new HTTPServer(new InetSocketAddress(port + 1), io.prometheus.client.CollectorRegistry.defaultRegistry, true);

        // Pool stats JSON endpoint
        adminServer = HttpServer.create(new InetSocketAddress(port), 0);
        adminServer.createContext("/pool/stats", exchange -> {
            poolMetrics.collect(); // sync gauges before responding
            PoolStats s = pool.stats();
            String json = toJson(s);
            byte[] body = json.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
        });
        adminServer.createContext("/health", exchange -> {
            byte[] body = "OK".getBytes(StandardCharsets.UTF_8);
            exchange.sendResponseHeaders(200, body.length);
            try (OutputStream out = exchange.getResponseBody()) { out.write(body); }
        });
        adminServer.setExecutor(null);
        adminServer.start();
        System.out.println("PoolAdminHandler started on port " + port + " (/pool/stats) and " + (port + 1) + " (/metrics)");
    }

    public void stop() {
        if (adminServer != null) adminServer.stop(0);
    }

    private static String toJson(PoolStats s) {
        return "{"
            + "\"numOpen\":"             + s.getNumOpen()             + ","
            + "\"numIdle\":"             + s.getNumIdle()             + ","
            + "\"numInUse\":"            + s.getNumInUse()            + ","
            + "\"waitQueueDepth\":"      + s.getWaitQueueDepth()      + ","
            + "\"totalAcquired\":"       + s.getTotalAcquired()       + ","
            + "\"totalReleased\":"       + s.getTotalReleased()       + ","
            + "\"totalCreated\":"        + s.getTotalCreated()        + ","
            + "\"totalClosed\":"         + s.getTotalClosed()         + ","
            + "\"closedIdleTimeout\":"   + s.getClosedIdleTimeout()   + ","
            + "\"closedMaxLifetime\":"   + s.getClosedMaxLifetime()   + ","
            + "\"factoryErrors\":"       + s.getFactoryErrors()       + ","
            + "\"healthCheckFailures\":" + s.getHealthCheckFailures() + ","
            + "\"waitCount\":"           + s.getWaitCount()
            + "}";
    }
}
