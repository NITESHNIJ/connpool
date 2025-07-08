package com.niteshnij.example;

import com.niteshnij.connpool.*;

import java.io.*;
import java.net.Socket;
import java.time.Duration;

/**
 * Example: TCP connection pool targeting a Redis-compatible server.
 *
 * <p>Run a local Redis (or just netcat for demo) and set HOST/PORT below.
 * Demonstrates acquire → send PING → read PONG → release, and MarkUnhealthy on error.
 */
public class TcpPoolExample {

    static final String HOST = "127.0.0.1";
    static final int    PORT = 6379;

    public static void main(String[] args) throws Exception {

        PoolConfig<Socket> config = PoolConfig
            .builder(
                (timeoutMs) -> {
                    Socket s = new Socket(HOST, PORT);
                    s.setSoTimeout((int) timeoutMs);
                    return s;
                },
                (s) -> {
                    if (!s.isClosed()) s.close();
                }
            )
            .minIdle(2)
            .maxIdle(5)
            .maxOpen(10)
            .acquireTimeout(Duration.ofSeconds(5))
            .idleTimeout(Duration.ofMinutes(5))
            .maxLifetime(Duration.ofMinutes(15))
            .healthCheck(s -> !s.isClosed() && s.isConnected())
            .build();

        Pool<Socket> pool = new PoolBuilder<>(config).build();
        Thread.sleep(200); // let pre-warm complete

        System.out.println("Pool stats after pre-warm: " + pool.stats());

        // perform 5 PING → PONG round-trips
        for (int i = 0; i < 5; i++) {
            PooledConn<Socket> conn = pool.acquire(2000);
            try {
                Socket s = conn.get();
                PrintWriter  out = new PrintWriter(new BufferedWriter(new OutputStreamWriter(s.getOutputStream())));
                BufferedReader in = new BufferedReader(new InputStreamReader(s.getInputStream()));

                out.print("*1\r\n$4\r\nPING\r\n");
                out.flush();

                String response = in.readLine();
                System.out.printf("PING #%d response: %s%n", i + 1, response);
            } catch (IOException e) {
                System.err.println("Error on connection: " + e.getMessage());
                conn.markUnhealthy(); // pool will discard and close this conn
            } finally {
                conn.release();
            }
        }

        System.out.println("Pool stats after 5 pings: " + pool.stats());
        pool.close();
        System.out.println("Pool closed.");
    }
}
