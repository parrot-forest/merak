package merak.parrot;

import static org.junit.jupiter.api.Assertions.*;

import akka.actor.typed.ActorRef;
import akka.actor.typed.ActorSystem;
import akka.actor.typed.javadsl.AskPattern;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.*;
import java.net.InetAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicInteger;
import merak.MerakEngine;
import merak.cluster.api.RemoteTaskEnvelope;
import merak.cluster.api.RemoteTaskResult;
import merak.graph.ActorAgentGraph;
import merak.graph.TaskDescriptor;
import merak.scheme.MerakRuntimeHolder;
import merak.scheme.SchemeExecutionPool;
import merak.scheme.SchemeValueCodec;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import parrot.lang.scheme.EngineSecurityPolicy;
import parrot.lang.scheme.Reader;
import parrot.lang.scheme.Value;
import parrot.lang.scheme.akka.ReceptionEvent;
import parrot.lang.scheme.akka.SchemeMessage;
import parrot.lang.scheme.akka.SchemeParrotPort;
import parrot.lang.scheme.akka.TraceParent;
import parrot.protocol.jvm.BridgeActor;
import parrot.protocol.jvm.ComponentContext;

/**
 * Wave 5 verification for {@code merak-adapter-parrot}:
 * <ul>
 *   <li>{@code +datum} {@link MerakWireCodec#wrapAsyncReply} / {@code wrapAsyncError};</li>
 *   <li>{@link MerakGraphComponent} atomic {@code runId} dedup under 8-way concurrency &amp; accurate
 *       {@code FAILED} status reporting;</li>
 *   <li>{@link ParrotWireRemoteTaskTransport} JSON &amp; {@code +datum} dispatch + fail-closed
 *       {@code UNKNOWN} reconciliation;</li>
 *   <li>Real cross-process TCP Wire 1.0 test: live JVM {@link MerakGraphComponent} talking over a
 *       real TCP Wire 1.0 socket to a real Python 3 subprocess importing {@code parrot_protocol.wire}
 *       in BOTH JSON and {@code +datum} modes!</li>
 * </ul>
 */
@Timeout(45)
class Wave5ParrotWireAndDatumTest {
  private static final ObjectMapper MAPPER = new ObjectMapper();

  @Test
  void datumAsyncEnvelopeAtomicRunDedupFailedStatusAndWireTransportContract() throws Exception {
    // 1. +datum wrapAsyncReply round-trips cleanly via L0 Reader.readDatum
    byte[] innerDatum = "((status . \"SUCCEEDED\") (ok . #t))".getBytes(StandardCharsets.UTF_8);
    byte[] wrapped =
        MerakWireCodec.wrapAsyncReply(
            "cid-5", MerakWireCodec.TYPE_GRAPH_RUN_RESULT + MerakWireCodec.DATUM_SUFFIX, innerDatum);
    Value parsed =
        Reader.readDatum(
            "reply.sexp",
            new String(wrapped, StandardCharsets.UTF_8),
            EngineSecurityPolicy.dataOnly().resourceLimits());
    Map<String, Object> env = SchemeValueCodec.toMap(parsed);
    assertEquals("cid-5", env.get("correlationId"));
    assertEquals(Boolean.TRUE, env.get("ok"));
    assertEquals(MerakWireCodec.TYPE_GRAPH_RUN_RESULT + MerakWireCodec.DATUM_SUFFIX, env.get("typeKey"));

    // 2. Atomic runId dedup under 8 concurrent requests + accurate FAILED status reporting
    try (MerakEngine engine = MerakEngine.createAndStart();
        SchemeExecutionPool pool = new SchemeExecutionPool();
        MerakRuntimeHolder holder = new MerakRuntimeHolder(engine, pool)) {

      AtomicInteger executions = new AtomicInteger();
      holder.registerGraph(
          "counted",
          ActorAgentGraph.builder()
              .node(
                  "work",
                  List.of(),
                  () ->
                      ctx -> {
                        executions.incrementAndGet();
                        Thread.sleep(60);
                        ctx.setResult("n", 7);
                      })
              .build());
      holder.registerGraph(
          "boom",
          ActorAgentGraph.builder()
              .node("fail", List.of(), () -> ctx -> { throw new IllegalStateException("expected failure"); })
              .build());

      MerakGraphComponent comp = new MerakGraphComponent(holder);
      ActorSystem<Object> sys =
          ActorSystem.create(
              comp.behavior(
                  new ComponentContext(
                      "/user/merak-graph", "1", scala.Option.empty(), scala.Option.empty())),
              "wave5-graph-dedup");
      try {
        byte[] dedupReq =
            MAPPER.writeValueAsBytes(Map.of("graph", "counted", "runId", "dedup-race-1"));
        ExecutorService exec = Executors.newFixedThreadPool(8);
        try {
          CountDownLatch gate = new CountDownLatch(1);
          List<Future<Object>> futs = new ArrayList<>();
          for (int i = 0; i < 8; i++) {
            futs.add(
                exec.submit(
                    () -> {
                      gate.await();
                      return AskPattern.<Object, Object>ask(
                              sys,
                              (ActorRef<Object> replyTo) ->
                                  new BridgeActor.BridgeAsk(
                                      MerakWireCodec.TYPE_GRAPH_RUN, dedupReq, replyTo),
                              Duration.ofSeconds(10),
                              sys.scheduler())
                          .toCompletableFuture()
                          .get(10, TimeUnit.SECONDS);
                    }));
          }
          gate.countDown();
          for (Future<Object> f : futs) {
            assertInstanceOf(BridgeActor.BridgeReplyOk.class, f.get(10, TimeUnit.SECONDS));
          }
          assertEquals(
              1, executions.get(), "8 concurrent identical runIds MUST execute graph exactly ONCE");
        } finally {
          exec.shutdownNow();
        }

        // Failed graph MUST report status FAILED (never COMPLETED!)
        AskPattern.<Object, Object>ask(
                sys,
                (ActorRef<Object> replyTo) ->
                    new BridgeActor.BridgeAsk(
                        MerakWireCodec.TYPE_GRAPH_RUN,
                        encodeQuietly(Map.of("graph", "boom", "runId", "fail-run-1")),
                        replyTo),
                Duration.ofSeconds(10),
                sys.scheduler())
            .toCompletableFuture()
            .get(10, TimeUnit.SECONDS);

        Object statusReply =
            AskPattern.<Object, Object>ask(
                    sys,
                    (ActorRef<Object> replyTo) ->
                        new BridgeActor.BridgeAsk(
                            MerakWireCodec.TYPE_GRAPH_STATUS,
                            encodeQuietly(Map.of("runId", "fail-run-1")),
                            replyTo),
                    Duration.ofSeconds(5),
                    sys.scheduler())
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        BridgeActor.BridgeReplyOk statusOk =
            assertInstanceOf(BridgeActor.BridgeReplyOk.class, statusReply);
        @SuppressWarnings("unchecked")
        Map<String, Object> statusBody = MAPPER.readValue(statusOk.payload(), LinkedHashMap.class);
        assertEquals("FAILED", statusBody.get("state"));
      } finally {
        sys.terminate();
      }
    }

    // 3. ParrotWireRemoteTaskTransport: +datum dispatch + fail-closed UNKNOWN reconcile on network error
    SchemeParrotPort okPort =
        new SchemeParrotPort() {
          @Override
          public CompletionStage<SchemeMessage> ask(
              String path, SchemeMessage msg, Duration timeout, Optional<TraceParent> trace) {
            assertTrue(msg.typeKey().endsWith("+datum"));
            return CompletableFuture.completedStage(
                new SchemeMessage(
                    msg.typeKey(),
                    "((status . \"COMPLETED\") (workerId . \"pw-1\") (output . ((sum . 99))))"
                        .getBytes(StandardCharsets.UTF_8),
                    Optional.empty()));
          }

          @Override
          public CompletionStage<Void> tell(
              String path, SchemeMessage msg, Optional<TraceParent> trace) {
            return CompletableFuture.completedStage(null);
          }

          @Override
          public CompletionStage<Void> deliver(
              String path, SchemeMessage msg, Duration timeout, Optional<TraceParent> trace) {
            return CompletableFuture.completedStage(null);
          }

          @Override
          public Flow.Publisher<ReceptionEvent> subscribe(String key) {
            return sub -> {};
          }

          @Override
          public void close() {}
        };
    ParrotWireRemoteTaskTransport wireTransport =
        new ParrotWireRemoteTaskTransport(okPort, "/user/merak-worker", true, Duration.ofSeconds(5));
    RemoteTaskResult dispatched =
        wireTransport
            .dispatch(
                new RemoteTaskEnvelope(
                    "op-pw-1",
                    "run-1",
                    1L,
                    "pool.pw",
                    "math.add",
                    "1",
                    TaskDescriptor.Effect.WRITE,
                    Map.of("a", 40),
                    System.currentTimeMillis() + 10_000L,
                    null))
            .toCompletableFuture()
            .get(5, TimeUnit.SECONDS);
    assertEquals(RemoteTaskResult.Status.COMPLETED, dispatched.getStatus());
    assertEquals(99L, dispatched.getOutput().get("sum"));

    SchemeParrotPort brokenPort =
        new SchemeParrotPort() {
          @Override
          public CompletionStage<SchemeMessage> ask(
              String path, SchemeMessage msg, Duration timeout, Optional<TraceParent> trace) {
            return CompletableFuture.failedStage(new IOException("TCP connection reset"));
          }

          @Override
          public CompletionStage<Void> tell(
              String path, SchemeMessage msg, Optional<TraceParent> trace) {
            return CompletableFuture.completedStage(null);
          }

          @Override
          public CompletionStage<Void> deliver(
              String path, SchemeMessage msg, Duration timeout, Optional<TraceParent> trace) {
            return CompletableFuture.completedStage(null);
          }

          @Override
          public Flow.Publisher<ReceptionEvent> subscribe(String key) {
            return sub -> {};
          }

          @Override
          public void close() {}
        };
    ParrotWireRemoteTaskTransport brokenTransport =
        new ParrotWireRemoteTaskTransport(brokenPort, "/user/merak-worker", true, Duration.ofSeconds(5));
    RemoteTaskResult rec =
        brokenTransport.reconcile("pool.pw", "op-pw-2").toCompletableFuture().get(5, TimeUnit.SECONDS);
    assertEquals(
        RemoteTaskResult.Status.UNKNOWN,
        rec.getStatus(),
        "Unreachable Parrot Wire peer MUST return UNKNOWN, never NOT_STARTED");
  }

  @Test
  void realCrossProcessTcpParrotWire10JsonAndDatumBetweenJvmMerakAndPythonSubprocess(
      @TempDir Path tempDir) throws Exception {
    Path pythonInterop = resolveParrotPythonInterop();
    if (pythonInterop == null) {
      return;
    }

    try (MerakEngine engine = MerakEngine.createAndStart();
        SchemeExecutionPool pool = new SchemeExecutionPool();
        MerakRuntimeHolder holder = new MerakRuntimeHolder(engine, pool);
        ServerSocket serverSocket = new ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"))) {

      holder.registerGraph(
          "polyglot-echo",
          ActorAgentGraph.builder()
              .node(
                  "double",
                  List.of(),
                  () ->
                      ctx -> {
                        long v = ((Number) ctx.parameters().get("v").orElse(0)).longValue();
                        ctx.setResult("doubled", v * 2);
                      })
              .build());

      MerakGraphComponent comp = new MerakGraphComponent(holder);
      ActorSystem<Object> sys =
          ActorSystem.create(
              comp.behavior(
                  new ComponentContext(
                      "/user/merak-graph", "1", scala.Option.empty(), scala.Option.empty())),
              "wave5-wire-tcp");

      ExecutorService srvPool = Executors.newSingleThreadExecutor();
      try {
        srvPool.submit(
            () -> {
              try (Socket sock = serverSocket.accept()) {
                DataInputStream in =
                    new DataInputStream(new BufferedInputStream(sock.getInputStream()));
                OutputStream out = new BufferedOutputStream(sock.getOutputStream());
                for (int i = 0; i < 2; i++) {
                  byte[] lenBuf = in.readNBytes(4);
                  if (lenBuf.length < 4) break;
                  int bodyLen = ByteBuffer.wrap(lenBuf).order(ByteOrder.LITTLE_ENDIAN).getInt();
                  byte[] body = in.readNBytes(bodyLen);
                  ByteBuffer bb = ByteBuffer.wrap(body).order(ByteOrder.LITTLE_ENDIAN);
                  bb.get(); // ver
                  bb.get(); // ft
                  bb.getShort(); // flags
                  long cid = bb.getLong();
                  bb.get(); // hopCount
                  bb.get(); // hopLimit
                  bb.getInt(); // seq
                  bb.getShort(); // reserved
                  int pathLen = bb.getInt();
                  byte[] pathBytes = new byte[pathLen];
                  bb.get(pathBytes);
                  int keyLen = bb.getInt();
                  byte[] keyBytes = new byte[keyLen];
                  bb.get(keyBytes);
                  byte[] payload = new byte[bb.remaining()];
                  bb.get(payload);

                  String typeKey = new String(keyBytes, StandardCharsets.UTF_8);
                  Object reply =
                      AskPattern.<Object, Object>ask(
                              sys,
                              (ActorRef<Object> replyTo) ->
                                  new BridgeActor.BridgeAsk(typeKey, payload, replyTo),
                              Duration.ofSeconds(10),
                              sys.scheduler())
                          .toCompletableFuture()
                          .get(10, TimeUnit.SECONDS);
                  BridgeActor.BridgeReplyOk replyOk = (BridgeActor.BridgeReplyOk) reply;

                  byte[] replyKeyBytes = replyOk.typeKey().getBytes(StandardCharsets.UTF_8);
                  byte[] replyPayload = replyOk.payload();
                  int replyBodyLen = 28 + pathBytes.length + replyKeyBytes.length + replyPayload.length;
                  ByteBuffer outBuf =
                      ByteBuffer.allocate(4 + replyBodyLen).order(ByteOrder.LITTLE_ENDIAN);
                  outBuf.putInt(replyBodyLen);
                  outBuf.put((byte) 1); // WIRE_VERSION
                  outBuf.put((byte) 0x11); // FT_REPLY
                  outBuf.putShort((short) 0);
                  outBuf.putLong(cid);
                  outBuf.put((byte) 0);
                  outBuf.put((byte) 8);
                  outBuf.putInt(0);
                  outBuf.putShort((short) 0);
                  outBuf.putInt(pathBytes.length);
                  outBuf.put(pathBytes);
                  outBuf.putInt(replyKeyBytes.length);
                  outBuf.put(replyKeyBytes);
                  outBuf.put(replyPayload);
                  out.write(outBuf.array());
                  out.flush();
                }
              } catch (Exception ignored) {
              }
            });

        Path pyClient = tempDir.resolve("py_wire_client.py");
        Files.writeString(
            pyClient,
            """
            import socket, struct, sys
            from parrot_protocol import wire

            port = int(sys.argv[1])
            s = socket.create_connection(("127.0.0.1", port), timeout=10)

            def rpc(cid, type_key, body):
                payload = wire.encode_negotiated_payload(type_key, body)
                frame = wire.Frame(
                    ft=wire.FT_ASK,
                    cid=cid,
                    path="/user/merak-graph",
                    type_key=type_key,
                    payload=payload,
                    flags=0,
                )
                s.sendall(frame.encode())
                hdr = s.recv(4)
                assert len(hdr) == 4
                (blen,) = struct.unpack("<I", hdr)
                buf = b""
                while len(buf) < blen:
                    chunk = s.recv(blen - len(buf))
                    assert chunk
                    buf += chunk
                dec = wire.FrameDecoder()
                dec.feed(hdr + buf)
                reply = dec.next_frame()
                assert reply is not None
                assert reply.ft == wire.FT_REPLY
                assert reply.cid == cid
                return reply.type_key, wire.decode_negotiated_payload(reply.type_key, reply.payload)

            # 1. JSON over real Parrot Wire 1.0 TCP
            tk1, res1 = rpc(101, "bin:merak.graph.Run#v1", {"graph": "polyglot-echo", "inputs": {"v": 21}})
            assert tk1 == "bin:merak.graph.RunResult#v1", tk1
            assert res1["result"]["doubled"] == 42, res1

            # 2. +datum S-Expression over real Parrot Wire 1.0 TCP
            tk2, res2 = rpc(102, "bin:merak.graph.Run#v1+datum", {"graph": "polyglot-echo", "inputs": {"v": 33}})
            assert tk2 == "bin:merak.graph.RunResult#v1+datum", tk2
            assert res2["result"]["doubled"] == 66, res2

            s.close()
            print("CROSS_PROCESS_WIRE10_JSON_AND_DATUM_OK")
            """,
            StandardCharsets.UTF_8);

        ProcessBuilder pb =
            new ProcessBuilder(
                "python3", pyClient.toString(), String.valueOf(serverSocket.getLocalPort()));
        pb.environment().put("PYTHONPATH", pythonInterop.toAbsolutePath().toString());
        pb.redirectErrorStream(true);
        Process proc = pb.start();
        String output = new String(proc.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
        assertTrue(proc.waitFor(15, TimeUnit.SECONDS), "Python Wire 1.0 client timed out: " + output);
        assertEquals(0, proc.exitValue(), "Python Wire 1.0 client failed: " + output);
        assertTrue(output.contains("CROSS_PROCESS_WIRE10_JSON_AND_DATUM_OK"), output);
      } finally {
        srvPool.shutdownNow();
        sys.terminate();
      }
    }
  }

  private static byte[] encodeQuietly(Map<String, Object> body) {
    try {
      return MAPPER.writeValueAsBytes(body);
    } catch (Exception err) {
      throw new RuntimeException(err);
    }
  }

  private static Path resolveParrotPythonInterop() {
    Path cwd = Path.of("").toAbsolutePath();
    for (Path p = cwd; p != null; p = p.getParent()) {
      Path candidate = p.resolve("parrot").resolve("interop").resolve("python");
      if (Files.isDirectory(candidate.resolve("parrot_protocol"))) {
        return candidate;
      }
    }
    return null;
  }
}
