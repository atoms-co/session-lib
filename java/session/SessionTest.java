package co.atoms.lib.net.session;

import static co.atoms.lib.net.session.testing.Asserts.assertCondition;
import static co.atoms.lib.net.session.testing.Asserts.assertElement;
import static co.atoms.lib.net.session.testing.Asserts.assertElementPresent;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import co.atoms.lib.net.location.proto.Instance;
import co.atoms.lib.net.session.proto.Message;
import co.atoms.lib.net.session.testing.MutableClock;
import com.google.common.base.Ticker;
import io.grpc.stub.StreamObserver;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneId;
import java.time.ZoneOffset;
import java.util.Objects;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import javax.annotation.Nullable;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

public class SessionTest {

  private static final Instant INSTANT = Instant.parse("2021-01-01T11:22:33Z");

  private static final Instance INSTANCE =
      Instance.newBuilder().setId("instance-id").build();
  private static final Instance SERVER =
      Instance.newBuilder().setId("server-id").build();

  // Runs the fixture's session loop; JUnit creates a new instance per test.
  private final ExecutorService executor = Executors.newSingleThreadExecutor();
  private @Nullable StreamObserver<Msg> fromServer;

  @AfterEach
  public void tearDown() throws InterruptedException {
    // Completing the stream terminates the session, which ends its loop.
    if (fromServer != null) {
      fromServer.onCompleted();
    }
    executor.shutdown();
    assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS), "session loop did not stop");
  }

  @Test
  public void streamCompletedBeforeEstablishing() {
    var deps = setupDeps();
    var session = deps.session;

    // Close the stream
    deps.in.onCompleted();

    assertElement(deps.terminated, true);
    assertCondition(session::isTerminated);
  }

  @Test
  public void sessionClosedBeforeEstablishing() {
    var deps = setupDeps();
    var session = deps.session;

    var executor = Executors.newSingleThreadExecutor();

    // awaitEstablishedOrTerminated methods should finish when session is terminated
    LinkedBlockingQueue<Boolean> terminatedSignals = new LinkedBlockingQueue<>();
    executor.submit(
        () -> {
          terminatedSignals.add(true);
          session.awaitEstablishedOrTerminated(Duration.ofMillis(300));
          terminatedSignals.add(true);
        });
    assertElement(terminatedSignals, true, "expected awaitTerminated to start");

    executor.submit(
        () -> {
          session.awaitEstablishedOrTerminated();
          terminatedSignals.add(true);
        });

    assertFalse(session.isTerminated());

    // Close the session
    deps.in.onNext(new Msg(Messages.createClosed("")));

    assertElement(deps.terminated, true);

    assertElement(terminatedSignals, true, "expected awaitEstablishedOrTerminated to finish");
    assertElement(terminatedSignals, true, "expected awaitEstablishedOrTerminated to finish");

    assertCondition(session::isTerminated);
  }

  @Test
  public void sessionExpiredBeforeEstablishing() {
    var deps = setupDeps();
    var elapsed = deps.elapsed;
    var session = deps.session;

    // Wait till session is waiting for established
    assertCondition(() -> elapsed.getCount() > 3);

    // Advance elapsed time to expire the session
    elapsed.advance(Duration.ofSeconds(11));
    session.notifyLock();

    assertElementPresent(deps.exceptions, "expected stream to be terminated with an exception");
    assertCondition(session::isTerminated);
  }

  @Test
  public void sessionCompletedAfterEstablishing() {
    var deps = setupDeps();
    var session = deps.session;

    deps.establish();

    // Send a regular message from the server
    var fromMsg = new Msg("from-server");
    deps.in.onNext(fromMsg);
    assertElement(deps.toClient, fromMsg, "expected message from server");

    // Send a regular message to the server
    var toMsg = new Msg("to-server");
    session.sendAsync(toMsg);
    assertElement(deps.sent, toMsg, "expected message to server");

    // Close the stream
    deps.in.onCompleted();

    assertElement(deps.terminated, true);
    assertCondition(session::isTerminated);
  }

  @Test
  public void sessionClosedAfterEstablishing() {
    var deps = setupDeps();
    var session = deps.session;

    deps.establish();

    // Send a regular message from the server
    var fromMsg = new Msg("from-server");
    deps.in.onNext(fromMsg);
    assertElement(deps.toClient, fromMsg, "expected message from server");

    // Send a regular message to the server
    var toMsg = new Msg("to-server");
    session.sendAsync(toMsg);
    assertElement(deps.sent, toMsg, "expected message to server");

    // Close the session
    deps.in.onNext(new Msg(Messages.createClosed("")));

    assertElement(deps.terminated, true);
    assertCondition(session::isTerminated);
  }

  @Test
  public void sessionSendsClosedMessage() {
    var deps = setupDeps();
    var session = deps.session;

    deps.establish();

    // Send a closed message to the server
    session.sendClosedAsync();
    assertElement(
        deps.sent, new Msg(Messages.createClosed("")), "expected closed message to server");

    // Send a closed message with text to the server
    session.sendClosedByErrorAsync(new RuntimeException("some error"));
    assertElement(
        deps.sent,
        new Msg(Messages.createClosed("java.lang.RuntimeException: some error")),
        "expected closed message to server");

    // Close the session
    deps.in.onNext(new Msg(Messages.createClosed("")));

    assertElement(deps.terminated, true);
    assertCondition(session::isTerminated);
  }

  @Test
  public void sessionExpiredAfterEstablishing() {
    var deps = setupDeps();
    var session = deps.session;

    deps.establish();

    // Send a regular message from the server
    var fromMsg = new Msg("from-server");
    deps.in.onNext(fromMsg);
    assertElement(deps.toClient, fromMsg, "expected message from server");

    // Send a regular message to the server
    var toMsg = new Msg("to-server");
    session.sendAsync(toMsg);
    assertElement(deps.sent, toMsg, "expected message to server");

    // Advance elapsed time to expire the session
    deps.elapsed.advance(Duration.ofSeconds(11));
    session.notifyLock();

    assertElementPresent(deps.exceptions);
    assertCondition(session::isTerminated);
  }

  @Test
  public void awaitForTermination() {
    var deps = setupDeps();
    var elapsed = deps.elapsed;
    var session = deps.session;

    var executor = Executors.newSingleThreadExecutor();
    LinkedBlockingQueue<Boolean> signals = new LinkedBlockingQueue<>();

    // awaitEstablishedOrTerminated should wait given duration and finish
    executor.submit(
        () -> {
          signals.add(true);
          session.awaitEstablishedOrTerminated(Duration.ofMillis(300));
          signals.add(true);
        });
    assertElement(signals, true, "expected awaitEstablishedOrTerminated to start");
    var count = new AtomicInteger(elapsed.getCount());

    // Wait till session is waiting for awaitEstablishedOrTerminated
    assertCondition(() -> elapsed.getCount() > count.get() + 2);

    // Advance elapsed time to stop waiting
    deps.elapsed.advance(Duration.ofMillis(301));
    session.notifyLock();

    assertElement(signals, true, "expected awaitEstablishedOrTerminated to finish");
    assertFalse(session.isTerminated());
    assertFalse(session.isEstablished());

    // awaitTerminated should wait given duration and finish
    executor.submit(
        () -> {
          signals.add(true);
          session.awaitTerminated(Duration.ofMillis(300));
          signals.add(true);
        });
    assertElement(signals, true, "expected awaitTerminated to start");
    count.set(elapsed.getCount());

    // Wait till session is waiting for awaitEstablishedOrTerminated
    assertCondition(() -> elapsed.getCount() > count.get() + 2);

    // Advance elapsed time to stop waiting
    deps.elapsed.advance(Duration.ofMillis(301));
    session.notifyLock();

    assertElement(signals, true, "expected awaitTerminated to finish");
    assertFalse(session.isTerminated());
    assertFalse(session.isEstablished());

    // awaitEstablishedOrTerminated methods should finish when session is established
    count.set(elapsed.getCount());
    LinkedBlockingQueue<Boolean> establishedSignals = new LinkedBlockingQueue<>();
    executor.submit(
        () -> {
          establishedSignals.add(true);
          session.awaitEstablishedOrTerminated(Duration.ofMillis(300));
          establishedSignals.add(true);
        });
    assertElement(establishedSignals, true, "expected awaitEstablishedOrTerminated to start");
    count.set(elapsed.getCount());

    // Wait till session is waiting for awaitEstablishedOrTerminated
    assertCondition(() -> elapsed.getCount() > count.get() + 2);

    executor.submit(
        () -> {
          session.awaitEstablishedOrTerminated();
          establishedSignals.add(true);
        });

    // Establish the session to stop waiting
    deps.establish();
    session.notifyLock();

    assertElement(establishedSignals, true, "expected awaitEstablishedOrTerminated to finish");
    assertElement(establishedSignals, true, "expected awaitEstablishedOrTerminated to finish");

    assertFalse(session.isTerminated());
    assertTrue(session.isEstablished());

    // awaitTerminated methods should finish when session is terminated
    count.set(elapsed.getCount());
    LinkedBlockingQueue<Boolean> terminatedSignals = new LinkedBlockingQueue<>();
    executor.submit(
        () -> {
          terminatedSignals.add(true);
          session.awaitTerminated(Duration.ofMillis(300));
          terminatedSignals.add(true);
        });
    assertElement(terminatedSignals, true, "expected awaitTerminated to start");
    count.set(elapsed.getCount());

    // Wait till session is waiting for awaitEstablishedOrTerminated
    assertCondition(() -> elapsed.getCount() > count.get() + 2);

    executor.submit(
        () -> {
          session.awaitTerminated();
          terminatedSignals.add(true);
        });

    assertFalse(session.isTerminated());

    // Close the session to stop waiting
    deps.in.onNext(new Msg(Messages.createClosed("")));
    session.notifyLock();

    assertElement(deps.terminated, true);
    assertCondition(session::isTerminated);

    assertElement(terminatedSignals, true, "expected awaitTerminated to finish");
    assertElement(terminatedSignals, true, "expected awaitTerminated to finish");
  }

  @Test
  public void sessionIgnoresServerClock() {
    var deps = setupDeps();
    var elapsed = deps.elapsed;
    var session = deps.session;

    // The server's clock is an hour behind, so its TTL is already in the past on ours.
    var established =
        new Msg(
            Message.newBuilder()
                .setEstablished(
                    Message.Established.newBuilder()
                        .setTtl(
                            ProtobufTime.toTimestamp(
                                Instant.now(deps.clock).minus(Duration.ofHours(1))))
                        .setServer(SERVER)
                        .build())
                .build());
    deps.in.onNext(established);
    assertElement(deps.toClient, established, "expected established message from server");

    // Not expired after several expiry checks
    var count = elapsed.getCount();
    session.notifyLock();
    assertCondition(() -> elapsed.getCount() > count + 3);
    assertFalse(session.isTerminated());

    // Expired once no status arrives for the timeout in elapsed time
    elapsed.advance(Duration.ofSeconds(11));
    session.notifyLock();

    assertElementPresent(deps.exceptions);
    assertCondition(session::isTerminated);
  }

  @Test
  public void ackExtendsSessionDespiteServerClock() {
    var deps = setupDeps();
    var session = deps.session;
    var elapsed = deps.elapsed;

    deps.establish();

    // At 6s an ack arrives with a TTL from a server clock an hour behind
    elapsed.advance(Duration.ofSeconds(6));
    var ack =
        new Msg(
            Message.newBuilder()
                .setAck(
                    Message.HeartbeatAck.newBuilder()
                        .setTtl(
                            ProtobufTime.toTimestamp(
                                Instant.now(deps.clock).minus(Duration.ofHours(1)))))
                .build());
    deps.in.onNext(ack);
    assertElement(deps.toClient, ack, "expected ack from server");

    // Alive at 11s, 5s after the ack
    elapsed.advance(Duration.ofSeconds(5));
    var count = elapsed.getCount();
    session.notifyLock();
    assertCondition(() -> elapsed.getCount() > count + 3);
    assertFalse(session.isTerminated());

    // Expired at 17s, 11s after the ack
    elapsed.advance(Duration.ofSeconds(6));
    session.notifyLock();

    assertElementPresent(deps.exceptions);
    assertCondition(session::isTerminated);
  }

  @Test
  public void sessionIgnoresWallClockJumps() {
    var deps = setupDeps();
    var session = deps.session;
    var elapsed = deps.elapsed;

    deps.establish();

    // The wall clock jumps an hour forward while a second passes
    deps.clock.advance(Duration.ofHours(1));
    elapsed.advance(Duration.ofSeconds(1));
    var count = elapsed.getCount();
    session.notifyLock();
    assertCondition(() -> elapsed.getCount() > count + 3);
    assertFalse(session.isTerminated());
  }

  @Test
  public void heartbeatIgnoresWallClockJumps() {
    var deps = setupDeps();

    deps.establish();

    // The wall clock jumps an hour back, but the heartbeat is still due after its interval
    deps.clock.advance(Duration.ofHours(-1));
    deps.elapsed.advance(Duration.ofSeconds(6));
    deps.session.notifyLock();

    assertElement(
        deps.sent,
        new Msg(Messages.createHeartbeat(deps.clock.instant())),
        "expected heartbeat with the wall-clock timestamp");
  }

  private static class SessionTestDeps {
    final MutableClock clock;
    // Drives the session's ticker, separately from the wall clock
    final MutableClock elapsed;
    // Messages sent by the session to the server
    final LinkedBlockingQueue<Msg> sent;
    // Signals when the stream is terminated
    final LinkedBlockingQueue<Boolean> terminated;
    // Exceptions thrown by the stream
    final LinkedBlockingQueue<Throwable> exceptions;
    // Messages incoming to the session from the server
    final StreamObserver<Msg> in;
    // Messages outgoing from the session to the server
    final LinkedBlockingQueue<Msg> toClient;
    final Session<Msg, Msg> session;

    SessionTestDeps(
        MutableClock clock,
        MutableClock elapsed,
        LinkedBlockingQueue<Msg> sent,
        LinkedBlockingQueue<Boolean> terminated,
        LinkedBlockingQueue<Throwable> exceptions,
        StreamObserver<Msg> in,
        LinkedBlockingQueue<Msg> toClient,
        Session<Msg, Msg> session) {
      this.clock = clock;
      this.elapsed = elapsed;
      this.sent = sent;
      this.terminated = terminated;
      this.exceptions = exceptions;
      this.in = in;
      this.toClient = toClient;
      this.session = session;
    }

    void establish() {
      var established = newEstablished(clock);
      in.onNext(established);
      assertElement(toClient, established, "expected established message from server");
      assertTrue(session.isEstablished());
    }
  }

  private SessionTestDeps setupDeps() {
    var clock = MutableClock.at(ZoneId.systemDefault(), INSTANT);
    var elapsed = MutableClock.at(ZoneOffset.UTC, Instant.EPOCH);
    var ticker =
        new Ticker() {
          @Override
          public long read() {
            return TimeUnit.MILLISECONDS.toNanos(elapsed.millis());
          }
        };
    LinkedBlockingQueue<Msg> sent = new LinkedBlockingQueue<>();
    LinkedBlockingQueue<Boolean> terminated = new LinkedBlockingQueue<>();
    LinkedBlockingQueue<Throwable> exceptions = new LinkedBlockingQueue<>();
    AtomicReference<StreamObserver<Msg>> in = new AtomicReference<>();
    var out = newStreamObserver(sent, exceptions, terminated);
    LinkedBlockingQueue<Msg> toClient = new LinkedBlockingQueue<>();

    var session =
        Session.startAsync(
            clock,
            ticker,
            INSTANCE,
            executor,
            (observer) -> {
              in.set(observer); // called during startAsync, safe to assume it's set after
              return out;
            },
            Msg::getSessionMsg,
            Msg::new,
            () -> false,
            toClient::add);

    fromServer = in.get();

    // Wait for establish
    assertElement(
        sent,
        new Msg(Messages.createEstablish(INSTANCE, session.getId())),
        "expected establish message");

    return new SessionTestDeps(
        clock, elapsed, sent, terminated, exceptions, in.get(), toClient, session);
  }

  private static class Msg {
    final String msg;
    final @Nullable Message sessionMsg;

    private Msg(String msg, @Nullable Message sessionMsg) {
      this.msg = msg;
      this.sessionMsg = sessionMsg;
    }

    Msg(String msg) {
      this(msg, null);
    }

    Msg(@Nullable Message sessionMsg) {
      this("", sessionMsg);
    }

    static @Nullable Message getSessionMsg(Msg msg) {
      return msg.sessionMsg;
    }

    @Override
    public boolean equals(Object obj) {
      if (obj == this) {
        return true;
      }
      if (!(obj instanceof Msg)) {
        return false;
      }
      Msg other = (Msg) obj;
      return msg.equals(other.msg) && Objects.equals(sessionMsg, other.sessionMsg);
    }

    @Override
    public int hashCode() {
      return Objects.hash(msg, sessionMsg);
    }

    @Override
    public String toString() {
      return String.format("Msg{msg=%s, sessionMsg=%s}", msg, sessionMsg);
    }
  }

  private static Msg newEstablished(Clock clock) {
    return new Msg(newEstablished(clock, SERVER));
  }

  public static Message newEstablished(Clock clock, Instance server) {
    return Message.newBuilder()
        .setEstablished(
            Message.Established.newBuilder()
                .setTtl(ProtobufTime.toTimestamp(Instant.now(clock)))
                .setServer(server)
                .build())
        .build();
  }

  private static <T> StreamObserver<T> newStreamObserver(
      LinkedBlockingQueue<T> sent,
      LinkedBlockingQueue<Throwable> exceptions,
      LinkedBlockingQueue<Boolean> terminated) {
    return new StreamObserver<>() {
      @Override
      public void onNext(T value) {
        sent.add(value);
      }

      @Override
      public void onError(Throwable t) {
        exceptions.add(t);
      }

      @Override
      public void onCompleted() {
        terminated.add(true);
      }
    };
  }
}
