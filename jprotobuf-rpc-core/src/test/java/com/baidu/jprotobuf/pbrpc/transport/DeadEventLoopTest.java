/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *      http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package com.baidu.jprotobuf.pbrpc.transport;

import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.Pipe;
import java.nio.channels.SelectableChannel;
import java.nio.channels.SelectionKey;
import java.nio.channels.spi.SelectorProvider;
import java.util.HashSet;
import java.util.NoSuchElementException;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;

import org.junit.AfterClass;
import org.junit.Assert;
import org.junit.BeforeClass;
import org.junit.Test;

import com.baidu.bjf.remoting.protobuf.annotation.ProtobufClass;
import com.baidu.jprotobuf.pbrpc.ErrorDataException;
import com.baidu.jprotobuf.pbrpc.ProtobufRPC;
import com.baidu.jprotobuf.pbrpc.ProtobufRPCService;
import com.baidu.jprotobuf.pbrpc.client.ProtobufRpcProxy;
import com.baidu.jprotobuf.pbrpc.data.RpcDataPackage;
import com.baidu.jprotobuf.pbrpc.transport.handler.ErrorCodes;
import com.google.protobuf.RpcCallback;

import io.netty.bootstrap.Bootstrap;
import io.netty.bootstrap.ServerBootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelHandler;
import io.netty.channel.ChannelHandlerContext;
import io.netty.channel.ChannelInboundHandlerAdapter;
import io.netty.channel.ChannelOutboundHandlerAdapter;
import io.netty.channel.ChannelPromise;
import io.netty.channel.DefaultSelectStrategyFactory;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.nio.NioEventLoop;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.nio.NioTask;
import io.netty.channel.socket.nio.NioServerSocketChannel;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.ThreadPerTaskExecutor;

/**
 * An event loop of the client dies the way an OutOfMemoryError kills it in production, and the client must keep
 * serving calls instead of letting each of them wait out its timeout on a connection nobody reads any more.
 */
public class DeadEventLoopTest {

    private static final long ONCE_TALK_TIMEOUT_MS = 5000;

    /** Anything well below the timeout proves the call did not wait for it. */
    private static final long FAST_MS = ONCE_TALK_TIMEOUT_MS / 2;

    @ProtobufClass
    public static class Echo {
        public String text;
    }

    public interface EchoService {
        @ProtobufRPC(serviceName = "EchoService", methodName = "echo", onceTalkTimeout = ONCE_TALK_TIMEOUT_MS)
        Echo echo(Echo request);
    }

    public static class EchoServiceImpl {
        @ProtobufRPCService(serviceName = "EchoService", methodName = "echo")
        public Echo echo(Echo request) {
            return request;
        }
    }

    private static RpcServer server;
    private static int port;

    @BeforeClass
    public static void startServer() throws Exception {
        ServerSocket socket = new ServerSocket(0);
        port = socket.getLocalPort();
        socket.close();
        server = new RpcServer();
        server.registerService(new EchoServiceImpl());
        server.start(port);
    }

    @AfterClass
    public static void stopServer() {
        if (server != null) {
            server.shutdown();
        }
    }

    private static RpcClient newClient(int eventLoops, boolean testOnBorrow) {
        return newClient(eventLoops, testOnBorrow, true);
    }

    private static RpcClient newClient(int eventLoops, boolean testOnBorrow, boolean innerReusePool) {
        RpcClientOptions options = new RpcClientOptions();
        options.setInnerResuePool(innerReusePool);
        // Each client gets its own pool. The shared one is keyed by host and port only, so it would carry
        // connections from one test over to the next.
        options.setShareChannelPool(false);
        options.setWorkGroupThreadSize(eventLoops);
        options.setTestOnBorrow(testOnBorrow);
        return new RpcClient(options);
    }

    private static EchoService stub(RpcClient client) {
        return stub(client, port);
    }

    private static EchoService stub(RpcClient client, int port) {
        ProtobufRpcProxy<EchoService> proxy = new ProtobufRpcProxy<EchoService>(client, EchoService.class);
        proxy.setHost("127.0.0.1");
        proxy.setPort(port);
        return proxy.proxy();
    }

    private static Echo echo(String text) {
        Echo echo = new Echo();
        echo.text = text;
        return echo;
    }

    /**
     * Kills one event loop through netty's public API: an Error thrown from NioTask.channelReady() escapes into
     * NioEventLoop.run(), which rethrows it and lets the thread end, as an OutOfMemoryError does. Netty does that since
     * 4.1.54; older versions log every Throwable and keep the loop running.
     */
    private static void kill(EventExecutor executor) throws Exception {
        NioEventLoop loop = (NioEventLoop) executor;
        Pipe pipe = Pipe.open();
        pipe.source().configureBlocking(false);
        loop.register(pipe.source(), SelectionKey.OP_READ, new NioTask<SelectableChannel>() {
            @Override
            public void channelReady(SelectableChannel ch, SelectionKey key) {
                throw new OutOfMemoryError("injected by DeadEventLoopTest");
            }

            @Override
            public void channelUnregistered(SelectableChannel ch, Throwable cause) {
            }
        });
        pipe.sink().write(ByteBuffer.wrap(new byte[] {1}));
        Assert.assertTrue(loop.terminationFuture().await(10, TimeUnit.SECONDS));
    }

    private static long millisSince(long startNanos) {
        return TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startNanos);
    }

    @Test
    public void testConnectDoesNotStrandTheOnlyPoolSlot() throws Exception {
        checkPendingConnect(30000, true);
    }

    @Test
    public void testDeadLoopEndsConnectEvenWithTimeoutDisabled() throws Exception {
        checkPendingConnect(0, true);
    }

    @Test
    public void testBorrowerEnforcesConnectTimeoutWithoutNettyTimer() throws Exception {
        checkPendingConnect(500, false);
    }

    private static void checkPendingConnect(int timeout, boolean killLoop) throws Exception {
        RpcClientOptions options = new RpcClientOptions();
        options.setShareChannelPool(false);
        options.setWorkGroupThreadSize(1);
        options.setMaxTotoal(1);
        options.setMaxWait(FAST_MS);
        options.setConnectTimeout(timeout);
        RpcClient client = new RpcClient(options);
        CompletableFuture<ChannelPromise> connecting = new CompletableFuture<>();
        try {
            // Hold the connect promise open, just as when the loop dies with OP_CONNECT pending. Neither the
            // socket nor Netty's connect timeout can then complete it. No unroutable host or OS timeout needed.
            ChannelHandler pipeline = client.config().handler();
            client.handler(new ChannelOutboundHandlerAdapter() {
                @Override
                public void connect(ChannelHandlerContext ctx, SocketAddress remote, SocketAddress local,
                        ChannelPromise promise) {
                    connecting.complete(promise);
                }
            });
            EchoService service = stub(client);
            CompletableFuture<Echo> call = CompletableFuture.supplyAsync(() -> service.echo(echo("connecting")));
            ChannelPromise promise = connecting.get(FAST_MS, TimeUnit.MILLISECONDS);
            Channel channel = promise.channel();
            if (killLoop) {
                kill(channel.eventLoop());
            }
            try {
                call.get(FAST_MS, TimeUnit.MILLISECONDS);
                Assert.fail("borrowed an unconnected channel");
            } catch (ExecutionException e) {
                String chain = causeChain(e);
                Assert.assertTrue(chain, e.getCause().getCause() instanceof NoSuchElementException);
                Assert.assertTrue(chain, chain.contains(killLoop
                        ? "event loop terminated" : "timed out after " + timeout + " ms"));
            } finally {
                // Unblock the borrower if a regression makes it wait forever.
                if (!call.isDone()) {
                    promise.tryFailure(new IllegalStateException("test finished"));
                }
            }
            if (!killLoop) {
                Assert.assertTrue(channel.closeFuture().await(FAST_MS, TimeUnit.MILLISECONDS));
            }
            Assert.assertFalse(channel.isOpen());

            client.handler(pipeline);
            Assert.assertEquals("again", service.echo(echo("again")).text);
        } finally {
            client.shutdown();
        }
    }

    @Test
    public void testInFlightCallFailsWhenOriginalOrReplacementLoopDies() throws Exception {
        RpcClient client = newClient(1, true);
        try (ServerSocket silent = new ServerSocket(0)) {
            silent.setSoTimeout((int) FAST_MS);
            EchoService service = stub(client, silent.getLocalPort());
            for (int i = 0; i < 2; i++) {
                CompletableFuture<Echo> call = CompletableFuture.supplyAsync(() -> service.echo(echo("sent")));
                try (Socket peer = silent.accept()) {
                    peer.setSoTimeout((int) FAST_MS);
                    // The write succeeded. Only the response is outstanding when the loop dies.
                    Assert.assertTrue(peer.getInputStream().read() >= 0);
                    kill(client.config().group().next());
                    try {
                        call.get(FAST_MS, TimeUnit.MILLISECONDS);
                        Assert.fail("received a response from a silent peer");
                    } catch (ExecutionException e) {
                        // The HA proxy uses this code to avoid replaying a possibly executed request.
                        ErrorDataException error = rpcError(e);
                        Assert.assertEquals(ErrorCodes.ST_READ_TIMEOUT, error.getErrorCode());
                        Assert.assertTrue(error.getMessage(), error.getMessage().contains("event loop terminated"));
                    }
                }
            }
        } finally {
            client.shutdown();
        }
    }

    private static RpcClientCallState register(RpcClient client, Channel channel, long id,
            RpcCallback<RpcDataPackage> callback) {
        RpcClientCallState state = new RpcClientCallState(callback, new RpcDataPackage().correlationId(id),
                client.getTimer().newTimeout(timeout -> { }, ONCE_TALK_TIMEOUT_MS, TimeUnit.MILLISECONDS));
        state.setChannel(channel);
        client.registerPendingRequest(id, state);
        return state;
    }

    @Test
    public void testOnlyAffectedRequestsAreClaimedBeforeCallback() throws Exception {
        RpcClient client = newClient(2, true);
        try {
            RpcChannel rpcChannel = new RpcChannel(client, "127.0.0.1", port);
            Connection first = rpcChannel.getConnection();
            Connection second = rpcChannel.getConnection();
            rpcChannel.releaseConnection(first);
            rpcChannel.releaseConnection(second);
            Channel dead = first.getFuture().channel();
            Channel live = second.getFuture().channel();
            Assert.assertNotSame(dead.eventLoop(), live.eventLoop());

            CountDownLatch failed = new CountDownLatch(1);
            register(client, dead, client.getNextCorrelationId(), response -> failed.countDown());
            long id = client.getNextCorrelationId();
            CountDownLatch called = new CountDownLatch(1);
            RpcClientCallState state = register(client, live, id, response -> {
                // Model a racing timeout or response while the failure callback is still running.
                Assert.assertNull(client.removePendingRequest(id));
                Assert.assertEquals(ErrorCodes.ST_ERROR, response.getRpcMeta().getResponse().getErrorCode().intValue());
                called.countDown();
            });
            kill(dead.eventLoop());
            Assert.assertTrue(failed.await(FAST_MS, TimeUnit.MILLISECONDS));
            Assert.assertFalse(state.getTimeout().isCancelled());
            client.invalidBrokenChannel(live, new IllegalStateException("broken"));
            Assert.assertEquals(0, called.getCount());
            Assert.assertTrue(state.getTimeout().isCancelled());
        } finally {
            client.shutdown();
        }
    }

    @Test
    public void testCallsRecoverAfterTheirEventLoopDies() throws Exception {
        RpcClient client = newClient(2, true);
        try {
            EchoService service = stub(client);
            // The pool's only connection lands on the first loop the chooser hands out.
            Assert.assertEquals("warm", service.echo(echo("warm")).text);

            kill(client.config().group().iterator().next());

            for (int i = 0; i < 3; i++) {
                String text = "after-" + i;
                long start = System.nanoTime();
                Assert.assertEquals(text, service.echo(echo(text)).text);
                long elapsed = millisSince(start);
                Assert.assertTrue("call " + i + " took " + elapsed + " ms", elapsed < FAST_MS);
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    public void testReusedConnectionRecoversAfterItsEventLoopDies() throws Exception {
        // Without the inner reuse pool every call goes through one cached connection, which the pool never screens
        // again once it has been lent out.
        RpcClient client = newClient(2, true, false);
        try {
            EchoService service = stub(client);
            Assert.assertEquals("warm", service.echo(echo("warm")).text);

            kill(client.config().group().iterator().next());

            for (int i = 0; i < 3; i++) {
                String text = "after-" + i;
                long start = System.nanoTime();
                Assert.assertEquals(text, service.echo(echo(text)).text);
                long elapsed = millisSince(start);
                Assert.assertTrue("call " + i + " took " + elapsed + " ms", elapsed < FAST_MS);
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    public void testWriteOnDeadEventLoopFailsFast() throws Exception {
        // Keep the pool from screening the dead connection out, so that the call really writes to it.
        RpcClient client = newClient(1, false);
        try {
            EchoService service = stub(client);
            Assert.assertEquals("warm", service.echo(echo("warm")).text);

            kill(client.config().group().iterator().next());

            for (int i = 0; i < 3; i++) {
                long start = System.nanoTime();
                try {
                    service.echo(echo("lost-" + i));
                    Assert.fail("call " + i + " succeeded on a dead event loop");
                } catch (Exception e) {
                    String chain = causeChain(e);
                    long elapsed = millisSince(start);
                    Assert.assertTrue("call " + i + " took " + elapsed + " ms: " + chain, elapsed < FAST_MS);
                    Assert.assertTrue(chain, chain.contains("failed to send request"));
                    Assert.assertEquals(ErrorCodes.ST_ERROR, rpcError(e).getErrorCode());
                }
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    public void testCallsRecoverWhenTheOnlyEventLoopDies() throws Exception {
        // With nothing left to fall back on, the client only recovers if the dead loop is replaced.
        RpcClient client = newClient(1, true);
        try {
            EchoService service = stub(client);
            Assert.assertEquals("warm", service.echo(echo("warm")).text);

            kill(client.config().group().iterator().next());

            for (int i = 0; i < 3; i++) {
                String text = "after-" + i;
                long start = System.nanoTime();
                Assert.assertEquals(text, service.echo(echo(text)).text);
                long elapsed = millisSince(start);
                Assert.assertTrue("call " + i + " took " + elapsed + " ms", elapsed < FAST_MS);
            }
        } finally {
            client.shutdown();
        }
    }

    @Test
    public void testReplacementsAreShutDownWithTheClient() throws Exception {
        RpcClient client = newClient(1, true);
        EventExecutor original = client.config().group().iterator().next();
        EventExecutor replacement;
        try {
            EchoService service = stub(client);
            Assert.assertEquals("warm", service.echo(echo("warm")).text);
            kill(original);
            Assert.assertEquals("again", service.echo(echo("again")).text);

            replacement = client.config().group().next();
            Assert.assertNotSame(original, replacement);
            Assert.assertFalse(replacement.isShuttingDown());
        } finally {
            client.shutdown();
        }
        // The replacement is not part of the group, so the group's own shutdown would never reach it.
        Assert.assertTrue(replacement.terminationFuture().await(10, TimeUnit.SECONDS));
    }

    @Test
    public void testChooserReplacesDeadEventLoops() throws Exception {
        final Executor executor = new ThreadPerTaskExecutor(new DefaultThreadFactory("chooser-test"));
        LiveEventExecutorChooserFactory factory = new LiveEventExecutorChooserFactory(
                () -> new NioEventLoopGroup(1, executor));
        NioEventLoopGroup group = new NioEventLoopGroup(3, executor, factory, SelectorProvider.provider(),
                DefaultSelectStrategyFactory.INSTANCE);
        Set<EventExecutor> replacements = new HashSet<EventExecutor>();
        try {
            Set<EventExecutor> originals = new HashSet<EventExecutor>();
            for (EventExecutor executor0 : group) {
                originals.add(executor0);
            }
            Assert.assertEquals("round robin over every slot", originals, nextLoops(group));

            // One loop dies: its slot gets a fresh loop and the group keeps its width.
            EventExecutor dead = originals.iterator().next();
            kill(dead);
            Set<EventExecutor> chosen = nextLoops(group);
            Assert.assertEquals(3, chosen.size());
            Assert.assertFalse(chosen.contains(dead));
            Set<EventExecutor> fresh = new HashSet<EventExecutor>(chosen);
            fresh.removeAll(originals);
            Assert.assertEquals(1, fresh.size());
            replacements.addAll(fresh);

            // A replacement that dies is replaced in turn, and so is every other loop.
            for (EventExecutor executor0 : chosen) {
                kill(executor0);
            }
            chosen = nextLoops(group);
            Assert.assertEquals(3, chosen.size());
            for (EventExecutor executor0 : chosen) {
                Assert.assertFalse(executor0.isShuttingDown());
                Assert.assertFalse(originals.contains(executor0));
                Assert.assertFalse(replacements.contains(executor0));
            }
            replacements.addAll(chosen);
        } finally {
            factory.shutdown();
            shutdown(group);
        }
        for (EventExecutor replacement : replacements) {
            Assert.assertTrue(replacement.terminationFuture().await(10, TimeUnit.SECONDS));
        }
    }

    /** Asks the group for twice as many loops as it has slots and returns the distinct ones. */
    private static Set<EventExecutor> nextLoops(EventLoopGroup group) {
        Set<EventExecutor> chosen = new HashSet<EventExecutor>();
        for (int i = 0; i < 6; i++) {
            chosen.add(group.next());
        }
        return chosen;
    }

    @Test
    public void testChannelOfDeadEventLoopIsClosed() throws Exception {
        NioEventLoopGroup serverGroup = new NioEventLoopGroup(1);
        NioEventLoopGroup clientGroup = new NioEventLoopGroup(1);
        try {
            final CountDownLatch serverSawClose = new CountDownLatch(1);
            Channel serverChannel = new ServerBootstrap().group(serverGroup).channel(NioServerSocketChannel.class)
                    .childHandler(new ChannelInboundHandlerAdapter() {
                        @Override
                        public void channelInactive(ChannelHandlerContext ctx) {
                            serverSawClose.countDown();
                        }

                        @Override
                        public boolean isSharable() {
                            return true;
                        }
                    }).bind("127.0.0.1", 0).sync().channel();
            Channel channel = new Bootstrap().group(clientGroup).channel(NioSocketChannel.class)
                    .handler(new ChannelInboundHandlerAdapter())
                    .connect(serverChannel.localAddress()).sync().channel();

            kill(channel.eventLoop());

            // A plain close() has to run on the dead loop, is rejected, and leaves the socket open.
            Assert.assertFalse(channel.close().awaitUninterruptibly().isSuccess());
            Assert.assertTrue(channel.isOpen());

            ChannelPoolObjectFactory.close(channel);
            Assert.assertFalse(channel.isOpen());
            Assert.assertTrue(serverSawClose.await(10, TimeUnit.SECONDS));
        } finally {
            shutdown(serverGroup);
            shutdown(clientGroup);
        }
    }

    private static void shutdown(EventLoopGroup group) {
        group.shutdownGracefully(0, 1, TimeUnit.SECONDS).syncUninterruptibly();
    }

    private static ErrorDataException rpcError(Throwable t) {
        for (Throwable cause = t; cause != null; cause = cause.getCause()) {
            if (cause instanceof ErrorDataException) {
                return (ErrorDataException) cause;
            }
        }
        throw new AssertionError("Expected an RPC error", t);
    }

    private static String causeChain(Throwable t) {
        StringBuilder sb = new StringBuilder();
        for (Throwable c = t; c != null; c = c.getCause()) {
            sb.append(c).append(" <- ");
        }
        return sb.toString();
    }
}
