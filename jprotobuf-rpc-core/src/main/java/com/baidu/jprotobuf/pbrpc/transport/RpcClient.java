/**
 * Copyright (C) 2017 Baidu, Inc. All Rights Reserved.
 */

package com.baidu.jprotobuf.pbrpc.transport;

import java.nio.channels.spi.SelectorProvider;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ConcurrentMap;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Predicate;

import com.baidu.jprotobuf.pbrpc.transport.handler.ErrorCodes;

import io.netty.bootstrap.Bootstrap;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOption;
import io.netty.channel.DefaultMessageSizeEstimator;
import io.netty.channel.DefaultSelectStrategyFactory;
import io.netty.channel.EventLoopGroup;
import io.netty.channel.epoll.EpollEventLoopGroup;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.nio.NioSocketChannel;
import io.netty.util.HashedWheelTimer;
import io.netty.util.Timer;
import io.netty.util.concurrent.DefaultEventExecutorChooserFactory;
import io.netty.util.concurrent.DefaultThreadFactory;
import io.netty.util.concurrent.EventExecutor;
import io.netty.util.concurrent.ThreadPerTaskExecutor;

/**
 * RPC client handler class.
 *
 * @author xiemalin
 * @author songhuiqing
 * @version 1.0.0
 * @date 2013/03/07 10:30:20
 */
public class RpcClient extends Bootstrap {

    /** Tick count of each wheel instance for timer. */
    private static final int DEFAULT_TICKS_PER_WHEEL = 2048;

    /** Tick duration for timer. */
    private static final int DEFAULT_TICK_DURATION = 100;

    /** The request map. */
    // 会话状态存储
    private final ConcurrentMap<Long, RpcClientCallState> requestMap = new ConcurrentHashMap<Long, RpcClientCallState>();

    /** The correlation id. */
    private AtomicLong correlationId = new AtomicLong(1); // session标识

    /** The timer. */
    private static Timer timer = createTimer(); // 初始化定时器

    /** The rpc client options. */
    private RpcClientOptions rpcClientOptions;

    /** The channel pool. */
    private ChannelPool channelPool;

    /** The worker group. */
    private EventLoopGroup workerGroup;

    /** Chooses the worker group's loops and replaces those that die. */
    private LiveEventExecutorChooserFactory chooserFactory;

    /** The Constant INSTANCE_COUNT. */
    private static final AtomicInteger INSTANCE_COUNT = new AtomicInteger();

    /** The Constant CLIENT_T_NAME. */
    private static final String CLIENT_T_NAME = "Jprotobuf-RPC-Client";

    /**
     * Creates the timer.
     *
     * @return the timer
     */
    private static Timer createTimer() {
        Timer timer = new HashedWheelTimer(Executors.defaultThreadFactory(), DEFAULT_TICK_DURATION,
                TimeUnit.MILLISECONDS, DEFAULT_TICKS_PER_WHEEL);
        return timer;
    }

    /**
     * Instantiates a new rpc client.
     */
    public RpcClient() {
        this(NioSocketChannel.class);
    }

    /**
     * Instantiates a new rpc client.
     *
     * @param rpcClientOptions the rpc client options
     */
    public RpcClient(RpcClientOptions rpcClientOptions) {
        this(NioSocketChannel.class, rpcClientOptions);
    }

    /**
     * Instantiates a new rpc client.
     *
     * @param clientChannelClass the client channel class
     */
    public RpcClient(Class<? extends Channel> clientChannelClass) {
        this(clientChannelClass, new RpcClientOptions());
    }

    /**
     * Instantiates a new rpc client.
     *
     * @param clientChannelClass the client channel class
     * @param rpcClientOptions the rpc client options
     */
    public RpcClient(Class<? extends Channel> clientChannelClass, RpcClientOptions rpcClientOptions) {
        // A connection stays on the event loop it is registered with for its whole life, so new connections must not
        // be handed to a loop whose thread has died, and a dead loop has to be replaced to keep the group's width;
        // see LiveEventExecutorChooserFactory. Replacements share the executor, so their threads carry on the
        // Jprotobuf-RPC-Client-N-M numbering.
        final Executor executor = new ThreadPerTaskExecutor(new DefaultThreadFactory(CLIENT_T_NAME));
        if (rpcClientOptions.getIoEventGroupType() == RpcClientOptions.POLL_EVENT_GROUP) {
            final SelectorProvider selectorProvider = SelectorProvider.provider();
            this.chooserFactory = new LiveEventExecutorChooserFactory(
                    () -> watchEventLoops(new NioEventLoopGroup(1, executor,
                            DefaultEventExecutorChooserFactory.INSTANCE, selectorProvider,
                            DefaultSelectStrategyFactory.INSTANCE)));
            this.workerGroup = new NioEventLoopGroup(rpcClientOptions.getWorkGroupThreadSize(), executor,
                    chooserFactory, selectorProvider, DefaultSelectStrategyFactory.INSTANCE);
        } else {
            this.chooserFactory = new LiveEventExecutorChooserFactory(
                    () -> watchEventLoops(new EpollEventLoopGroup(1, executor,
                            DefaultEventExecutorChooserFactory.INSTANCE, DefaultSelectStrategyFactory.INSTANCE)));
            this.workerGroup = new EpollEventLoopGroup(rpcClientOptions.getWorkGroupThreadSize(), executor,
                    chooserFactory, DefaultSelectStrategyFactory.INSTANCE);
        }
        this.group(watchEventLoops(workerGroup));
        this.channel(clientChannelClass);
        this.handler(new RpcClientPipelineinitializer(this));
        this.rpcClientOptions = rpcClientOptions;
        this.option(ChannelOption.SO_REUSEADDR, rpcClientOptions.isReuseAddress());
        this.option(ChannelOption.CONNECT_TIMEOUT_MILLIS, rpcClientOptions.getConnectTimeout());
        this.option(ChannelOption.SO_SNDBUF, rpcClientOptions.getSendBufferSize());
        this.option(ChannelOption.SO_RCVBUF, rpcClientOptions.getSendBufferSize());
        this.option(ChannelOption.SO_KEEPALIVE, rpcClientOptions.isKeepAlive());
        this.option(ChannelOption.TCP_NODELAY, rpcClientOptions.getTcpNoDelay());
        this.option(ChannelOption.MESSAGE_SIZE_ESTIMATOR,
                new DefaultMessageSizeEstimator(rpcClientOptions.getReceiveBufferSize()));

        // add count
        INSTANCE_COUNT.incrementAndGet();
    }

    // A loop that dies after a successful write may never deliver channelInactive. Watch each loop once,
    // including those in replacement groups.
    private EventLoopGroup watchEventLoops(EventLoopGroup group) {
        // A late notification must not start the fresh timer installed by shutdown() for the next client.
        Timer requestTimer = timer;
        for (EventExecutor loop : group) {
            loop.terminationFuture().addListener(done -> {
                if (!done.isSuccess() && !requestMap.isEmpty()) {
                    // The server may have executed the call. Keep the read-timeout code that prevents
                    // TimeoutIgnoredSocketFailOverInterceptor from replaying it on another server.
                    // Netty notifies termination on its global executor. Run application callbacks on the
                    // RPC timer, which already handles missing responses, so they cannot stall that executor.
                    requestTimer.newTimeout(task -> failPendingRequests(channel -> channel.eventLoop() == loop,
                            ErrorCodes.ST_READ_TIMEOUT, "RPC client event loop terminated: " + done.cause()),
                            0, TimeUnit.MILLISECONDS);
                }
            });
        }
        return group;
    }

    /**
     * Removes the pending request.
     *
     * @author songhuiqing
     * @param seqId the seq id
     * @return RpcClientCallState
     * @brief 应用层删除用户请求状态
     * @date 2013/03/07 10:34:30
     */
    public RpcClientCallState removePendingRequest(long seqId) {
        return requestMap.remove(seqId);
    }

    /**
     * Register pending request.
     *
     * @author songhuiqing
     * @param seqId the seq id
     * @param state the state
     * @return void
     * @exception IllegalArgumentException the illegal argument exception
     * @brief 应用层注册用户请求状态
     * @date 2013/03/07 10:34:30
     */
    public void registerPendingRequest(long seqId, RpcClientCallState state) {
        if (requestMap.putIfAbsent(seqId, state) != null) {
            throw new IllegalArgumentException("State already registered");
        }
    }

    /**
     * Invalid broken channel.
     *
     * @param channel the channel
     * @param e the e
     */
    public void invalidBrokenChannel(Channel channel, Throwable e) {
        failPendingRequests(channel::equals, ErrorCodes.ST_ERROR, e.getMessage());
    }

    private void failPendingRequests(Predicate<Channel> affected, int errorCode, String message) {
        requestMap.forEach((id, state) -> {
            Channel channel = state.getChannel();
            // A response, timeout, failed write or another close may already have claimed this request.
            if (channel != null && affected.test(channel) && requestMap.remove(id, state)) {
                state.handleFailure(errorCode, message);
            }
        });
    }

    /**
     * Gets the next correlation id.
     *
     * @return the next correlation id
     */
    public long getNextCorrelationId() {
        return correlationId.getAndIncrement();
    }

    /**
     * Gets the timer.
     *
     * @return the timer
     */
    public Timer getTimer() {
        return timer;
    }

    /**
     * Gets the rpc client options.
     *
     * @return the rpc client options
     */
    public RpcClientOptions getRpcClientOptions() {
        return rpcClientOptions;
    }

    /**
     * Sets the rpc client options.
     *
     * @param rpcClientOptions the new rpc client options
     */
    public void setRpcClientOptions(RpcClientOptions rpcClientOptions) {
        this.rpcClientOptions = rpcClientOptions;
    }

    /**
     * Gets the channel pool.
     *
     * @return the channel pool
     */
    protected ChannelPool getChannelPool() {
        return channelPool;
    }

    /**
     * Sets the channel pool.
     *
     * @param channelPool the new channel pool
     */
    protected void setChannelPool(ChannelPool channelPool) {
        this.channelPool = channelPool;
    }

    /**
     * Shutdown.
     */
    /*
     * (non-Javadoc)
     * 
     * @see org.jboss.netty.bootstrap.Bootstrap#shutdown()
     */
    public void shutdown() {
        if (this.chooserFactory != null) {
            // Before the group: a loop that terminates during the group's shutdown must not be replaced.
            this.chooserFactory.shutdown();
        }
        if (this.workerGroup != null) {
            this.workerGroup.shutdownGracefully();
        }
        if (channelPool != null) {
            channelPool.stop();
        }

        // to check instance count
        int count = INSTANCE_COUNT.decrementAndGet();
        if (count == 0) { // no current instance count try to stop old
            if (timer != null) {
                timer.stop();

                // reset timer
                timer = createTimer(); // 初始化定时器
            }
        }
    }

    /**
     * do shutdown action.
     */
    public void stop() {
        shutdown();
    }

}
