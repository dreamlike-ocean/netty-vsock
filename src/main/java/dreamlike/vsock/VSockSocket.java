package dreamlike.vsock;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.Channel;
import io.netty.channel.ChannelOutboundBuffer;
import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.channel.IoEvent;
import io.netty.channel.IoEventLoop;
import io.netty.channel.IoRegistration;
import io.netty.channel.RecvByteBufAllocator;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.LinuxSocket;
import io.netty.channel.epoll.VSockAddress;
import io.netty.channel.uring.IoUring;
import io.netty.channel.uring.IoUringIoEvent;
import io.netty.channel.uring.IoUringIoHandle;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;
import io.netty.util.concurrent.Promise;

import java.io.IOException;
import java.net.SocketAddress;
import java.nio.ByteBuffer;
import java.nio.channels.ClosedChannelException;
import java.nio.channels.NotYetConnectedException;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

public class VSockSocket extends EmbeddedChannel {
    private static final int FIXED_READ_LENGTH = 1024;

    private static final int NOT_CONNECTED = 0;
    private static final int CONNECTING = 1;
    private static final int CONNECTED = 2;
    private static final int CONNECT_ERROR = 3;

    static {
        Epoll.ensureAvailability();
        IoUring.ensureAvailability();
    }

    private final AtomicReference<IoEventLoop> eventLoopRef;
    private final LinuxSocket linuxSocket;
    private final AtomicInteger connectStatus;
    private final AtomicBoolean closed;
    private final Promise<Void> connectPromise;

    private Channel.Unsafe delayedUnsafe;
    private IoRegistration ioRegistration;
    private ByteBuf readBuffer;
    private long connectId;
    private long readId;
    private long writeId;
    private ByteBuffer connectAddressMemory;
    private ChannelPromise delayedClosePromise;
    private boolean cancelSubmitted;

    VSockSocket(int fd) {
        this.linuxSocket = LinuxSocket.newSocket(fd);
        this.eventLoopRef = new AtomicReference<>();
        this.connectStatus = new AtomicInteger(CONNECTED);
        this.closed = new AtomicBoolean();
        this.connectPromise = newPromise();
        this.connectPromise.setSuccess(null);
    }

    public VSockSocket(IoEventLoop ioEventLoop) {
        this.linuxSocket = LinuxSocket.newVSockStream();
        this.eventLoopRef = new AtomicReference<>(ioEventLoop);
        this.connectStatus = new AtomicInteger(NOT_CONNECTED);
        this.closed = new AtomicBoolean();
        this.connectPromise = newPromise();
    }

    @Override
    protected void doWrite(ChannelOutboundBuffer in) throws Exception {
        if (closed.get() || isClosePending()) {
            failFlushed(in, new ClosedChannelException());
            return;
        }
        if (connectStatus.get() != CONNECTED) {
            failFlushed(in, new NotYetConnectedException());
            return;
        }
        scheduleWrite();
    }

    public Future<Void> connect(VSockAddress address) {
        if (!connectStatus.compareAndSet(NOT_CONNECTED, CONNECTING)) {
            return connectPromise;
        }
        registerToEventLoop(eventLoopRef.get()).addListener(new GenericFutureListener<Future<? super Void>>() {
            @Override
            public void operationComplete(Future<? super Void> future) {
                if (future.isSuccess()) {
                    submitConnect(address);
                } else {
                    failConnect(future.cause());
                }
            }
        });
        return connectPromise;
    }

    // 给 server accept之后用的
    public void setEventLoop(IoEventLoop eventLoop) {
        Objects.requireNonNull(eventLoop);
        if (eventLoopRef.compareAndSet(null, eventLoop)) {
            registerToEventLoop(eventLoop).addListener(new GenericFutureListener<Future<? super Void>>() {
                @Override
                public void operationComplete(Future<? super Void> future) {
                    if (!future.isSuccess()) {
                        failAndClose(future.cause());
                    }
                }
            });
            return;
        }
        throw new IllegalStateException("IoEventLoop already set");
    }

    private void submitRead() {
        if (closed.get() || isClosePending() || ioRegistration == null
                || readId != 0 || connectStatus.get() != CONNECTED) {
            return;
        }
        ByteBuf buffer = readBuffer;
        if (buffer == null) {
            buffer = ByteBufAllocator.DEFAULT.directBuffer(FIXED_READ_LENGTH, FIXED_READ_LENGTH);
            readBuffer = buffer;
        }
        if (!buffer.isWritable()) {
            publishReadBuffer();
            submitRead();
            return;
        }
        try {
            long address = VSockIoUringOps.memoryAddress(buffer) + buffer.writerIndex();
            int length = buffer.writableBytes();
            long id = ioRegistration.submit(VSockIoUringOps.recv(
                    linuxSocket.intValue(), address, length));
            if (id == 0) {
                throw new IOException("io_uring recv submit failed");
            }
            readId = id;
        } catch (Throwable cause) {
            failAndClose(cause);
        }
    }

    private Future<Void> registerToEventLoop(IoEventLoop eventLoop) {
        if (eventLoop == null) {
            return newFailedFuture(new IllegalStateException("No IoEventLoop available"));
        }
        if (ioRegistration != null && ioRegistration.isValid()) {
            return newSucceededFuture();
        }
        ChannelPromise channelPromise = newPromise();
        eventLoop.register(new IoUringVsockIoHandle())
                .addListener(new GenericFutureListener<io.netty.util.concurrent.Future<? super IoRegistration>>() {
                    @Override
                    public void operationComplete(io.netty.util.concurrent.Future<? super IoRegistration> future) throws Exception {
                        if (future.isSuccess()) {
                            VSockSocket.this.ioRegistration = (IoRegistration) future.getNow();
                            if (connectStatus.get() == CONNECTED) {
                                submitRead();
                                scheduleWrite();
                            }
                            channelPromise.setSuccess(null);
                        } else {
                            channelPromise.setFailure(future.cause());
                        }
                    }
                });
        return channelPromise;
    }

    @Override
    public EventLoop eventLoop() {
        AtomicReference<IoEventLoop> ref = eventLoopRef;
        if (ref == null) {
            return super.eventLoop();
        }
        IoEventLoop eventLoop = ref.get();
        if (eventLoop == null) {
            throw new IllegalStateException("No IoEventLoop available");
        }
        return eventLoop;
    }

    private void submitConnect(VSockAddress address) {
        if (closed.get()) {
            failConnect(new ClosedChannelException());
            return;
        }
        try {
            connectAddressMemory = VSockIoUringOps.sockaddrVm(address);
            long id = ioRegistration.submit(VSockIoUringOps.connect(
                    linuxSocket.intValue(), connectAddressMemory));
            if (id == 0) {
                throw new IOException("io_uring connect submit failed");
            }
            connectId = id;
        } catch (Throwable cause) {
            connectAddressMemory = null;
            failConnect(cause);
        }
    }

    private void handleConnectComplete(int res) {
        connectId = 0;
        connectAddressMemory = null;
        if (closed.get() || isClosePending()) {
            connectPromise.tryFailure(new ClosedChannelException());
            return;
        }
        try {
            if (res == 0 || (res == VSockIoUringOps.ERRNO_EINPROGRESS_NEGATIVE && linuxSocket.finishConnect())) {
                connectStatus.set(CONNECTED);
                connectPromise.trySuccess(null);
                submitRead();
                return;
            }
            failConnect(VSockIoUringOps.ioException("io_uring connect", res));
        } catch (Throwable cause) {
            failConnect(cause);
        }
    }

    private void failConnect(Throwable cause) {
        connectAddressMemory = null;
        connectStatus.set(CONNECT_ERROR);
        connectPromise.tryFailure(cause);
        pipeline().fireExceptionCaught(cause);
        closeChannel();
    }

    @Override
    protected Object filterOutboundMessage(Object msg) throws Exception {
        if (!(msg instanceof ByteBuf)) {
            throw new UnsupportedOperationException(
                    "Only ByteBuf writes are supported: " + msg.getClass().getName());
        }
        ByteBuf buffer = (ByteBuf) msg;
        if (buffer.hasMemoryAddress()) {
            return buffer;
        }

        ByteBuf direct = alloc().directBuffer(buffer.readableBytes());
        try {
            direct.writeBytes(buffer, buffer.readerIndex(), buffer.readableBytes());
        } catch (Throwable cause) {
            direct.release();
            throw cause;
        }
        ReferenceCountUtil.safeRelease(buffer);
        return direct;
    }

    private void scheduleWrite() {
        ChannelOutboundBuffer outboundBuffer = unsafe().outboundBuffer();
        if (closed.get() || isClosePending() || writeId != 0 || ioRegistration == null || outboundBuffer == null) {
            return;
        }
        for (;;) {
            Object msg = outboundBuffer.current();
            if (msg == null) {
                return;
            }
            ByteBuf buffer = (ByteBuf) msg;
            if (!buffer.isReadable()) {
                outboundBuffer.remove();
                continue;
            }
            try {
                long address = VSockIoUringOps.memoryAddress(buffer) + buffer.readerIndex();
                long id = ioRegistration.submit(VSockIoUringOps.send(
                        linuxSocket.intValue(), address, buffer.readableBytes()));
                if (id == 0) {
                    throw new IOException("io_uring send submit failed");
                }
                writeId = id;
                return;
            } catch (Throwable cause) {
                outboundBuffer.remove(cause);
                pipeline().fireExceptionCaught(cause);
            }
        }
    }

    private void handleWriteComplete(int res) {
        writeId = 0;
        if (closed.get()) {
            return;
        }
        ChannelOutboundBuffer buffer = unsafe().outboundBuffer();
        if (buffer == null || buffer.current() == null) {
            return;
        }
        if (res > 0) {
            buffer.removeBytes(res);
            scheduleWrite();
        } else if (res == VSockIoUringOps.ERRNO_ECANCELED_NEGATIVE) {
            // The fd is closing; leave promises to the close path.
        } else if (res == 0) {
            Throwable cause = new IOException("io_uring send completed without progress");
            buffer.remove(cause);
            pipeline().fireExceptionCaught(cause);
            scheduleWrite();
        } else {
            Throwable cause = VSockIoUringOps.ioException("io_uring send", res);
            buffer.remove(cause);
            pipeline().fireExceptionCaught(cause);
            closeChannel();
        }
    }

    private void handleReadComplete(int res) {
        readId = 0;
        if (closed.get() || isClosePending()) {
            releaseReadBuffer();
            return;
        }
        ByteBuf buffer = readBuffer;
        if (buffer == null) {
            return;
        }
        if (res > 0) {
            buffer.writerIndex(buffer.writerIndex() + res);
            if (!buffer.isWritable()) {
                publishReadBuffer();
            }
            submitRead();
        } else if (res == 0) {
            releaseReadBuffer();
            closeChannel();
        } else if (res == VSockIoUringOps.ERRNO_ECANCELED_NEGATIVE) {
            releaseReadBuffer();
        } else {
            failAndClose(VSockIoUringOps.ioException("io_uring recv", res));
        }
    }

    private void publishReadBuffer() {
        ByteBuf buffer = readBuffer;
        readBuffer = null;
        VSockSocket.this.writeOneInbound(buffer);
    }

    private void failAndClose(Throwable cause) {
        pipeline().fireExceptionCaught(cause);
        closeChannel();
    }

    private void failFlushed(ChannelOutboundBuffer in, Throwable cause) {
        while (!in.isEmpty()) {
            in.remove(cause);
        }
        pipeline().fireExceptionCaught(cause);
    }

    private void releaseReadBuffer() {
        ByteBuf buffer = readBuffer;
        readBuffer = null;
        if (buffer != null) {
            buffer.release();
        }
    }

    private void closeChannel() {
        EventLoop eventLoop;
        try {
            eventLoop = eventLoop();
        } catch (Throwable ignore) {
            closeQuietly();
            return;
        }
        if (eventLoop.inEventLoop()) {
            close();
        } else {
            eventLoop.execute(new Runnable() {
                @Override
                public void run() {
                    close();
                }
            });
        }
    }

    private void closeQuietly() {
        if (closed.compareAndSet(false, true)) {
            cancelOutstandingOps();
            if (readId == 0) {
                releaseReadBuffer();
            }
            if (connectId == 0) {
                connectAddressMemory = null;
            }
            try {
                linuxSocket.close();
            } catch (IOException ignore) {
                // Ignore close failures in this small wrapper.
            }
        }
        cancelRegistrationIfIdle();
    }

    private void cancelOutstandingOps() {
        if (cancelSubmitted) {
            return;
        }
        cancelSubmitted = true;
        IoRegistration registration = ioRegistration;
        if (registration == null || !registration.isValid()) {
            return;
        }
        if (connectId != 0) {
            submitCancel(registration, connectId);
        }
        if (readId != 0) {
            submitCancel(registration, readId);
        }
        if (writeId != 0) {
            submitCancel(registration, writeId);
        }
    }

    private static void submitCancel(IoRegistration registration, long id) {
        try {
            registration.submit(VSockIoUringOps.asyncCancel(id));
        } catch (Throwable ignore) {
            // Best-effort cancellation; fd close will also complete pending operations.
        }
    }

    private boolean hasInFlightOps() {
        return connectId != 0 || readId != 0 || writeId != 0;
    }

    private boolean isClosePending() {
        return delayedClosePromise != null;
    }

    private void closeIfDelayedAndReady() {
        ChannelPromise promise = delayedClosePromise;
        if (promise != null && !hasInFlightOps()) {
            delayedClosePromise = null;
            ((DelayedCloseUnsafe) unsafe()).closeNow(promise);
        }
    }

    private void cancelRegistrationIfIdle() {
        IoRegistration registration = ioRegistration;
        if (closed.get() && registration != null && registration.isValid() && !hasInFlightOps()) {
            registration.cancel();
        }
    }

    @Override
    protected void doClose() throws Exception {
        try {
            closeQuietly();
        } finally {
            super.doClose();
        }
    }

    @Override
    public Channel.Unsafe unsafe() {
        Channel.Unsafe unsafe = delayedUnsafe;
        if (unsafe == null) {
            unsafe = new DelayedCloseUnsafe(super.unsafe());
            delayedUnsafe = unsafe;
        }
        return unsafe;
    }

    private final class DelayedCloseUnsafe implements Channel.Unsafe {
        private final Channel.Unsafe delegate;

        DelayedCloseUnsafe(Channel.Unsafe delegate) {
            this.delegate = delegate;
        }

        @Override
        public RecvByteBufAllocator.Handle recvBufAllocHandle() {
            return delegate.recvBufAllocHandle();
        }

        @Override
        public SocketAddress localAddress() {
            return delegate.localAddress();
        }

        @Override
        public SocketAddress remoteAddress() {
            return delegate.remoteAddress();
        }

        @Override
        public void register(EventLoop eventLoop, ChannelPromise promise) {
            delegate.register(eventLoop, promise);
        }

        @Override
        public void bind(SocketAddress localAddress, ChannelPromise promise) {
            delegate.bind(localAddress, promise);
        }

        @Override
        public void connect(SocketAddress remoteAddress, SocketAddress localAddress, ChannelPromise promise) {
            delegate.connect(remoteAddress, localAddress, promise);
        }

        @Override
        public void disconnect(ChannelPromise promise) {
            delegate.disconnect(promise);
        }

        @Override
        public void close(ChannelPromise promise) {
            if (closeFuture().isDone()) {
                delegate.close(promise);
                return;
            }
            ChannelPromise closePromise = promise.unvoid();
            ChannelPromise pendingClose = delayedClosePromise;
            if (pendingClose != null) {
                pendingClose.addListener(future -> {
                    if (future.isSuccess()) {
                        closePromise.setSuccess();
                    } else {
                        closePromise.setFailure(future.cause());
                    }
                });
                return;
            }
            if (!hasInFlightOps()) {
                delegate.close(closePromise);
                return;
            }
            delayedClosePromise = closePromise;
            cancelOutstandingOps();
            closeIfDelayedAndReady();
        }

        void closeNow(ChannelPromise promise) {
            delegate.close(promise);
        }

        @Override
        public void closeForcibly() {
            delegate.closeForcibly();
        }

        @Override
        public void deregister(ChannelPromise promise) {
            delegate.deregister(promise);
        }

        @Override
        public void beginRead() {
            delegate.beginRead();
        }

        @Override
        public void write(Object msg, ChannelPromise promise) {
            delegate.write(msg, promise);
        }

        @Override
        public void flush() {
            delegate.flush();
        }

        @Override
        public ChannelPromise voidPromise() {
            return delegate.voidPromise();
        }

        @Override
        public ChannelOutboundBuffer outboundBuffer() {
            return delegate.outboundBuffer();
        }
    }

    private class IoUringVsockIoHandle implements IoUringIoHandle {

        @Override
        public void handle(IoRegistration registration, IoEvent ioEvent) {
            IoUringIoEvent event = VSockIoUringOps.event(ioEvent);
            try {
                switch (event.opcode()) {
                    case VSockIoUringOps.OP_CONNECT:
                        handleConnectComplete(event.res());
                        break;
                    case VSockIoUringOps.OP_RECV:
                        handleReadComplete(event.res());
                        break;
                    case VSockIoUringOps.OP_SEND:
                        handleWriteComplete(event.res());
                        break;
                    case VSockIoUringOps.OP_ASYNC_CANCEL:
                        // Best-effort cancellation completion.
                        break;
                    default:
                        failAndClose(new IOException("Unexpected io_uring event: " + event));
                        break;
                }
            } finally {
                closeIfDelayedAndReady();
                cancelRegistrationIfIdle();
            }
        }

        @Override
        public void close() throws Exception {
            closeQuietly();
        }
    }
}
