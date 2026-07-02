package dreamlike.vsock;

import io.netty.channel.ChannelPromise;
import io.netty.channel.EventLoop;
import io.netty.channel.IoEvent;
import io.netty.channel.IoEventLoop;
import io.netty.channel.IoRegistration;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.LinuxSocket;
import io.netty.channel.epoll.VSockAddress;
import io.netty.channel.uring.IoUring;
import io.netty.channel.uring.IoUringIoEvent;
import io.netty.channel.uring.IoUringIoHandle;
import io.netty.util.concurrent.Future;
import io.netty.util.concurrent.GenericFutureListener;

import java.io.IOException;
import java.util.concurrent.atomic.AtomicBoolean;

public class VSockServerSocket extends EmbeddedChannel {
    static {
        Epoll.ensureAvailability();
        IoUring.ensureAvailability();
    }

    private final IoEventLoop ioEventLoop;
    private final VSockAddress vSockAddress;
    private final IoUringVsockServerIoHandle ioHandle;
    private final LinuxSocket linuxSocket;
    private final AtomicBoolean closed;
    private IoRegistration ioRegistration;
    private boolean acceptInFlight;
    private long acceptId;

    public VSockServerSocket(IoEventLoop ioEventLoop, VSockAddress vSockAddress)  {
        this.linuxSocket = LinuxSocket.newVSockStream();
        this.ioEventLoop = ioEventLoop;
        this.vSockAddress = vSockAddress;
        this.ioHandle = new IoUringVsockServerIoHandle();
        this.closed = new AtomicBoolean();
    }

    public Future<Void> listen() {
        try {
            linuxSocket.bindVSock(vSockAddress);
            linuxSocket.listen(16);
            ChannelPromise listenFuture = newPromise();
            ioEventLoop.register(ioHandle)
                    .addListener(new GenericFutureListener<>() {
                        @Override
                        public void operationComplete(Future<? super IoRegistration> future) throws Exception {
                            if (future.isSuccess()) {
                                // ioRegistration都是在eventloop所以这里不用volatile也可以
                                VSockServerSocket.this.ioRegistration = (IoRegistration) future.getNow();
                                if (submitAccept()) {
                                    listenFuture.setSuccess(null);
                                } else {
                                    listenFuture.setFailure(new IOException("io_uring accept submit failed"));
                                }
                            } else {
                                listenFuture.setFailure(future.cause());
                                closeChannel();
                            }
                        }
                    });
            return listenFuture;
        } catch (IOException e) {
            closeQuietly();
            return newFailedFuture(e);
        }
    }

    @Override
    public EventLoop eventLoop() {
        if (ioEventLoop == null) {
            return super.eventLoop();
        }
        return ioEventLoop;
    }

    private boolean submitAccept() {
        if (closed.get() || acceptInFlight || ioRegistration == null) {
            return false;
        }
        long id = ioRegistration.submit(VSockIoUringOps.accept(linuxSocket.intValue()));
        if (id == 0) {
            failAndClose(new IOException("io_uring accept submit failed"));
            return false;
        }
        acceptId = id;
        acceptInFlight = true;
        return true;
    }

    private void handleAcceptComplete(int res) {
        acceptId = 0;
        acceptInFlight = false;
        if (closed.get()) {
            closeAcceptedFd(res);
            return;
        }
        if (res >= 0) {
            try {
                VSockSocket vSockSocket = new VSockSocket(res);
                submitAccept();
                VSockServerSocket.this.writeOneInbound(vSockSocket);
            } catch (Throwable cause) {
                closeAcceptedFd(res);
                failAndClose(cause);
            }
            return;
        }
        if (res == VSockIoUringOps.ERRNO_ECANCELED_NEGATIVE) {
            return;
        }
        if (res == VSockIoUringOps.ERRNO_EAGAIN_NEGATIVE) {
            submitAccept();
            return;
        }
        failAndClose(VSockIoUringOps.ioException("io_uring accept", res));
    }

    private static void closeAcceptedFd(int fd) {
        if (fd >= 0) {
            try {
                LinuxSocket.newSocket(fd).close();
            } catch (IOException ignore) {
                // Ignore close failures for accepted sockets we failed to hand off.
            }
        }
    }

    private void failAndClose(Throwable cause) {
        pipeline().fireExceptionCaught(cause);
        closeChannel();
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
            cancelOutstandingAccept();
            try {
                linuxSocket.close();
            } catch (IOException ignore) {
                // Ignore close failures in this small wrapper.
            }
        }
        cancelRegistrationIfIdle();
    }

    private void cancelOutstandingAccept() {
        IoRegistration registration = ioRegistration;
        if (registration != null && registration.isValid() && acceptId != 0) {
            try {
                registration.submit(VSockIoUringOps.asyncCancel(acceptId));
            } catch (Throwable ignore) {
                // Best-effort cancellation; fd close will also complete pending accept.
            }
            acceptId = 0;
        }
    }

    private void cancelRegistrationIfIdle() {
        IoRegistration registration = ioRegistration;
        if (closed.get() && registration != null && registration.isValid() && !acceptInFlight) {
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

    private class IoUringVsockServerIoHandle implements IoUringIoHandle {

        @Override
        public void handle(IoRegistration registration, IoEvent ioEvent) {
            IoUringIoEvent event = VSockIoUringOps.event(ioEvent);
            try {
                switch (event.opcode()) {
                    case VSockIoUringOps.OP_ACCEPT:
                        handleAcceptComplete(event.res());
                        break;
                    case VSockIoUringOps.OP_ASYNC_CANCEL:
                        // Best-effort cancellation completion.
                        break;
                    default:
                        failAndClose(new IOException("Unexpected io_uring event: " + event));
                        break;
                }
            } finally {
                cancelRegistrationIfIdle();
            }
        }

        @Override
        public void close() throws Exception {
            closeQuietly();
        }
    }
}
