package dreamlike.vsock;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.ByteBufAllocator;
import io.netty.channel.IoEventLoop;
import io.netty.channel.MultiThreadIoEventLoopGroup;
import io.netty.channel.embedded.EmbeddedChannel;
import io.netty.channel.epoll.Epoll;
import io.netty.channel.epoll.LinuxSocket;
import io.netty.channel.epoll.VSockAddress;
import io.netty.channel.uring.IoUring;
import io.netty.channel.uring.IoUringIoHandler;
import io.netty.util.ReferenceCountUtil;
import io.netty.util.concurrent.Future;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Field;
import java.lang.reflect.Method;
import java.util.concurrent.ThreadLocalRandom;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

class VSockSocketTest {
    private static final int FRAME_LENGTH = 1024;
    private static final long TIMEOUT_SECONDS = 5;

    @Test
    void fixedLengthReadWriteOverLoopbackVsock() throws Exception {
        assumeTrue(IoUring.isAvailable(), "io_uring is not available: " + IoUring.unavailabilityCause());
        assumeTrue(isVSockAvailable(), "AF_VSOCK is not available on this host");

        MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, IoUringIoHandler.newFactory());
        IoEventLoop loop = group.next();
        int port = ThreadLocalRandom.current().nextInt(20_000, 60_000);

        VSockServerSocket server = new VSockServerSocket(
                loop, new VSockAddress(VSockAddress.VMADDR_CID_LOCAL, port));
        VSockSocket client = new VSockSocket(loop);
        VSockSocket accepted = null;
        ByteBuf serverFrame = null;
        ByteBuf clientFrame = null;

        try {
            awaitSuccess(server.listen());
            awaitSuccess(client.connect(new VSockAddress(VSockAddress.VMADDR_CID_LOCAL, port)));

            accepted = readInboundEventually(server, VSockSocket.class);

            Future<?> rejectedWrite = client.writeAndFlush("bad");
            awaitDone(rejectedWrite);
            assertInstanceOf(UnsupportedOperationException.class, rejectedWrite.cause());

            ByteBuf outbound = heapPayload(0x33);
            awaitSuccess(client.writeAndFlush(outbound));
            assertEquals(0, outbound.refCnt());

            serverFrame = readInboundEventually(accepted, ByteBuf.class);
            assertEquals(FRAME_LENGTH, serverFrame.readableBytes());
            assertPayload(serverFrame, 0x33);

            ByteBuf echo = ByteBufAllocator.DEFAULT.directBuffer(FRAME_LENGTH, FRAME_LENGTH);
            echo.writeBytes(serverFrame, serverFrame.readerIndex(), serverFrame.readableBytes());
            awaitSuccess(accepted.writeAndFlush(echo));

            clientFrame = readInboundEventually(client, ByteBuf.class);
            assertEquals(FRAME_LENGTH, clientFrame.readableBytes());
            assertPayload(clientFrame, 0x33);
        } finally {
            ReferenceCountUtil.release(serverFrame);
            ReferenceCountUtil.release(clientFrame);
            closeQuietly(accepted);
            closeQuietly(client);
            closeQuietly(server);
            group.shutdownGracefully(0, TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    @Test
    void closeWaitsForInFlightWriteCompletion() throws Exception {
        assumeTrue(IoUring.isAvailable(), "io_uring is not available: " + IoUring.unavailabilityCause());
        assumeTrue(isVSockAvailable(), "AF_VSOCK is not available on this host");

        MultiThreadIoEventLoopGroup group = new MultiThreadIoEventLoopGroup(1, IoUringIoHandler.newFactory());
        VSockSocket socket = new VSockSocket(group.next());
        try {
            setLongField(socket, "writeId", 1);

            Future<?> closeFuture = socket.close();
            assertFalse(closeFuture.isDone(), "close should be delayed while writeId is in-flight");

            setLongField(socket, "writeId", 0);
            invoke(socket, "closeIfDelayedAndReady");

            awaitSuccess(closeFuture);
            assertTrue(socket.closeFuture().isDone());
        } finally {
            closeQuietly(socket);
            group.shutdownGracefully(0, TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        }
    }

    private static boolean isVSockAvailable() {
        try {
            Epoll.ensureAvailability();
            LinuxSocket socket = LinuxSocket.newVSockStream();
            socket.close();
            return true;
        } catch (Throwable ignore) {
            return false;
        }
    }

    private static void setLongField(Object target, String name, long value) throws Exception {
        Field field = target.getClass().getDeclaredField(name);
        field.setAccessible(true);
        field.setLong(target, value);
    }

    private static void invoke(Object target, String name) throws Exception {
        Method method = target.getClass().getDeclaredMethod(name);
        method.setAccessible(true);
        method.invoke(target);
    }

    private static ByteBuf heapPayload(int seed) {
        ByteBuf buffer = ByteBufAllocator.DEFAULT.heapBuffer(FRAME_LENGTH, FRAME_LENGTH);
        for (int i = 0; i < FRAME_LENGTH; i++) {
            buffer.writeByte((seed + i) & 0xff);
        }
        return buffer;
    }

    private static void assertPayload(ByteBuf buffer, int seed) {
        int readerIndex = buffer.readerIndex();
        for (int i = 0; i < FRAME_LENGTH; i++) {
            assertEquals((seed + i) & 0xff, buffer.getUnsignedByte(readerIndex + i));
        }
    }

    private static void awaitSuccess(Future<?> future) throws Exception {
        awaitDone(future);
        if (!future.isSuccess()) {
            Throwable cause = future.cause();
            if (cause instanceof Exception) {
                throw (Exception) cause;
            }
            if (cause instanceof Error) {
                throw (Error) cause;
            }
            fail(cause);
        }
    }

    private static void awaitDone(Future<?> future) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        while (!future.isDone() && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertTrue(future.isDone(), "operation timed out");
    }

    private static <T> T readInboundEventually(EmbeddedChannel channel, Class<T> type) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(TIMEOUT_SECONDS);
        Object message;
        while (System.nanoTime() < deadline) {
            message = channel.readInbound();
            if (message != null) {
                assertInstanceOf(type, message);
                return type.cast(message);
            }
            Thread.sleep(10);
        }
        fail("timed out waiting for inbound " + type.getSimpleName());
        return null;
    }

    private static void closeQuietly(EmbeddedChannel channel) {
        if (channel == null) {
            return;
        }
        try {
            channel.close().await(TIMEOUT_SECONDS, TimeUnit.SECONDS);
        } catch (Throwable ignore) {
            // Ignore cleanup failures in tests.
        }
        try {
            channel.releaseInbound();
            channel.releaseOutbound();
        } catch (Throwable ignore) {
            // Ignore cleanup failures in tests.
        }
    }
}
