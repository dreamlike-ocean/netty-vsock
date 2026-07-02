package dreamlike.vsock;

import io.netty.buffer.ByteBuf;
import io.netty.channel.epoll.VSockAddress;
import io.netty.channel.uring.IoUringIoEvent;
import io.netty.channel.uring.IoUringIoOps;
import io.netty.channel.unix.Buffer;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;

final class VSockIoUringOps {
    static final byte OP_ACCEPT = 13;
    static final byte OP_ASYNC_CANCEL = 14;
    static final byte OP_CONNECT = 16;
    static final byte OP_SEND = 26;
    static final byte OP_RECV = 27;

    static final int ERRNO_EAGAIN_NEGATIVE = -11;
    static final int ERRNO_EINPROGRESS_NEGATIVE = -115;
    static final int ERRNO_ECANCELED_NEGATIVE = -125;

    private static final short AF_VSOCK = 40;
    private static final int SIZEOF_SOCKADDR_VM = 16;

    private VSockIoUringOps() {
    }

    static IoUringIoEvent event(Object ioEvent) {
        return (IoUringIoEvent) ioEvent;
    }

    static IoUringIoOps accept(int fd) {
        return new IoUringIoOps(OP_ACCEPT, (byte) 0, (short) 0, fd,
                0, 0, 0, 0, (short) 0, (short) 0, (short) 0, 0, 0);
    }

    static IoUringIoOps connect(int fd, ByteBuffer sockaddrVm) {
        return new IoUringIoOps(OP_CONNECT, (byte) 0, (short) 0, fd,
                SIZEOF_SOCKADDR_VM, Buffer.memoryAddress(sockaddrVm), 0, 0,
                (short) 0, (short) 0, (short) 0, 0, 0);
    }

    static IoUringIoOps send(int fd, long address, int length) {
        return new IoUringIoOps(OP_SEND, (byte) 0, (short) 0, fd,
                0, address, length, 0, (short) 0, (short) 0, (short) 0, 0, 0);
    }

    static IoUringIoOps recv(int fd, long address, int length) {
        return new IoUringIoOps(OP_RECV, (byte) 0, (short) 0, fd,
                0, address, length, 0, (short) 0, (short) 0, (short) 0, 0, 0);
    }

    static IoUringIoOps asyncCancel(long userData) {
        return new IoUringIoOps(OP_ASYNC_CANCEL, (byte) 0, (short) 0, -1,
                0, userData, 0, 0, (short) 0, (short) 0, (short) 0, 0, 0);
    }

    static ByteBuffer sockaddrVm(VSockAddress address) {
        ByteBuffer memory = ByteBuffer.allocateDirect(SIZEOF_SOCKADDR_VM).order(ByteOrder.nativeOrder());
        memory.putShort(0, AF_VSOCK);
        memory.putShort(2, (short) 0);
        memory.putInt(4, address.getPort());
        memory.putInt(8, address.getCid());
        memory.putInt(12, 0);
        return memory;
    }

    static long memoryAddress(ByteBuf buffer) throws IOException {
        if (!buffer.hasMemoryAddress()) {
            throw new IOException("ByteBuf does not expose a native memory address: " + buffer.getClass().getName());
        }
        return buffer.memoryAddress();
    }

    static IOException ioException(String operation, int res) {
        return new IOException(operation + " failed with io_uring result " + res);
    }
}
