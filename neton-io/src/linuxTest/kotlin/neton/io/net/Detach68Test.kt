package neton.io.net

import kotlinx.coroutines.withTimeout
import neton.io.bytes.Buffer
import neton.io.core.IoStream
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class Detach68Test {
    @Test
    fun oldPayloadDoesNotReachReusedDescriptor() = runReactor {
        val listener = listen("127.0.0.1", 0)
        val port = listener.localAddress.port
        suspend fun IoStream.sendByte(value: Int) {
            val buf = Buffer(64)
            buf.writeBytes(byteArrayOf(value.toByte()))
            while (buf.readableBytes > 0) write(buf)
        }
        suspend fun IoStream.expectByte(value: Int) {
            val buf = Buffer(64)
            assertEquals(1, read(buf))
            assertEquals(value.toByte(), buf.readAll().single())
        }
        try {
            withTimeout(30000) {
                var reused = 0
                repeat(512) {
                    val a = connect("127.0.0.1", port)
                    val b = connect("127.0.0.1", port)
                    try {
                        val old = listener.accept() as ReactorStream
                        try {
                            assertTrue(old.hasDetachedReceiveOnClose())
                            a.sendByte(1)
                            old.expectByte(1)
                            a.sendByte(2)
                        } finally { old.close() }
                        val fresh = listener.accept() as ReactorStream
                        try {
                            if (fresh.fd == old.fd) reused++
                            b.sendByte(3)
                            fresh.expectByte(3)
                        } finally { fresh.close() }
                    } finally { a.close(); b.close() }
                }
                println("Reused descriptors: $reused")
                assertTrue(reused > 0)
            }
        } finally { listener.close() }
    }
}
