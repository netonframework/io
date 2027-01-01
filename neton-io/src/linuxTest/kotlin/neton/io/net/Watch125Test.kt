package neton.io.net

import kotlinx.coroutines.*
import neton.io.bytes.Buffer
import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertTrue

class Watch125Test {
    @Test fun rotateReaderJobsCancelThenReuseDescriptor() = runReactor {
        val listener = listen("127.0.0.1", 0)
        val port = listener.localAddress.port
        var reused = 0
        try {
            withTimeout(30000) {
                repeat(64) {
                    val a = connect("127.0.0.1", port)
                    val b = connect("127.0.0.1", port)
                    try {
                        val old = listener.accept() as ReactorStream
                        try {
                            repeat(4) { value ->
                                val reader = async(start = CoroutineStart.UNDISPATCHED) {
                                    val buf = Buffer(32)
                                    assertEquals(1, old.read(buf))
                                    buf.readAll().single()
                                }
                                val out = Buffer(32)
                                out.writeBytes(byteArrayOf(value.toByte()))
                                while (out.readableBytes > 0) a.write(out)
                                assertEquals(value.toByte(), reader.await())
                            }
                            var caught = false
                            val parked = launch(start = CoroutineStart.UNDISPATCHED) {
                                try { old.read(Buffer(32)) }
                                catch (e: CancellationException) { caught = true; throw e }
                            }
                            parked.cancelAndJoin()
                            assertTrue(caught)
                        } finally { old.close() }
                        val fresh = listener.accept() as ReactorStream
                        try {
                            if (old.fd == fresh.fd) reused++
                            val out = Buffer(32)
                            out.writeBytes(byteArrayOf(77))
                            while (out.readableBytes > 0) b.write(out)
                            val buf = Buffer(32)
                            assertEquals(1, fresh.read(buf))
                            assertEquals(77.toByte(), buf.readAll().single())
                        } finally { fresh.close() }
                    } finally { a.close(); b.close() }
                }
            }
            println("Descriptor reuse count = $reused")
            assertTrue(reused > 0)
        } finally { listener.close() }
    }
}
