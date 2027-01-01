package neton.io.net

import kotlin.test.*
import neton.io.bytes.Buffer
import neton.io.bytes.Bytes

class Received116Test {
    @Test fun preserveSlicesAndUnreadBytes() {
        val source = ByteArray(16) { it.toByte() }
        for (pooled in listOf(false, true)) {
            val b = Buffer(16, pooled)
            b.writeBytes(source)
            val held = b.readSlice(9)
            val more = ByteArray(8192) { (it + 17).toByte() }
            b.appendReceived(more.size, null) { a, off -> more.copyInto(a, off) }
            assertContentEquals(source.copyOfRange(9, 16) + more, b.readAll())
            assertContentEquals(source.copyOfRange(0, 9), held.toByteArray())
        }
    }

    @Test fun detachBorrowedEvenWithCapacity() {
        val bytes = ByteArray(32) { it.toByte() }
        val b = Buffer()
        b.borrow(Bytes.wrap(bytes).slice(4, 8))
        b.appendReceived(1, null) { a, off -> a[off] = 42 }
        assertContentEquals(byteArrayOf(4, 5, 6, 7, 42), b.readAll())
        assertEquals(8, bytes[8].toInt())
    }

    @Test fun failedCopyDoesNotPublish() {
        val b = Buffer(16)
        b.writeByte(5)
        assertFailsWith<IllegalStateException> {
            b.appendReceived(32, null) { a, off -> a[off] = 7; error("interrupted") }
        }
        assertContentEquals(byteArrayOf(5), b.peekAll())
        for (n in listOf(0, -1, Int.MAX_VALUE)) {
            assertFailsWith<IllegalArgumentException> { b.appendReceived(n, null) { _, _ -> fail() } }
        }
        b.appendReceived(1, null) { a, off -> a[off] = 9 }
        assertContentEquals(byteArrayOf(5, 9), b.readAll())
    }
}
