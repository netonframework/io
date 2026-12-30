package neton.io.net

import kotlin.test.Test
import kotlin.test.assertEquals
import kotlin.test.assertFalse
import kotlin.test.assertTrue

class AcceptRecoveryTest {
    @Test fun descriptorPressureIsTemporaryAndBackoffIsBounded() {
        assertTrue(descriptorLimit(platform.posix.EMFILE))
        assertTrue(descriptorLimit(platform.posix.ENFILE))
        assertFalse(descriptorLimit(platform.posix.EBADF))
        assertFalse(descriptorLimit(0))
        assertEquals(listOf(5L, 10L, 20L, 40L, 80L, 160L, 160L), (0..6).map(::acceptBackoffMillis))
    }
}
