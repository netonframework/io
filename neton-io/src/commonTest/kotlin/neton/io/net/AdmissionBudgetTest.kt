package neton.io.net

import kotlinx.coroutines.*
import neton.io.core.*
import kotlin.test.*
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

class AdmissionBudgetTest {
    @Test fun capacityAndCancellation() = runReactor {
        val gate = Admission(1, 1_000, maxWaiters = 1)
        gate.withPermit {
            val waiter = launch(start = CoroutineStart.UNDISPATCHED) { gate.withPermit { error("entered") } }
            assertEquals(1L, gate.waiting)
            assertFailsWith<AdmissionFullException> { gate.acquire() }
            waiter.cancelAndJoin()
            assertEquals(0L, gate.waiting)
            assertFailsWith<AdmissionTimeoutException> { gate.acquire(10.milliseconds) }
            assertEquals(1, gate.inUse)
        }
        assertFailsWith<AdmissionTimeoutException> { gate.acquire(Duration.ZERO) }
        assertFailsWith<IllegalStateException> { gate.withPermit { error("handler") } }
        assertEquals(0, gate.inUse)
        assertEquals(0L, gate.waiting)
        assertEquals(1L, gate.cancellations)
        assertEquals(1L, gate.rejections)
        assertEquals(2L, gate.timeouts)
    }
}
