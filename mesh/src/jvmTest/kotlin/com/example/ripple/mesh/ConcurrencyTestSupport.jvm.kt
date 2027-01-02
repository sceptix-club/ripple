package com.example.ripple.mesh

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicReference

internal actual fun runConcurrently(workerCount: Int, action: () -> Unit) {
    val ready = CountDownLatch(workerCount)
    val start = CountDownLatch(1)
    val failure = AtomicReference<Throwable?>(null)

    val threads = List(workerCount) { index ->
        Thread({
            ready.countDown()
            try {
                start.await()
                action()
            } catch (t: Throwable) {
                failure.compareAndSet(null, t)
            }
        }, "token-bucket-test-$index").apply { start() }
    }

    ready.await()
    start.countDown()
    threads.forEach { it.join() }

    failure.get()?.let { throw it }
}
