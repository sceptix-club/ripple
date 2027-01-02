package com.example.ripple.mesh

internal expect fun runConcurrently(workerCount: Int, action: () -> Unit)
