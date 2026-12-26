package com.noma4i.dblayer

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout

fun <T> bounded(body: suspend CoroutineScope.() -> T): T = runBlocking { withTimeout(20_000) { body() } }
