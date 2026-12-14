package com.noma4i.dblayer

import kotlinx.coroutines.suspendCancellableCoroutine
import okhttp3.Call
import okhttp3.Callback
import okhttp3.OkHttpClient
import okhttp3.Request
import okhttp3.RequestBody.Companion.toRequestBody
import okhttp3.Response as HttpResponse
import java.io.IOException
import java.security.cert.CertPathValidatorException
import java.security.cert.CertificateException
import java.util.Collections
import java.util.IdentityHashMap
import java.util.concurrent.TimeUnit
import javax.net.ssl.SSLHandshakeException
import kotlin.coroutines.resumeWithException

internal class ResponseLimitException(limit: ULong) : IOException("the answer is above the limit of $limit bytes")

internal fun rawFailure(error: Throwable): RawFailure =
    if (error is ResponseLimitException) RawFailure("DBlayer.ResponseLimit", 1L, error.message ?: "") else RawFailure(failureDomain(error), null, error.message ?: error.toString())

private fun failureDomain(error: Throwable): String {
    if (error is SSLHandshakeException) {
        val seen = Collections.newSetFromMap(IdentityHashMap<Throwable, Boolean>())
        var cause: Throwable? = error
        while (cause != null && seen.add(cause)) {
            if (cause is CertificateException) return CertificateException::class.java.name
            if (cause is CertPathValidatorException) return CertPathValidatorException::class.java.name
            cause = cause.cause
        }
    }
    return error.javaClass.name
}

/** Reads the answer in pieces and stops at the first byte above `limit`: the body above the limit never sits in memory. */
internal fun HttpResponse.text(limit: ULong): String {
    val source = body.source()
    val buffer = okio.Buffer()
    val bound = limit.toLong()
    if (body.contentLength() > bound) throw ResponseLimitException(limit)
    while (source.read(buffer, minOf(8192L, bound - buffer.size + 1L)) >= 0L) {
        if (buffer.size > bound) throw ResponseLimitException(limit)
    }
    return buffer.readUtf8()
}

internal fun urlFailure(): RawFailure = RawFailure("url", null, "")

internal suspend fun <T> Call.exchange(read: (HttpResponse) -> T): T = suspendCancellableCoroutine { continuation ->
    enqueue(object : Callback {
        override fun onFailure(call: Call, e: IOException) = continuation.resumeWithException(e)
        override fun onResponse(call: Call, response: HttpResponse) {
            val result = runCatching { response.use(read) }
            continuation.resumeWith(result)
        }
    })
    continuation.invokeOnCancellation { cancel() }
}

internal fun OkHttpClient.timed(connectMs: ULong, requestMs: ULong, total: Boolean = true): OkHttpClient = newBuilder()
    .connectTimeout(connectMs.toLong(), TimeUnit.MILLISECONDS)
    .readTimeout(requestMs.toLong(), TimeUnit.MILLISECONDS)
    .writeTimeout(requestMs.toLong(), TimeUnit.MILLISECONDS)
    .callTimeout(if (total) requestMs.toLong() else 0L, TimeUnit.MILLISECONDS)
    .build()

internal suspend fun OkHttpClient.run(request: HttpRequest): RawOutcome {
    val http = try {
        Request.Builder().url(request.url).method(request.method, request.body.toRequestBody()).apply {
            request.headers.forEach { (field, value) -> header(field, value) }
        }.build()
    } catch (error: IllegalArgumentException) {
        return RawOutcome.Failed(urlFailure())
    }
    return try {
        val routed = if (request.purpose == NetworkPurpose.TRANSFER) UploadNetwork.route(this) else this
        routed.timed(request.connectMs, request.requestMs).newCall(http).exchange { response ->
            val serverTime = response.headers.values("X-Server-Time").singleOrNull()?.takeUnless { it.contains(',') }
            RawOutcome.Response(
                status = response.code.toUShort(),
                etag = null,
                body = response.text(request.responseLimit),
                serverTime = serverTime,
            )
        }
    } catch (error: IOException) {
        RawOutcome.Failed(rawFailure(error))
    }
}
