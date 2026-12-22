package com.noma4i.dblayer

import org.junit.Assert.assertEquals
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import java.io.IOException
import java.net.ConnectException
import java.net.SocketTimeoutException
import javax.net.ssl.SSLHandshakeException

class TransportFailureTest {
    @Test
    fun interruptionRoundTripKeepsEachReasonWithItsError() {
        val pairs = listOf<Pair<DiscardReason?, String?>>(
            DiscardReason.TARGET_REMOVED_WHILE_WAITING to "target_removed_while_waiting",
            DiscardReason.UPLOAD_CANCELLED to "upload_cancelled",
            null to null,
        )
        for ((expected, raw) in pairs) {
            val error = DbException.Interrupted("Discarded", expected)
            val returned = FfiConverterTypeDbError.lift(FfiConverterTypeDbError.lower(error)) as DbException.Interrupted
            assertEquals("Discarded", returned.detail)
            assertEquals(expected, returned.discardReason)
            assertEquals(raw, returned.discardReason?.rawValue)
            assertEquals("detail=Discarded", returned.message)
        }
    }

    @Test
    fun handshakeReportsCertificateEvidenceThroughNestedCauses() {
        val cases = listOf(
            java.security.cert.CertificateExpiredException() to java.security.cert.CertificateException::class.java.name,
            java.security.cert.CertPathValidatorException() to java.security.cert.CertPathValidatorException::class.java.name,
            java.io.EOFException() to SSLHandshakeException::class.java.name,
        )
        for ((cause, domain) in cases) {
            val raw = rawFailure(SSLHandshakeException("handshake").apply { initCause(IOException(cause)) })
            assertEquals(domain, raw.domain)
            assertNull(raw.code)
            assertEquals("handshake", raw.message)
        }
    }

    private val table: List<Throwable> = listOf(
        kotlinx.coroutines.CancellationException("cancelled"),
        SSLHandshakeException("handshake"),
        ConnectException("refused"),
        SocketTimeoutException("timeout"),
        IOException("unexpected end of stream"),
        IllegalStateException("closed"),
    )

    @Test
    fun bridge_prop_classifier_only_theWrapperReportsTheClassNameAndTheTextOfThePlatformError() {
        for (error in table) {
            val raw = rawFailure(error)
            assertEquals(error.toString(), error.javaClass.name, raw.domain)
            assertNull(raw.code)
            assertEquals(error.message, raw.message)
        }
    }

    @Test
    fun theExecutorAppliesTheRequestTimeoutOfTheCore() = bounded {
        okhttp3.mockwebserver.MockWebServer().use { server ->
            server.enqueue(okhttp3.mockwebserver.MockResponse().setSocketPolicy(okhttp3.mockwebserver.SocketPolicy.NO_RESPONSE))
            server.start()
            val request = HttpRequest(Author.SESSION, 0uL, 1u, server.url("/graphql").toString(), "POST", emptyMap(), "{}", 10_000uL, 300uL, NetworkPurpose.STANDARD, 16uL * 1024uL * 1024uL, "Probe", null)
            val failure = OkHttpTransport().send(request).rawFailure()
            assertTrue("$failure", failure?.domain in listOf("java.net.SocketTimeoutException", "java.io.InterruptedIOException"))
        }
    }

    @Test
    fun anAddressThatIsNoHttpUrlFailsBeforeTheNetwork() = bounded {
        val request = HttpRequest(Author.SESSION, 0uL, 1u, "ftp://example.test/graphql", "POST", emptyMap(), "{}", 10_000uL, 10_000uL, NetworkPurpose.STANDARD, 16uL * 1024uL * 1024uL, "Probe", null)
        assertEquals("url", OkHttpTransport().send(request).rawFailure()?.domain)
        val file = java.io.File.createTempFile("upload", ".bin").apply { writeText("file"); deleteOnExit() }
        val progress = object : ByteProgress(NoHandle) {
            override fun sent(bytes: ULong) {}
            override fun isCancelled() = false
        }
        val put = putFile(okhttp3.OkHttpClient(), "ftp://example.test/upload", emptyMap(), 10_000uL, 10_000uL, PutFile(file.path, 0u, 4u), progress, 64uL * 1024uL)
        assertEquals("url", put.rawFailure()?.domain)
    }
}
