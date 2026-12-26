package com.noma4i.dblayer

import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Rule
import org.junit.Test
import org.junit.rules.TemporaryFolder
import java.io.File

private fun localModel(key: String, partition: String): String {
    fun field(name: String, kind: String) =
        """{"name":"$name","kind":{"type":"scalar","kind":"$kind"},"nullable":false,"optional":false,"default":null,"indexed":false,"id_from_parent":null,"from":null,"app_type":null,"merge":null}"""
    return """{"key":"$key","fields":[${field("id", "id")},${field("text", "str")}],"associations":[],"relations":[],"indexes":[],"actions":[],"ephemeral":[],"storage":"local","partition":"$partition"}"""
}

@org.junit.runner.RunWith(org.robolectric.RobolectricTestRunner::class)
@org.robolectric.annotation.Config(sdk = [35])
class WriteAdmissionTests {
    @get:Rule val directory = TemporaryFolder()

    @Test
    fun restrictedLocalCreateThrowsNoSessionAndKeepsDeviceWrites() = bounded {
        val models = """{"models":[${localModel("DeviceNote", "device")},${localModel("AccountNote", "account")}]}"""
        suspend fun saveAndReadDevice(text: String) {
            val saved = onAccountOf(null) { _, database, epoch -> database.create(epoch, "DeviceNote", """{"text":"$text"}""", "{}") }
            val id = requireNotNull(saved.optimisticValue) { "device create returned no row" }.id
            val stored = onAccountOf(null) { database, _, epoch -> database.readRow(epoch, "DeviceNote", id) }
            assertEquals(listOf<Cell>(Cell.Text(text)), stored?.cells)
        }
        try {
            withTimeout(15_000) {
                DBlayer.open(
                    org.robolectric.RuntimeEnvironment.getApplication(),
                    modelsJson = models,
                    path = File(directory.root, "admission.sqlite").absolutePath,
                    uploadNotification = UploadNotification("Uploading", "Files are on their way", 1),
                )

                saveAndReadDevice("before")
                val refused = runCatching {
                    onAccountOf(null) { _, database, epoch -> database.create(epoch, "AccountNote", """{"text":"account"}""", "{}") }
                }
                saveAndReadDevice("after")

                val failure = refused.exceptionOrNull()
                assertTrue(
                    "account create must throw NoSession, got ${failure?.javaClass?.name ?: "a receipt"}",
                    failure is DbException.NoSession,
                )
            }
        } finally {
            withContext(NonCancellable) { withTimeout(5_000) { closeForCleanup() } }
        }
    }
}
