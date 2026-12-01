package com.noma4i.dblayer

import android.app.Application
import android.app.Notification
import android.app.job.JobScheduler
import com.noma4i.dblayer.models.Asset
import com.noma4i.dblayer.models.User
import com.noma4i.dblayer.models.modelsJSON
import java.nio.file.Files
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.selects.select
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.put
import okhttp3.mockwebserver.MockResponse
import okhttp3.mockwebserver.MockWebServer
import org.junit.Assert.assertEquals
import org.junit.Assert.assertNotNull
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import org.robolectric.Robolectric
import org.robolectric.Shadows.shadowOf

@org.junit.runner.RunWith(org.robolectric.RobolectricTestRunner::class)
@org.robolectric.annotation.Config(sdk = [35], shadows = [PulsingService::class])
class UploadWorkTest {
    private val notification = UploadNotification("Uploading", "Files are on their way", android.R.drawable.stat_sys_upload)

    @Test
    fun theApiLevelPicksTheUserInitiatedJobFromApi34AndTheForegroundServiceBelow() {
        assertEquals(UploadMode.ForegroundService, uploadMode(33))
        assertEquals(UploadMode.UserInitiatedJob, uploadMode(34))
        assertEquals(UploadMode.UserInitiatedJob, uploadMode(36))
    }

    @Test
    fun theJobIsUserInitiatedNeedsANetworkAndIsNotPersisted() {
        val context = org.robolectric.RuntimeEnvironment.getApplication()
        val round = RoundJob(7uL, 3u, 9uL)
        assertNull(UploadJobService.schedule(context, round, UploadNotifications.build(context, notification)))
        val job = context.getSystemService(JobScheduler::class.java).allPendingJobs.single()
        assertTrue(job.isUserInitiated)
        assertTrue(job.networkType != android.app.job.JobInfo.NETWORK_TYPE_NONE)
        assertTrue(!job.isPersisted)
        assertEquals("the system job carries the round value of the core", round, roundJobOf(job.extras))
        assertUploadNotification(job.transientExtras.getParcelable(UploadNotifications.EXTRA, Notification::class.java))
    }

    @Test
    fun onlyUploadRequestsGoThroughTheNetworkOfTheRunningJob() = bounded {
        UploadNetwork.requested(RoundJob(1uL, 3u, 1uL))
        UploadNetwork.started(RoundJob(1uL, 3u, 1uL), null)
        try {
            MockWebServer().use { server ->
                repeat(2) { server.enqueue(MockResponse().setResponseCode(200).setBody("""{"data":{}}""")) }
                server.start()
                val transport = OkHttpTransport()
                val graphql = probeRequest(server.url("/graphql").toString(), "{}")
                assertEquals(RawOutcome.Response(200u, null, """{"data":{}}"""), transport.send(graphql))
                refused { transport.send(graphql.copy(purpose = NetworkPurpose.TRANSFER)) }
                refused { OkHttpTransport().send(probeRequest(server.url("/api/graphql").toString(), "a.b.c.d.e").copy(purpose = NetworkPurpose.TRANSFER)) }
                UploadNetwork.ended(3u)
                assertEquals(RawOutcome.Response(200u, null, """{"data":{}}"""), transport.send(graphql.copy(purpose = NetworkPurpose.TRANSFER)))
            }
        } finally {
            UploadNetwork.ended(3u)
        }
    }

    /** boundary_round_orders (P-BND-08, D-194): the late start, the end and the network change of another round leave the network of the running round. */
    @Test
    fun theLateStartTheEndAndTheNetworkChangeOfAnotherRoundLeaveTheRunningRound() = bounded {
        val running = RoundJob(2uL, 4u, 1uL)
        val late = RoundJob(1uL, 3u, 1uL)
        UploadNetwork.requested(late)
        UploadNetwork.requested(running)
        UploadNetwork.started(running, null)
        try {
            UploadNetwork.started(late, null)
            UploadNetwork.changed(late, null)
            UploadNetwork.ended(3u)
            MockWebServer().use { server ->
                server.start()
                refused { OkHttpTransport().send(probeRequest(server.url("/graphql").toString(), "{}").copy(purpose = NetworkPurpose.TRANSFER)) }
            }
            UploadNetwork.ended(4u)
            MockWebServer().use { server ->
                server.enqueue(MockResponse().setResponseCode(200).setBody("{}"))
                server.start()
                assertEquals(RawOutcome.Response(200u, null, "{}"), OkHttpTransport().send(probeRequest(server.url("/graphql").toString(), "{}").copy(purpose = NetworkPurpose.TRANSFER)))
            }
        } finally {
            UploadNetwork.ended(3u)
            UploadNetwork.ended(4u)
        }
    }

    /** boundary_round_orders (P-BND-08, D-194): two starts with different identities on one service both reach the owner. */
    @Test
    fun twoStartCommandsWithDifferentIdentitiesReachTheOwnerBoth() = bounded {
        val context = org.robolectric.RuntimeEnvironment.getApplication()
        val database = openSigned(Config(null), modelsJSON, MockTransport())
        val ended = java.util.concurrent.CopyOnWriteArrayList<UInt>()
        try {
            database.setRoundJobs(object : RoundJobsSink {
                override fun scheduleJob(job: RoundJob) {}
                override fun endJob(roundId: UInt) { ended.add(roundId); TestPulse.pulse() }
                override fun roundProgress(roundId: UInt, fraction: Double) {}
            })
            val controller = Robolectric.buildService(UploadService::class.java).create()
            controller.withIntent(scheduleForeground(context, RoundJob(1uL, 1u, 1uL))).startCommand(0, 1)
            controller.withIntent(scheduleForeground(context, RoundJob(2uL, 2u, 1uL))).startCommand(0, 2)
            UploadService.opened(database)
            eventually("the owner answered both starts") { ended.toSet() == setOf(1u, 2u) }
        } finally {
            closeForCleanup()
        }
    }

    @Test
    fun aSecondRoundJobsSinkIsRefused() = bounded {
        val database = openSigned(Config(null), modelsJSON, MockTransport())
        try {
            val sink = object : RoundJobsSink {
                override fun scheduleJob(job: RoundJob) {}
                override fun endJob(roundId: UInt) {}
                override fun roundProgress(roundId: UInt, fraction: Double) {}
            }
            database.setRoundJobs(sink)
            assertTrue(runCatching { database.setRoundJobs(sink) }.exceptionOrNull() is DbException.Invalid)
        } finally {
            closeForCleanup()
        }
    }

    /** boundary_round_orders (P-BND-08, D-176): the core issues one round id per process, so a late `EndJob` of round A leaves the pending job and the network of round B. */
    @Test
    fun aLateEndJobOfAnOldRoundLeavesThePendingJobAndTheNetworkOfTheNewRound() = bounded {
        val context = org.robolectric.RuntimeEnvironment.getApplication()
        val scheduler = context.getSystemService(JobScheduler::class.java)
        val database = openSigned(Config(null), modelsJSON, MockTransport())
        try {
            val rounds = UploadRounds(context, database, notification, UploadScheduler { _, _, _ -> null })
            UploadNetwork.requested(RoundJob(2uL, 8u, 1uL))
            UploadNetwork.started(RoundJob(2uL, 8u, 1uL), null)
            UploadJobService.schedule(context, RoundJob(2uL, 8u, 1uL), UploadNotifications.build(context, notification))
            rounds.endJob(7u)
            assertEquals(8u, roundJobOf(scheduler.getPendingJob(UploadJobService.JOB_ID)!!.extras).roundId)
            refused { OkHttpTransport().send(probeRequest("http://127.0.0.1:1/graphql", "{}").copy(purpose = NetworkPurpose.TRANSFER)) }
            rounds.endJob(8u)
            assertNull(scheduler.getPendingJob(UploadJobService.JOB_ID))
        } finally {
            UploadNetwork.ended(8u)
            closeForCleanup()
        }
    }

    @Test
    fun theProgressOfTheRoundIsTheProgressOfTheNotificationOfTheJob() {
        val context = org.robolectric.RuntimeEnvironment.getApplication()
        val progress = UploadNotifications.build(context, notification, 0.4)
        assertUploadNotification(progress)
        assertEquals(40, progress.extras.getInt(Notification.EXTRA_PROGRESS))
    }

    private suspend fun refused(block: suspend () -> RawOutcome) {
        val outcome = block()
        assertTrue("expected a failed outcome, got $outcome", outcome.rawFailure() != null)
    }

    @Test
    fun aRefusedBackgroundStartIsKeptOnTheItemsOfTheRound() = bounded {
        val directory = Files.createTempDirectory("accepted").toFile()
        try {
            val source = java.io.File(directory, "image.png").apply { writeText("image") }
            val database = openSigned(Config(null), modelsJSON, MockTransport(), operations = """[{"name":"CreateBlob","document":"mutation CreateBlob { createBlob { url headers signedId blobId } }"},{"name":"CreateAssets","document":"mutation CreateAssets { createAssets { assets { id clientKey size } } }"}]""")
            database.setOnline(false)
            database.setRoundJobs(UploadRounds(org.robolectric.RuntimeEnvironment.getApplication(), database, notification, UploadScheduler { _, _, _ -> Refusal(RoundRefusal.JOB_REFUSED, "") }))
            fun batch(keys: IntRange) = keys.map { UploadItem(values = buildJsonObject { put("clientKey", "key-$it"); put("size", 2) }, path = source.path) }
            val rows = AccountScope.current().uploadBatch(Asset, batch(0..1), UploadBatchRequest(operation = "create_files"))
            Asset.ids(rows.items.map { it.optimisticValue.id }).rowsReach("every member of the refused batch shows the reason") { found ->
                found.size == rows.items.size && found.all { it.uploads.values.singleOrNull()?.error?.message?.contains("while the app was not visible") == true }
            }
        } finally {
            closeForCleanup()
            directory.deleteRecursively()
        }
    }

    @Test
    fun theUploadServiceShowsItsNotificationBeforeOpenFinishedAndStopsWhenNothingIsUnfinished() = bounded {
        closeForCleanup()
        val context = org.robolectric.RuntimeEnvironment.getApplication()
        val controller = Robolectric.buildService(UploadService::class.java).create()
        controller.withIntent(scheduleForeground(context, RoundJob(1uL, 1u, 1uL))).startCommand(0, 1)
        assertUploadNotification(shadowOf(controller.get()).lastForegroundNotification)
        assertTrue(!shadowOf(controller.get()).isStoppedBySelf)
        try {
            DBlayer.open(context, endpoint = SCRIPTED_ENDPOINT, transport = MockTransport(), modelsJson = modelsJSON, operations = UPLOAD_STEP_OPERATIONS.filter { it.first != "CreateAsset" }.map { (name, text) -> object : GraphQLOperation { override val operationName = name; override val document = text } }, uploadNotification = notification)
            eventually("the service stops by itself when no upload is unfinished") { shadowOf(controller.get()).isStoppedBySelf }
        } finally {
            closeForCleanup()
        }
    }

    private fun scheduleForeground(context: Application, round: RoundJob): android.content.Intent {
        assertNull(UploadService.start(context, round, UploadNotifications.build(context, notification)))
        return checkNotNull(shadowOf(context).nextStartedService)
    }

    private fun assertUploadNotification(posted: Notification?) {
        assertNotNull("the scheduled upload carries a notification", posted)
        val shown = checkNotNull(posted)
        assertEquals(notification.title, shown.extras.getCharSequence(Notification.EXTRA_TITLE)?.toString())
        assertEquals(notification.text, shown.extras.getCharSequence(Notification.EXTRA_TEXT)?.toString())
        assertEquals(notification.smallIcon, shown.smallIcon.resId)
    }
}
