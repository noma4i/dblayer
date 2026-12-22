package com.noma4i.dblayer

import com.noma4i.dblayer.models.Moment
import com.noma4i.dblayer.models.modelsJSON
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.async
import kotlinx.coroutines.launch
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.mapNotNull
import kotlinx.coroutines.flow.onEach
import kotlinx.coroutines.flow.toList
import kotlinx.coroutines.withTimeout
import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.jsonArray
import kotlinx.serialization.json.jsonObject
import org.junit.Assert.assertEquals
import org.junit.Assert.assertTrue
import org.junit.Test

private const val QUEUE_FEED = """{"data":{"feed":{"nodes":[{"__typename":"Moment","id":"1","uuid":"a","text":"m","likedByMe":false,"media":{},"createdAt":"2026-10-08T00:00:00.000Z"}],"pageInfo":{"hasNextPage":false,"endCursor":null}}}}"""
private const val QUEUE_UPDATED = """{"data":{"updateMoment":{"__typename":"Moment","id":"1","uuid":"a","text":"edited","likedByMe":false,"media":{},"createdAt":"2026-10-08T00:00:00.000Z"}}}"""
private val QUEUE_DEFS = """[{"name":"MomentsFeed","document":"query MomentsFeed(${'$'}first: Int, ${'$'}after: String) { feed(first: ${'$'}first, after: ${'$'}after) { nodes { id uuid text likedByMe media createdAt } pageInfo { hasNextPage endCursor } } }"},{"name":"UpdateMoment","document":"mutation UpdateMoment(${'$'}id: ID!, ${'$'}text: String) { updateMoment(id: ${'$'}id, text: ${'$'}text) { id uuid text likedByMe media createdAt } }"},{"name":"DeleteMoment","document":"mutation DeleteMoment(${'$'}id: ID!) { deleteMoment(id: ${'$'}id) { id } }"}]"""

private fun momentsKeepingUpdates(): String = JsonArray(Json.parseToJsonElement(modelsArrayJSON).jsonArray.map { model ->
    val fields = model.jsonObject
    if (fields["key"] != JsonPrimitive("Moment")) model else {
        val actions = fields.getValue("actions").jsonArray.map { action ->
            val properties = action.jsonObject
            if (properties["name"] == JsonPrimitive("update")) JsonObject(properties + ("on_failure" to JsonPrimitive("keep"))) else action
        }
        JsonObject(fields + ("actions" to JsonArray(actions)))
    }
}).toString()

/** The one reader a queue stream has: it takes every value in order, `until` waits for the first value that fits. */
private class QueueReader(scope: kotlinx.coroutines.CoroutineScope, queue: kotlinx.coroutines.flow.Flow<List<OperationInfo>>) {
    private val values = kotlinx.coroutines.channels.Channel<List<OperationInfo>>(kotlinx.coroutines.channels.Channel.UNLIMITED)
    private val reading = scope.launch { queue.collect { values.send(it) } }

    suspend fun until(fits: (List<OperationInfo>) -> Boolean): List<OperationInfo> {
        while (true) values.receive().let { if (fits(it)) return it }
    }

    fun close() = reading.cancel()
}

/** The queue of operations through its public API: `operations()` shows each write with its status, and `retry` takes the fields of an `OperationInfo`. */
class OperationQueueTest {
    @Test
    fun bridge_discard_same_action_parity_c9() = bounded {
        val transport = MockTransport()
        transport.enqueue("MomentsFeed", QUEUE_FEED)
        transport.enqueue("UpdateMoment", """{"errors":[{"message":"refused","extensions":{"code":"FORBIDDEN"}}]}""")
        try {
            openSigned(Config(null), specs(momentsKeepingUpdates()), transport)
            registerStandOperations(DBlayer.database, QUEUE_DEFS)
            Moment.feed.load()
            val moment = awaitWithin("the loaded moment") { Moment.recent.live.flow.first { it.isNotEmpty() } }.first()
            val scope = AccountScope.current()
            val queue = QueueReader(this, scope.operations().mapNotNull { (it as? OperationQueueItem.Queue)?.items })
            val first = moment.update(text = GraphQLNullable.Value("first"))
            val rejected = first.rejection()
            assertTrue(rejected.kept)
            DBlayer.database.setOnline(false)
            moment.update(text = GraphQLNullable.Value("second"))
            awaitWithin("both updates are present") { queue.until { it.size == 2 && it.any { op -> op.status == OperationQueueStatus.FAILED } } }
            moment.discard("update", scope)
            try {
                first.confirmed(discardOnFailure = true)
                throw AssertionError("the discarded receipt confirmed")
            } catch (error: DbException.Interrupted) {
                assertEquals("Discarded", error.detail)
                assertEquals(null, error.discardReason)
            }
            val remaining = awaitWithin("the failed update is gone") { queue.until { it.size == 1 && it[0].status == OperationQueueStatus.PENDING } }
            assertEquals("update", remaining.single().action)
            assertEquals("second", Moment.find(moment.id).current()?.text)
            queue.close()
        } finally { closeForCleanup() }
    }

    @Test
    fun receipt_unknown_from_signed_server() = bounded {
        val transport = MockTransport()
        transport.enqueue("MomentsFeed", QUEUE_FEED)
        transport.enqueue("UpdateMoment", DbException.Unconfirmed())
        try {
            openSignedClocked(modelsJSON, transport, QUEUE_DEFS, writeReceipts = true)
            Moment.feed.load()
            val moment = awaitWithin("the loaded moment") { Moment.recent.live.flow.first { it.isNotEmpty() } }.first()
            val account = AccountScope.current()
            val queue = QueueReader(this, account.operations().mapNotNull { (it as? OperationQueueItem.Queue)?.items })
            val receipt = moment.update(text = GraphQLNullable.Value("edited"))
            try {
                receipt.confirmed()
                throw AssertionError("the unknown receipt confirmed")
            } catch (_: DbException.Unconfirmed) {
            }
            val kept = awaitWithin("the unconfirmed update is kept") { queue.until { it.size == 1 && it[0].status == OperationQueueStatus.UNCONFIRMED } }
            assertEquals("update", kept.single().action)
            assertEquals(1, transport.calls.count { it.operationName == "UpdateMoment" })
            assertEquals(1, (transport.cable as EncryptedCablePeer).server.operationRequests("UpdateMoment"))
            transport.enqueue("UpdateMoment", DbException.CompletedWithoutData(listOf("m77")))
            val repeated = account.sendAgain(kept.single())
            try {
                repeated.confirmed()
                throw AssertionError("the repeat confirmed")
            } catch (error: DbException.CompletedWithoutData) {
                assertEquals(listOf("m77"), error.receiptIds)
            }
            awaitWithin("the queue is empty") { queue.until { it.isEmpty() } }
            assertEquals(2, transport.calls.count { it.operationName == "UpdateMoment" })
            assertEquals(2, (transport.cable as EncryptedCablePeer).server.operationRequests("UpdateMoment"))
            queue.close()
        } finally { closeForCleanup() }
    }

    @Test
    fun requestsStreamCarriesTheOperationAndReasonOfALoad() = bounded {
        val transport = MockTransport()
        transport.enqueue("MomentsFeed", QUEUE_FEED)
        try {
            openSigned(Config(null), modelsJSON, transport)
            registerStandOperations(DBlayer.database, QUEUE_DEFS)
            val items = kotlinx.coroutines.channels.Channel<RequestLogItem>(kotlinx.coroutines.channels.Channel.UNLIMITED)
            val reading = launch { DBlayer.requests().collect { items.send(it) } }
            while (withTimeout(5000) { items.receive() } !is RequestLogItem.Ready) continue
            Moment.feed.load()
            var sent = withTimeout(5000) { items.receive() }
            while (sent !is RequestLogItem.Request) sent = withTimeout(5000) { items.receive() }
            assertEquals("MomentsFeed", sent.operation)
            assertEquals(RequestReason.LOAD, sent.reason)
            assertTrue(Json.parseToJsonElement(sent.variablesJson).jsonObject.containsKey("first"))
            reading.cancel()
        } finally { closeForCleanup() }
    }

    @Test
    fun theStatusAndQueueStreamsEndWithTheCauseOfTheCore() = bounded {
        val transport = MockTransport()
        transport.enqueue("MomentsFeed", QUEUE_FEED)
        openSigned(Config(null), modelsJSON, transport)
        registerStandOperations(DBlayer.database, QUEUE_DEFS)
        Moment.feed.load()
        val moment = withTimeout(5000) { Moment.recent.live.flow.first { it.isNotEmpty() } }.first()
        val scope = AccountScope.current()
        val queueReady = CompletableDeferred<Unit>()
        val statusReady = CompletableDeferred<Unit>()
        val queue = async { scope.operations().onEach { queueReady.complete(Unit) }.toList() }
        val status = async { scope.uploadStatus(moment, "upload_clip").uploadStatus.onEach { statusReady.complete(Unit) }.toList() }
        withTimeout(5000) { queueReady.await() }
        withTimeout(5000) { statusReady.await() }

        closeForCleanup()

        assertEquals(EndCause.Closed, (withTimeout(5000) { queue.await() }.last() as OperationQueueItem.Ended).cause)
        assertEquals(EndCause.Closed, (withTimeout(5000) { status.await() }.last() as TransferItem.Ended).cause)
    }
}
