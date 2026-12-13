package com.noma4i.dblayer

import com.noma4i.dblayer.models.Container
import com.noma4i.dblayer.models.Moment
import com.noma4i.dblayer.models.modelsJSON
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.flow.first
import kotlinx.serialization.json.JsonArray
import kotlinx.serialization.json.JsonPrimitive
import kotlinx.serialization.json.buildJsonObject
import org.junit.Assert.assertEquals
import org.junit.Test

@OptIn(DBlayerTestingApi::class)
class NodeReadTest {
    private val documents = listOf(
        "ContainerNode" to "query ContainerNode(\$id: ID!) { node(id: \$id) { ... on Container { id title shareUrl isPublic } } }",
        "ContainersByIds" to "query ContainersByIds(\$ids: [ID!]!) { nodes(ids: \$ids) { ... on Container { id title } } }",
        "MomentTranscodeStatus" to "query MomentTranscodeStatus(\$momentId: ID!) { node(id: \$momentId) { ... on Moment { id uuid createdAt media } } }",
    )

    private suspend fun open(): Pair<MockTransport, TestClock> {
        val transport = MockTransport()
        val defs = documents.map { (name, document) -> buildJsonObject { put("name", JsonPrimitive(name)); put("document", JsonPrimitive(document)) } }
        val clock = openSignedClocked(modelsJSON, transport, JsonArray(defs).toString())
        return transport to clock
    }

    private fun MockTransport.callsOf(operation: String) = calls.filter { it.operationName == operation }

    @Test
    fun publishedEntitiesAreAvailableInRequestedOrderBeforeListDelivery() = bounded {
        val (transport, _) = open()
        val ids = listOf("c1", "c2", "c3")
        transport.enqueue("ContainersByIds", """{"data":{"nodes":[{"id":"c1","title":"one"},{"id":"c2","title":"two"},{"id":"c3","title":"three"}]}}""")
        Container.nodes(ids)
        val account = AccountScope.current()
        fun peek(keys: List<String>, fetch: ReadFetch = ReadFetch.NEVER) =
            account.peekProjectedEntities(Container, keys, fetch).map { it.id }
        val calls = transport.calls.size
        val baseline = DBlayer.subscriptionCensus().observedQueries
        assertEquals(emptyList<String>(), peek(ids))
        assertEquals(baseline, DBlayer.subscriptionCensus().observedQueries)
        val held = ids.map { account.projectedEntity(Container, it, scope = this) }
        try {
            held.forEach { reader -> reader.projection.first { it.rows.isNotEmpty() } }
            val order = listOf("c3", "c1", "c2")
            assertEquals(order, peek(order))
            assertEquals(listOf("c3", "c1", "c3"), peek(listOf("c3", "absent", "c1", "c3")))
            assertEquals(emptyList<String>(), peek(ids, ReadFetch.IF_MISSING))
            assertEquals(emptyList<String>(), peek(listOf("absent"), ReadFetch.FORCE))
            assertEquals(baseline + 3uL, DBlayer.subscriptionCensus().observedQueries)
            assertEquals(calls, transport.calls.size)
            held.first().close()
            assertEquals(listOf("c3", "c2"), peek(order))
            DBlayer.sessionReset()
            assertEquals(emptyList<String>(), peek(order))
            held.last().projection.first { it.ended == EndCause.SessionEnded }
            assertEquals(emptyList<String>(), peek(order))
        } finally { held.forEach { it.close() } }
    }

    @Test
    fun secondReaderReadsWarmValueSynchronously() = bounded {
        val (transport, clock) = open()
        transport.enqueue("ContainerNode", """{"data":{"node":{"id":"c1","title":"warm"}}}""")
        Container.node("c1")
        val account = AccountScope.current()
        val job = Job(coroutineContext[Job])
        val owner = CoroutineScope(coroutineContext + job)
        val first = account.projectedEntity(Container, "c1", ReadFetch.NEVER, scope = owner)
        try {
            val revision = first.projection.first { it.rows.firstOrNull()?.title == "warm" }.revision
            assertEquals(1uL, DBlayer.subscriptionCensus().observedQueries)
            val second = account.projectedEntity(Container, "c1", ReadFetch.NEVER, scope = this)
            try {
                val initial = second.projection.value
                val count = DBlayer.subscriptionCensus().observedQueries
                assertEquals(Triple("warm", revision, 1uL), Triple(initial.rows.firstOrNull()?.title, initial.revision, count))
                job.cancelAndJoin()
                clock.advance(1000)
                transport.enqueue("ContainerNode", """{"data":{"node":{"id":"c1","title":"next"}}}""")
                Container.node("c1", force = true)
                second.projection.first { it.rows.firstOrNull()?.title == "next" }
                DBlayer.sessionReset()
                second.projection.first { it.ended == EndCause.SessionEnded }
                val stale = account.projectedEntity(Container, "c1", scope = this)
                try {
                    val terminal = stale.projection.first { it.ended != null }
                    assertEquals(EndCause.SessionEnded, terminal.ended)
                    assertEquals(null, terminal.revision)
                    assertEquals(null, stale.value)
                } finally { stale.close() }
            } finally {
                second.close()
            }
        } finally {
            job.cancel()
            first.close()
        }
    }

    @Test
    fun nodePassesItsIdAndForceAndDecodesTheTypedRow() = bounded {
        val (transport, clock) = open()
        transport.enqueue("ContainerNode", """{"data":{"node":{"id":"c1","title":"one","shareUrl":"u","isPublic":true}}}""")
        transport.enqueue("ContainerNode", """{"data":{"node":{"id":"c1","title":"two","shareUrl":"v","isPublic":false}}}""")

        val first = Container.node("c1")
        assertEquals(Triple("one", "u", true), Triple(first?.title, first?.shareUrl, first?.isPublic))
        assertEquals("""{"id":"c1"}""", transport.callsOf("ContainerNode").first().variablesJson)
        clock.advance(1000)
        val rereads = Container.node("c1", force = true)
        assertEquals("two", rereads?.title)
        assertEquals(2, transport.callsOf("ContainerNode").size)
    }

    @Test
    fun theVariableNameOfANodeReadFollowsTheDeclaration() = bounded {
        val (transport, _) = open()
        transport.enqueue("MomentTranscodeStatus", """{"data":{"node":{"id":"mo1","uuid":"u","createdAt":"2026-10-01T00:00:00.000Z","media":{"kind":"VIDEO"}}}}""")
        assertEquals("mo1", Moment.transcodeStatus("mo1")?.id)
        assertEquals("""{"momentId":"mo1"}""", transport.callsOf("MomentTranscodeStatus").first().variablesJson)
    }

    @Test
    fun nodesPassesIdsAndDecodesTypedRows() = bounded {
        val (transport, _) = open()
        transport.enqueue("ContainersByIds", """{"data":{"nodes":[{"id":"c2","title":"b"},{"id":"c1","title":"a"}]}}""")
        assertEquals(mapOf("c2" to "b", "c1" to "a"), Container.nodes(listOf("c2", "c1")).associate { it.id to it.title })
        assertEquals(1, transport.callsOf("ContainersByIds").size)
        assertEquals("""{"ids":["c1","c2"]}""", transport.callsOf("ContainersByIds").first().variablesJson)
    }

}
