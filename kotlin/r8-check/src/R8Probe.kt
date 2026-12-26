package com.noma4i.dblayer

import java.io.File
import java.nio.file.Files
import kotlinx.coroutines.runBlocking

fun main() = runBlocking {
    val schema = """{"models":[{"key":"Item","storage":"local","fields":[{"name":"id","kind":{"type":"scalar","kind":"id"}},{"name":"title","kind":{"type":"scalar","kind":"str"}}]}]}"""
    val directory = Files.createTempDirectory("dblayer-r8-").toFile()
    try {
        val config = Config(File(directory, "probe.db").path)
        OpenDatabase().open(config, schema, OpenOptions(emptyList()), OpenPorts(null, null, null, null), null).use { db ->
            try {
                val epoch = db.sessionEpoch()
                val created = checkNotNull(db.create(epoch, "Item", """{"title":"kept"}""", "{}").optimisticValue)
                check(created.id.isNotEmpty())
                check(created.sync.state == WireSyncState.SYNCED)
                check(created.cells.contains(Cell.Text("kept")))
                val stream = db.subscribeValues(epoch, ReadRequest.List(QuerySpec("Item", null, "{}", emptyList(), emptyList(), null, null, false)))
                val claim = (stream.claimReader() as ReadClaim.Claimed).reader
                val snapshot = checkNotNull(stream.pull(claim)) { "the stream ended before its first snapshot" }
                check(snapshot is ReadValue.Snapshot) { "the first value of the stream is not a snapshot: $snapshot" }
                check(snapshot.rows.single().cells == created.cells)
                check(db.peekRow(epoch, "Item", created.id)?.cells == created.cells)
                stream.cancel()
                try {
                    db.readRow(epoch, "Missing", "x")
                    error("Missing model must fail")
                } catch (_: DbException) {
                }
            } finally {
                db.closeDatabase()
            }
        }
    } finally {
        check(directory.deleteRecursively()) { "the probe left its temporary database in $directory" }
    }
    check(graphqlExtensions("{\"data\":{}}") == null)
    println("R8 native calls, structures, continuation callback, record, enum and error: passed")
}
