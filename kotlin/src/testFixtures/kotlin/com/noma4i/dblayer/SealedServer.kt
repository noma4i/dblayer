package com.noma4i.dblayer

import kotlinx.serialization.json.Json
import kotlinx.serialization.json.JsonNull
import kotlinx.serialization.json.JsonObject
import kotlinx.serialization.json.buildJsonArray
import kotlinx.serialization.json.buildJsonObject
import kotlinx.serialization.json.jsonObject
import kotlinx.serialization.json.jsonPrimitive
import kotlinx.serialization.json.put
import java.security.KeyFactory
import java.security.PrivateKey
import java.security.spec.MGF1ParameterSpec
import java.security.spec.PKCS8EncodedKeySpec
import java.util.Base64
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.atomic.AtomicBoolean
import javax.crypto.Cipher
import javax.crypto.spec.GCMParameterSpec
import javax.crypto.spec.OAEPParameterSpec
import javax.crypto.spec.PSource
import javax.crypto.spec.SecretKeySpec

class RequestPurpose(val value: NetworkPurpose) : kotlin.coroutines.AbstractCoroutineContextElement(Key) {
    companion object Key : kotlin.coroutines.CoroutineContext.Key<RequestPurpose>
}

/** An encrypted server that opens every sealed request with the fixture key and seals the answer, so tests run the real encrypted session path and fake only the HTTP exchange. */
class SealedServer(private val contract: ServerContract = ServerContract(), private val answer: suspend (path: String, body: JsonObject) -> JsonObject?) : ScriptedHttp {
    companion object {
        const val SERVER_KEY = "MIIBojANBgkqhkiG9w0BAQEFAAOCAY8AMIIBigKCAYEAtzb67l/cXul2uArFqeZXsMf4tImrLcaHb3uiVNp8mjjJrFK/zwUEEazm3pmriAbj1nBzSxQLuq3jNUeFHXoQxjwWmTdv+PoAypz4ZII6Dz6rknk290/ddmimc1Z4Mx0AkT4ffAA9WHiDtLPF6tKZWNsWF/SpJps9PWrIKNOKY78ZfCgfegrWfKwoNYExyZ0IuUUgG0lsRjEEE/U59GpbNBqdKtw7KaIGK47QRk6HWOkCQtyqqjsseOJLwdI0k6jDNmcH6DulPNmar9AbwsmpngD55P8y4JdH49Eq3Nr040gmg0Y1p1FZm5PbKeC4WgZZdmg1bxjKAa+MYP0fROi4dFz05/81fqFb6DWaXencb0p/Iz+IUfQiI/0EYNv1SfdTUHzGyHFAmQHeCUIKLSkNNg3uF/jqKthFecCnWEfTUWRWFsN/8/Nb65a1UI/L1hP/qd+T6xKfchqVBEf767yeHdgsy3GeuqTsgXUPkuA1DO9HPP1xWqa6orUNWkimSwxDAgMBAAE="
        private const val PRIVATE_KEY_BODY = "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"
        const val SERVER_PIN = "fab4f816eb33917161942684230405ae47ad4df5b456bd973085599b1364342a"
    }

    private val privateKey: PrivateKey
    val requests = CopyOnWriteArrayList<Pair<String, JsonObject>>()
    val routes = CopyOnWriteArrayList<Pair<String?, NetworkPurpose>>()
    private val refusing = AtomicBoolean(false)
    private val holding = java.util.concurrent.atomic.AtomicReference<String?>(null)
    private val parked = CopyOnWriteArrayList<kotlinx.coroutines.CompletableDeferred<Unit>>()
    private val arrivals = kotlinx.coroutines.channels.Channel<Unit>(kotlinx.coroutines.channels.Channel.UNLIMITED)
    private val drops = kotlinx.coroutines.channels.Channel<Unit>(kotlinx.coroutines.channels.Channel.UNLIMITED)
    private val heldStored = java.util.concurrent.atomic.AtomicReference<String?>(null)
    private val storedArrivals = kotlinx.coroutines.channels.Channel<Unit>(kotlinx.coroutines.channels.Channel.UNLIMITED)
    private val storedRelease = kotlinx.coroutines.CompletableDeferred<Unit>()

    fun holdStored(operation: String) { heldStored.set(operation) }
    suspend fun storedRequest() { storedArrivals.receive() }
    fun releaseStored() { storedRelease.complete(Unit) }

    val effects = CopyOnWriteArrayList<JsonObject>()

    init {
        val pkcs1 = Base64.getDecoder().decode(PRIVATE_KEY_BODY)
        val inner = pkcs1.size + 22
        val pkcs8 = byteArrayOf(0x30, 0x82.toByte(), (inner shr 8).toByte(), inner.toByte(), 0x02, 0x01, 0x00, 0x30, 0x0d, 0x06, 0x09, 0x2a, 0x86.toByte(), 0x48, 0x86.toByte(), 0xf7.toByte(), 0x0d, 0x01, 0x01, 0x01, 0x05, 0x00, 0x04, 0x82.toByte(), (pkcs1.size shr 8).toByte(), pkcs1.size.toByte()) + pkcs1
        privateKey = KeyFactory.getInstance("RSA").generatePrivate(PKCS8EncodedKeySpec(pkcs8))
    }

    fun registerDocuments(operations: String) {
        val entries = Json.parseToJsonElement(operations) as kotlinx.serialization.json.JsonArray
        for (entry in entries) {
            val document = entry.jsonObject["document"]?.jsonPrimitive?.content ?: continue
            contract.registerDocument(document)
        }
    }

    fun pathRequests(path: String): Int = requests.count { it.first == path }

    fun operationRequests(operation: String): Int = requests.count { it.second["operationName"]?.jsonPrimitive?.content == operation }

    /** While true every request is recorded and refused with HTTP 500, so a test that forbids background reads finds them in `requests`. */
    fun refuseEverything(refusing: Boolean) = this.refusing.set(refusing)

    /** While set, a request for this operation reaches the server and waits there, so a test ends a call while its request is in flight. `null` lets every waiting request answer. */
    fun hold(operation: String?) {
        holding.set(operation)
        if (operation == null) {
            parked.forEach { it.complete(Unit) }
            parked.clear()
            TestPulse.pulse()
        }
    }

    /** How many requests wait in the hold. */
    val parkedCount: Int get() = parked.size

    suspend fun heldRequest() { arrivals.receive() }
    suspend fun heldDropped() { drops.receive() }

    private fun wireExtensions(extensions: GraphqlExtensions?): JsonObject = buildJsonObject {
        extensions?.fields?.forEach { (key, text) -> put(key, Json.parseToJsonElement(text)) }
        extensions?.code?.let { put("code", it) }
        extensions?.transactionDisposition?.let { put("transactionDisposition", transactionDispositionText(it)) }
    }

    override suspend fun post(path: String, body: String, purpose: NetworkPurpose): EncryptedReply {
        val request = open(body)
        if (path == "/api/bootstrap") return EncryptedReply(200u, sealBootstrap(request))
        val sent = request.getValue("body").jsonObject
        requests.add(path to sent)
        TestPulse.pulse()
        routes.add(sent["operationName"]?.jsonPrimitive?.content to purpose)
        if (refusing.get()) return EncryptedReply(500u, "")
        val wire = request.toString()
        if (path.startsWith("/api/auth/") && request["sequence"]?.jsonPrimitive?.content == "1") contract.setLast(0)
        val scope = request["credential"]?.jsonPrimitive?.content ?: ""
        when (val admitted = contract.admit(scope, wire)) {
            is ContractAdmission.Stored -> {
                if (heldStored.get() == sent["operationName"]?.jsonPrimitive?.content) {
                    storedArrivals.trySend(Unit)
                    storedRelease.await()
                }
                val stored = Json.parseToJsonElement(admitted.token).jsonObject
                return EncryptedReply(200u, seal(request, stored, spending = !isUnknownReceipt(stored)))
            }
            is ContractAdmission.TwoBodies -> throw DbException.Invalid("request ID reused with different content")
            is ContractAdmission.Refused -> return EncryptedReply(200u, seal(request, Json.parseToJsonElement(admitted.body).jsonObject, spending = false))
            is ContractAdmission.Fresh -> Unit
        }
        val hash = sent["extensions"]?.jsonObject?.get("persistedQuery")?.jsonObject?.get("sha256Hash")?.jsonPrimitive?.content
        val document = hash?.let { contract.document(it) ?: throw DbException.Invalid("document was not declared: $it") }
        if (document != null && sent["query"]?.jsonPrimitive?.content?.let { it != document } == true) throw DbException.Invalid("document does not match its hash")
        val resolved = if (document == null) sent else JsonObject(sent + ("query" to kotlinx.serialization.json.JsonPrimitive(document)))
        val reply = try { kotlinx.coroutines.withContext(RequestPurpose(purpose)) { answer(path, resolved) } ?: throw DbException.Invalid("no response scripted for $path") } catch (failure: DbException) {
            when (failure) {
                is DbException.Http -> return EncryptedReply(failure.status, "")
                is DbException.Session -> buildJsonObject { put("error", failure.code.name) }
                is DbException.Unconfirmed -> {
                    val sequence = request["sequence"]?.jsonPrimitive?.takeIf { it !is JsonNull && !it.isString }
                    if (sent["receipt"] !is JsonObject || sequence == null) throw failure
                    buildJsonObject {
                        put("error", "SEQUENCE_CONFLICT")
                        put("serverSequence", sequence)
                        put("receipt", "unknown")
                    }
                }
                is DbException.CompletedWithoutData -> {
                    val sequence = request["sequence"]?.jsonPrimitive?.takeIf { it !is JsonNull && !it.isString }
                    val repeat = (sent["receipt"] as? JsonObject)?.get("repeat") as? kotlinx.serialization.json.JsonPrimitive
                    if (repeat == null || repeat.isString || repeat.content != "true" || sequence == null) throw failure
                    buildJsonObject {
                        put("receipt", "done")
                        put("receiptIds", buildJsonArray { failure.receiptIds.forEach { add(kotlinx.serialization.json.JsonPrimitive(it)) } })
                        put("serverSequence", sequence)
                    }
                }
                is DbException.Graphql -> buildJsonObject {
                    put("errors", buildJsonArray {
                        failure.messages.forEach { message ->
                            add(buildJsonObject {
                                put("message", message)
                                put("extensions", wireExtensions(failure.extensions))
                            })
                        }
                    })
                }
                else -> throw failure
            }
        }
        contract.settle(scope, wire, reply.toString())
        effects.add(sent)
        TestPulse.pulse()
        val operation = sent["operationName"]?.jsonPrimitive?.content
        if (operation != null && holding.get() == operation) {
            val gate = kotlinx.coroutines.CompletableDeferred<Unit>()
            parked.add(gate)
            arrivals.trySend(Unit)
            TestPulse.pulse()
            if (holding.get() != operation) gate.complete(Unit)
            try { gate.await() } catch (cancelled: kotlinx.coroutines.CancellationException) {
                drops.trySend(Unit)
                throw cancelled
            } finally { parked.remove(gate) }
        }
        val sealed = seal(request, reply, spending = !isUnknownReceipt(reply))
        return EncryptedReply(200u, sealed)
    }

    /** A write the server cannot confirm answers with the conflict at its own number and no sequence of its own. */
    private fun isUnknownReceipt(body: JsonObject): Boolean = body["error"]?.jsonPrimitive?.content == "SEQUENCE_CONFLICT" && body["receipt"]?.jsonPrimitive?.content == "unknown"

    /** The answer to a config request, bound to the request by the digest of its signed fields. */
    private fun sealBootstrap(request: JsonObject): String {
        val signed = JsonObject(request.filterKeys { it != "issuedAt" }.toSortedMap()).toString()
        val digest = java.security.MessageDigest.getInstance("SHA-256").digest(signed.toByteArray()).joinToString("") { "%02x".format(it) }
        val answer = buildJsonObject {
            put("requestId", request.getValue("requestId"))
            put("requestDigest", digest)
            put("sequence", JsonNull)
            put("body", buildJsonObject {
                put("configVersion", 1)
                put("protocolVersion", 1)
                put("minAppVersion", "1.0")
                put("updateRequired", false)
                put("countryDisabled", false)
                put("trackingPromptEnabled", false)
                put("countries", buildJsonArray {})
                put("flags", buildJsonObject {})
                put("epoch", "stand")
                put("writeReceipts", 1)
            })
        }
        return sealAnswer(request, answer)
    }

    fun open(token: String): JsonObject {
        val parts = token.split(".")
        val oaep = Cipher.getInstance("RSA/ECB/OAEPPadding")
        oaep.init(Cipher.DECRYPT_MODE, privateKey, OAEPParameterSpec("SHA-1", "MGF1", MGF1ParameterSpec.SHA1, PSource.PSpecified.DEFAULT))
        val cek = oaep.doFinal(decode(parts[1]))
        val gcm = Cipher.getInstance("AES/GCM/NoPadding")
        gcm.init(Cipher.DECRYPT_MODE, SecretKeySpec(cek, "AES"), GCMParameterSpec(128, decode(parts[2])))
        gcm.updateAAD(parts[0].toByteArray())
        val plain = gcm.doFinal(decode(parts[3]) + decode(parts[4]))
        return Json.parseToJsonElement(String(plain)).jsonObject
    }

    fun seal(request: JsonObject, body: JsonObject, spending: Boolean = true): String {
        return sealAnswer(request, buildJsonObject {
            put("requestId", request.getValue("requestId"))
            put("sequence", if (spending) request["sequence"] ?: JsonNull else JsonNull)
            put("body", body)
        })
    }

    private fun sealAnswer(request: JsonObject, answer: JsonObject): String {
        val header = encode("""{"alg":"dir","enc":"A256GCM"}""".toByteArray())
        val plain = answer.toString().toByteArray()
        val iv = ByteArray(12) { 7 }
        val gcm = Cipher.getInstance("AES/GCM/NoPadding")
        gcm.init(Cipher.ENCRYPT_MODE, SecretKeySpec(decode(request.getValue("responseKey").jsonPrimitive.content), "AES"), GCMParameterSpec(128, iv))
        gcm.updateAAD(header.toByteArray())
        val sealed = gcm.doFinal(plain)
        val text = sealed.copyOfRange(0, sealed.size - 16)
        val tag = sealed.copyOfRange(sealed.size - 16, sealed.size)
        return "$header..${encode(iv)}.${encode(text)}.${encode(tag)}"
    }

    private fun decode(text: String): ByteArray = Base64.getUrlDecoder().decode(text)

    private fun encode(bytes: ByteArray): String = Base64.getUrlEncoder().withoutPadding().encodeToString(bytes)
}
