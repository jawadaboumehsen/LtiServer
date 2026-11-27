package io.ltirom.server.infra

import io.ktor.server.application.ApplicationCall
import io.ktor.server.request.header
import io.ktor.util.AttributeKey
import java.util.UUID

val TraceIdKey: AttributeKey<String> = AttributeKey("LtiRomTraceId")

object TraceHeaders {
    const val TRACE_ID: String = "X-Trace-Id"
    const val SPAN_ID: String = "X-Span-Id"
}

/**
 * Extracts or generates distributed trace identifiers for incoming requests.
 */
fun ApplicationCall.resolveTraceId(): String {
    val fromAttr = attributes.getOrNull(TraceIdKey)
    if (fromAttr != null) return fromAttr

    val fromHeader = request.header(TraceHeaders.TRACE_ID)
    val fromQuery = request.queryParameters["traceId"]
    val traceId = fromHeader ?: fromQuery ?: UUID.randomUUID().toString().replace("-", "")

    attributes.put(TraceIdKey, traceId)
    response.headers.append(TraceHeaders.TRACE_ID, traceId)
    return traceId
}
