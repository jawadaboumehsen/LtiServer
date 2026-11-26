package io.ltirom.server.core

/** Captured output of one stream: bounded in memory, readable at any moment, honest about what was cut. */
internal class BoundedCapture(private val maxChars: Int) {
    private val buffer = StringBuilder()
    private var truncated = false

    @Synchronized
    fun add(line: String) {
        if (truncated) return
        val room = maxChars - buffer.length
        if (line.length + 1 <= room) {
            buffer.append(line).append('\n')
        } else {
            if (room > 0) buffer.append(line, 0, minOf(room, line.length))
            truncated = true
        }
    }

    @Synchronized
    fun text(drainedFully: Boolean = true): String = buffer.toString().trimEnd() +
        (if (truncated) "\n[output truncated at $maxChars characters]" else "") +
        (if (!drainedFully) "\n[output still being read when the command ended; the end may be missing]" else "")
}

internal const val MAX_CAPTURE_CHARS = 10 * 1024 * 1024
internal const val MAX_LINE_CHARS = 1024 * 1024

/**
 * Lines as [java.io.BufferedReader.readLine] sees them (\n, \r and \r\n end one), except that a line longer
 * than [maxLine] is handed over in pieces: a process printing gigabytes without a newline can no longer
 * allocate them all before anything checks a limit. Inline, so [action] may suspend.
 */
internal inline fun java.io.Reader.forEachBoundedLine(maxLine: Int = MAX_LINE_CHARS, action: (String) -> Unit) {
    val line = StringBuilder()
    val chunk = CharArray(8192)
    var afterCarriageReturn = false
    while (true) {
        val count = read(chunk)
        if (count < 0) break
        for (i in 0 until count) {
            val c = chunk[i]
            var emit = false
            when (c) {
                '\r' -> { emit = true; afterCarriageReturn = true }
                '\n' -> { emit = !afterCarriageReturn; afterCarriageReturn = false }
                else -> { afterCarriageReturn = false; line.append(c); emit = line.length >= maxLine }
            }
            if (emit) {
                action(line.toString())
                line.setLength(0)
            }
        }
    }
    if (line.isNotEmpty()) action(line.toString())
}

/**
 * Reads a process's output until the process has exited and everything it wrote is drained - not until the pipe
 * reaches end-of-file. A child the command left running on purpose inherits the pipe and keeps it open for as long
 * as it lives; waiting for end-of-file then made a finished command (and its run) wait for that child.
 */
internal class PollingInputStream(
    private val source: java.io.InputStream,
    private val processAlive: () -> Boolean,
) : java.io.InputStream() {
    override fun read(): Int {
        val one = ByteArray(1)
        return if (read(one, 0, 1) < 0) -1 else one[0].toInt() and BYTE_MASK
    }

    override fun read(buffer: ByteArray, offset: Int, length: Int): Int {
        if (length == 0) return 0
        while (true) {
            val available = source.available()
            if (available > 0) return source.read(buffer, offset, minOf(length, available))
            // Exited and nothing left to read (checked again after the exit, so a last write is not missed).
            if (!processAlive() && source.available() == 0) return -1
            Thread.sleep(POLL_INTERVAL_MS)
        }
    }

    override fun available(): Int = source.available()

    override fun close() = source.close()

    private companion object {
        const val POLL_INTERVAL_MS = 10L
        const val BYTE_MASK = 0xFF
    }
}
