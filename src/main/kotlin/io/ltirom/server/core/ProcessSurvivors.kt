package io.ltirom.server.core

import java.util.concurrent.TimeUnit

/** A leftover process, identified by pid *and* start time: a pid alone can later belong to someone else. */
internal data class Survivor(val pid: Long, val startedAtMs: Long?) {
    /** The live process this record names, or null if it is gone or the pid now belongs to another process. */
    fun handle(): ProcessHandle? = ProcessHandle.of(pid).orElse(null)?.takeIf { candidate ->
        val actual = candidate.info().startInstant().map { it.toEpochMilli() }.orElse(null)
        startedAtMs == null || actual == null || kotlin.math.abs(actual - startedAtMs) <= START_TOLERANCE_MS
    }
}

private const val START_TOLERANCE_MS = 2_000L

/**
 * Signals the process group [pgid]. The `--` is required: procps-ng 4 `kill -TERM -<pid>` fails its target yet still
 * signals unrelated processes, which took the build service and every other process of the user down with a cancel.
 */
internal fun groupKillCommand(signal: String, pgid: Long): List<String> = listOf("kill", "-$signal", "--", "-$pgid")

/** Adds the live members of the session/group led by [rootPid] (other than [rootPid] itself) to [into]. */
internal fun addGroupMembers(rootPid: Long, into: MutableSet<ProcessHandle>) {
    listOf("-s", "-g").forEach { flag ->
        runCatching {
            val pgrepProc = ProcessBuilder("pgrep", flag, rootPid.toString()).start()
            val pids = pgrepProc.inputStream.bufferedReader().readLines().mapNotNull { it.trim().toLongOrNull() }
            pgrepProc.waitFor(500, TimeUnit.MILLISECONDS)
            pids.filter { it != rootPid }.forEach { ProcessHandle.of(it).ifPresent(into::add) }
        }
    }
}

internal fun survivorOf(pid: Long): Survivor =
    Survivor(pid, ProcessHandle.of(pid).orElse(null)?.info()?.startInstant()?.map { it.toEpochMilli() }?.orElse(null))
