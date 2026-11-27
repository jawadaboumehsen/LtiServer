package io.ltirom.server.core

import io.ltirom.server.domain.ports.ProcessCancellationPort
import io.ltirom.server.domain.ports.ProcessExecutionPort
import io.ltirom.server.domain.ports.ProcessExecutionResult
import io.ltirom.server.domain.ports.ProcessOutputChunk
import io.ltirom.server.domain.ports.ToolResolverPort
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.TimeoutCancellationException
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.channelFlow
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import java.io.File
import java.io.InputStreamReader
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit
import kotlin.coroutines.coroutineContext
import kotlin.system.measureTimeMillis
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

/**
 * Executes, supervises, streams, and reliably cancels Linux child processes and their
 * process trees/descendants.
 */
class LinuxProcessRunner(
    private val resolver: ToolResolverPort,
    private val limits: io.ltirom.server.domain.model.ProcessResourceLimits = io.ltirom.server.domain.model.ProcessResourceLimits()
) : ProcessExecutionPort, ProcessCancellationPort {

    private val activeProcesses = ConcurrentHashMap<String, Process>()
    // Shared with cancellation so children observed before their parent exits remain accountable.
    private val trackedDescendants = ConcurrentHashMap<Process, MutableSet<ProcessHandle>>()
    private val closer = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val processSurvivors = ConcurrentHashMap<String, List<Survivor>>()
    private val cancelledExecutionIds = ConcurrentHashMap.newKeySet<String>()

    private data class SpawnedProcess(val process: Process, val key: String)

    override suspend fun runProcess(
        toolName: String,
        arguments: List<String>,
        workingDir: File,
        environment: Map<String, String>,
        stdinText: String?,
        timeoutMs: Long,
        onOutput: ((stdoutLine: String, stderrLine: String) -> Unit)?,
        executionId: String?
    ): ProcessExecutionResult {
        val pb = buildProcess(toolName, arguments, workingDir, environment)

        var stdout = ""
        var stderr = ""
        var exitCode = -1
        val knownDescendants = ConcurrentHashMap.newKeySet<ProcessHandle>()
        var finalSurvivors: List<Long> = emptyList()

        val durationMs = measureTimeMillis {
            coroutineScope {
                val (p, key) = spawnAndRegister(pb, executionId, knownDescendants)
                val watcher = launchDescendantWatcher(p, knownDescendants)

                val stdoutCapture = BoundedCapture(MAX_CAPTURE_CHARS)
                val stderrCapture = BoundedCapture(MAX_CAPTURE_CHARS)
                val stdoutDeferred = launchStreamReader(p, p.inputStream) { line ->
                    stdoutCapture.add(line)
                    onOutput?.invoke(line, "")
                }
                val stderrDeferred = launchStreamReader(p, p.errorStream) { line ->
                    stderrCapture.add(line)
                    onOutput?.invoke("", line)
                }
                val stdinJob = feedStdin(p, stdinText)

                var timedOut = false
                try {
                    runWithOptionalTimeout(timeoutMs) {
                        while (p.isAlive) delay(20.milliseconds)
                    }
                    exitCode = p.exitValue()
                    // Whatever was read before a slow drain gave up is kept, with a note saying so.
                    val drained = withTimeoutOrNull(15.seconds) {
                        stdoutDeferred.join()
                        stderrDeferred.join()
                    } != null
                    stdout = stdoutCapture.text(drained)
                    stderr = stderrCapture.text(drained)
                } catch (_: TimeoutCancellationException) {
                    timedOut = true
                } catch (ce: CancellationException) {
                    throw ce
                } finally {
                    val wasCancelled = executionId != null && cancelledExecutionIds.contains(executionId)
                    val completedNormally = !p.isAlive && !timedOut && !wasCancelled
                    finalSurvivors = cleanupProcessSuspend(
                        process = p,
                        knownDescendants = knownDescendants,
                        watcherJob = watcher,
                        stdoutJob = stdoutDeferred,
                        stderrJob = stderrDeferred,
                        stdinJob = stdinJob,
                        killDescendants = !completedNormally,
                        toolName = toolName,
                        killStrays = exitCode != 0,
                    )
                    recordSurvivors(key, finalSurvivors)
                    if (executionId != null) cancelledExecutionIds.remove(executionId)
                    if (timedOut) throw IllegalStateException("Tool '$toolName' timed out after $timeoutMs ms")
                }
            }
        }

        return ProcessExecutionResult(
            exitCode = exitCode,
            stdout = stdout,
            stderr = stderr,
            durationMs = durationMs,
            survivors = finalSurvivors
        )
    }

    override fun runProcessFlow(
        toolName: String,
        arguments: List<String>,
        workingDir: File,
        environment: Map<String, String>,
        stdinText: String?,
        timeoutMs: Long,
        executionId: String?
    ): Flow<ProcessOutputChunk> = channelFlow {
        val pb = buildProcess(toolName, arguments, workingDir, environment)
        val knownDescendants = ConcurrentHashMap.newKeySet<ProcessHandle>()
        val (p, key) = spawnAndRegister(pb, executionId, knownDescendants)
        val startTime = System.currentTimeMillis()

        var watcher: Job? = null
        var stdinJob: Job? = null
        var stdoutJob: Job? = null
        var stderrJob: Job? = null
        var timedOut = false
        var completedExitCode: Int? = null
        var executionDurationMs: Long? = null
        // The process is registered, so everything from here on, the Started event included, is inside the cleanup:
        // a cancellation while that event is being delivered must still stop the command.
        try {
            val startedAt = p.toHandle().info().startInstant().map { it.toEpochMilli() }.orElse(null)
            send(ProcessOutputChunk.Started(p.pid(), startedAt))

            watcher = launchDescendantWatcher(p, knownDescendants)
            stdinJob = feedStdin(p, stdinText)
            stdoutJob = launchStreamReader(p, p.inputStream) { line -> send(ProcessOutputChunk.Stdout(line)) }
            stderrJob = launchStreamReader(p, p.errorStream) { line -> send(ProcessOutputChunk.Stderr(line)) }

            runWithOptionalTimeout(timeoutMs) {
                while (p.isAlive) delay(20.milliseconds)
            }
            val exitCode = p.exitValue()
            withTimeoutOrNull(15.seconds) {
                stdoutJob.join()
                stderrJob.join()
            }
            completedExitCode = exitCode
            executionDurationMs = System.currentTimeMillis() - startTime
        } catch (_: TimeoutCancellationException) {
            timedOut = true
        } catch (ce: CancellationException) {
            throw ce
        } finally {
            val wasCancelled = executionId != null && cancelledExecutionIds.contains(executionId)
            val shouldKill = timedOut || wasCancelled || completedExitCode == null
            val survivorsOnExit = cleanupProcessSuspend(
                process = p,
                knownDescendants = knownDescendants,
                watcherJob = watcher,
                stdoutJob = stdoutJob,
                stderrJob = stderrJob,
                stdinJob = stdinJob,
                killDescendants = shouldKill,
                toolName = toolName,
                killStrays = completedExitCode != 0,
            )
            recordSurvivors(key, survivorsOnExit)
            if (executionId != null) cancelledExecutionIds.remove(executionId)
            if (completedExitCode != null && executionDurationMs != null && !timedOut) {
                send(ProcessOutputChunk.Exit(completedExitCode, executionDurationMs))
            }
            if (timedOut) throw IllegalStateException("Tool '$toolName' timed out after $timeoutMs ms")
        }
    }

    private fun buildProcess(
        toolName: String,
        arguments: List<String>,
        workingDir: File,
        environment: Map<String, String>,
    ): ProcessBuilder {
        val resolved = resolver.resolve(toolName)
            ?: throw IllegalArgumentException("Tool '$toolName' not found or not executable in tools directory or PATH")

        val baseCmd = when {
            resolved.name.endsWith(".jar") -> listOf("java", "-jar", resolved.absolutePath) + arguments
            resolved.name.endsWith(".py") -> listOf("python3", resolved.absolutePath) + arguments
            else -> listOf(resolved.absolutePath) + arguments
        }
        val cmd = limits.wrapCommand(baseCmd)

        require(workingDir.isAbsolute && workingDir.isDirectory) { "working directory missing" }

        return ProcessBuilder(cmd).apply {
            directory(workingDir)
            environment().putAll(environment)
        }
    }

    private suspend fun spawnAndRegister(
        pb: ProcessBuilder,
        executionId: String?,
        knownDescendants: MutableSet<ProcessHandle>,
    ): SpawnedProcess {
        if (executionId != null && executionId in cancelledExecutionIds) {
            cancelledExecutionIds.remove(executionId)
            throw CancellationException("Execution '$executionId' was cancelled before process creation")
        }

        var spawnedProcess: Process? = null
        var regKey: String? = null
        val (p, key) = try {
            withContext(NonCancellable + Dispatchers.IO) {
                val proc = pb.start()
                spawnedProcess = proc
                val registeredKey = executionId ?: "exec-${proc.pid()}"
                regKey = registeredKey
                trackedDescendants[proc] = knownDescendants
                activeProcesses[registeredKey] = proc
                proc to registeredKey
            }
        } catch (ce: CancellationException) {
            spawnedProcess?.let { proc ->
                val survivors = cleanupProcessSuspend(proc, knownDescendants)
                regKey?.let { key -> recordSurvivors(key, survivors) }
            }
            throw ce
        }
        if ((executionId != null && executionId in cancelledExecutionIds) || !coroutineContext.isActive) {
            val survivors = cleanupProcessSuspend(p, knownDescendants)
            recordSurvivors(key, survivors)
            if (executionId != null) cancelledExecutionIds.remove(executionId)
            throw CancellationException("Execution '$executionId' was cancelled during process spawn")
        }
        return SpawnedProcess(p, key)
    }

    private fun CoroutineScope.launchDescendantWatcher(
        p: Process,
        knownDescendants: MutableSet<ProcessHandle>,
    ): Job = launch(Dispatchers.IO) {
        while (p.isAlive) {
            p.descendants().forEach(knownDescendants::add)
            delay(50.milliseconds)
        }
    }

    private fun CoroutineScope.launchStreamReader(
        p: Process,
        stream: java.io.InputStream,
        onLine: suspend (String) -> Unit,
    ): Job = launch(Dispatchers.IO) {
        runCatching {
            InputStreamReader(PollingInputStream(stream) { p.isAlive }, Charsets.UTF_8).forEachBoundedLine { line ->
                onLine(line)
            }
        }
    }

    private fun recordSurvivors(key: String, survivors: List<Long>) {
        if (survivors.isEmpty()) {
            activeProcesses.remove(key)
            processSurvivors.remove(key)
        } else {
            processSurvivors[key] = survivors.map(::survivorOf)
        }
    }

    /**
     * Blocking compatibility boundary: at most 3 seconds of terminal observation, including
     * a 500 ms graceful phase, then forcible escalation. Dispatch alone is never success.
     * Unknown IDs are not remembered: a failed cancellation must not poison a future execution.
     */
    override fun cancelProcess(executionId: String, signal: String): Boolean {
        val p = activeProcesses[executionId]
        val descendants = p?.let { trackedDescendants[it] } ?: ConcurrentHashMap.newKeySet<ProcessHandle>()
        for (survivor in processSurvivors[executionId].orEmpty()) {
            survivor.handle()?.let(descendants::add)
        }
        if (p == null && descendants.isEmpty()) {
            return false
        }

        val sig = signal.removePrefix("SIG")
        if (!sig.matches(Regex("[A-Z]+|[0-9]+"))) return false
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3)
        return try {
            p?.let { proc ->
                runCatching {
                    proc.descendants().use { it.forEach(descendants::add) }
                }
            }
            cancelledExecutionIds.add(executionId)
            // A command that has just exited may have left children the run's own cleanup has not recorded yet; they
            // are still in its session, so they are found here rather than reported gone.
            p?.let { proc -> runCatching { addGroupMembers(proc.pid(), descendants) } }
            val targets = descendants.filter { it.isAlive } + (if (p?.isAlive == true) listOf(p.toHandle()) else emptyList())
            if (targets.isEmpty()) {
                activeProcesses.remove(executionId)
                if (p != null) trackedDescendants.remove(p)
                processSurvivors.remove(executionId)
                return true
            }
            val rootPid = runCatching { p?.pid() }.getOrNull()
            if (rootPid != null) {
                sendGroupSignal(sig, rootPid, waitMs = 200L)
            }
            when (sig) {
                "TERM", "15" -> targets.forEach { if (it.isAlive) it.destroy() }
                "KILL", "9" -> targets.forEach { if (it.isAlive) it.destroyForcibly() }
                else -> {
                    val dispatcher = ProcessBuilder(
                        listOf("kill", "-$sig", "--") + targets.map { it.pid().toString() }
                    ).start()
                    if (!dispatcher.waitFor(500, TimeUnit.MILLISECONDS)) {
                        dispatcher.destroyForcibly()
                        return false
                    }
                    if (dispatcher.exitValue() != 0) return false
                }
            }
            val gracefulDeadline = minOf(deadline, System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(500))
            var terminated = false
            while (!terminated) {
                // Discover new children until the original exits; retain handles after reparenting.
                p?.let { proc ->
                    runCatching {
                        proc.descendants().use { it.forEach(descendants::add) }
                    }
                }
                descendants.toList().forEach { child ->
                    runCatching {
                        if (child.isAlive) {
                            child.descendants().use { it.forEach(descendants::add) }
                        }
                    }
                }
                val living = descendants.filter { it.isAlive }
                if ((p == null || !p.isAlive) && living.isEmpty()) {
                    activeProcesses.remove(executionId)
                    if (p != null) trackedDescendants.remove(p)
                    processSurvivors.remove(executionId)
                    terminated = true
                } else {
                    val now = System.nanoTime()
                    if (now >= deadline) {
                        val remaining = living.map { it.pid() } + (if (p?.isAlive == true) listOf(p.pid()) else emptyList())
                        if (remaining.isNotEmpty()) {
                            processSurvivors[executionId] = remaining.map(::survivorOf)
                        } else {
                            processSurvivors.remove(executionId)
                        }
                        break
                    }
                    if (now >= gracefulDeadline) {
                        living.forEach { it.destroyForcibly() }
                        if (p?.isAlive == true) p.destroyForcibly()
                        if (rootPid != null) {
                            sendGroupSignal("KILL", rootPid, waitMs = 200L)
                        }
                    }
                    Thread.sleep(20)
                }
            }
            terminated
        } catch (_: InterruptedException) {
            Thread.currentThread().interrupt()
            false
        } catch (_: Exception) {
            // Failed discovery, signaling or liveness observation cannot prove termination.
            false
        }
    }

    /**
     * Gives the child its input and then end-of-file. A command that reads stdin to EOF (`cat`, `sort`, a
     * script piping from it) used to wait forever when there was no input, because the pipe was never closed.
     */
    private fun CoroutineScope.feedStdin(process: Process, stdinText: String?): Job? {
        if (stdinText.isNullOrEmpty()) {
            runCatching { process.outputStream.close() }
            return null
        }
        return launch(Dispatchers.IO) {
            runCatching { process.outputStream.bufferedWriter().use { it.write(stdinText) } }
        }
    }

    override fun getSurvivors(executionId: String): List<Long> {
        val recorded = processSurvivors[executionId] ?: return emptyList()
        val living = recorded.filter { it.handle()?.isAlive == true }
        if (living.isEmpty()) {
            processSurvivors.remove(executionId)
            activeProcesses.remove(executionId)?.let { trackedDescendants.remove(it) }
        } else if (living.size != recorded.size) {
            processSurvivors[executionId] = living
        }
        return living.map { it.pid }
    }

    fun isPersistentHelper(handle: ProcessHandle, toolName: String): Boolean {
        if (toolName != "adb") return false
        val info = runCatching { handle.info() }.getOrNull() ?: return false
        val cmd = info.command().orElse("").lowercase()
        val cmdLine = info.commandLine().orElse("").lowercase()
        val args = info.arguments().orElse(emptyArray())
        val isAdb = cmd.endsWith("/adb") || cmd.endsWith("\\adb") || cmd == "adb" || cmdLine.contains("adb")
        val isServer = cmdLine.contains("server") || args.any { it.contains("server") }
        return if (cmdLine.isNotBlank() || args.isNotEmpty()) {
            isAdb && isServer
        } else {
            isAdb
        }
    }

    /**
     * Closing a pipe that another thread is blocked reading can itself block (it does on Windows, and a child that
     * kept the pipe open keeps the reader blocked). Nothing after this depends on the close having finished, so it
     * is done on its own thread rather than waited for.
     */
    private fun closeStreamsInBackground(p: Process) {
        closer.launch {
            runCatching { p.outputStream.close() }
            runCatching { p.inputStream.close() }
            runCatching { p.errorStream.close() }
        }
    }

    private fun sendGroupSignal(signal: String, pgid: Long, waitMs: Long = 500L) {
        runCatching {
            val kp = ProcessBuilder(groupKillCommand(signal, pgid)).start()
            kp.waitFor(waitMs, TimeUnit.MILLISECONDS)
            if (kp.isAlive) {
                kp.destroyForcibly()
                kp.waitFor(200, TimeUnit.MILLISECONDS)
            }
        }
    }

    private suspend fun cleanupProcessSuspend(
        process: Process?,
        knownDescendants: MutableSet<ProcessHandle>,
        watcherJob: Job? = null,
        stdoutJob: Job? = null,
        stderrJob: Job? = null,
        stdinJob: Job? = null,
        killDescendants: Boolean = true,
        toolName: String = "",
        killStrays: Boolean = false,
    ): List<Long> = withContext(NonCancellable) {
        if (!killDescendants) {
            watcherJob?.cancel()
            withTimeoutOrNull(15.seconds) {
                stdoutJob?.join()
                stderrJob?.join()
                stdinJob?.join()
            }
            process?.let(::closeStreamsInBackground)
            process?.descendants()?.use { it.forEach(knownDescendants::add) }
            runCatching { process?.pid() }.getOrNull()?.let { addGroupMembers(it, knownDescendants) }
            knownDescendants.toList().forEach { handle ->
                runCatching {
                    if (handle.isAlive) {
                        handle.descendants().use { it.forEach(knownDescendants::add) }
                    }
                }
            }
            val livingDescendants = knownDescendants.filter { it.isAlive }
            val (_, foundOrdinary) = livingDescendants.partition { handle ->
                isPersistentHelper(handle, toolName)
            }
            // A command that failed leaves no ordinary children behind (persistent helpers excepted); one that
            // succeeded may have started something on purpose, which is reported rather than killed.
            val ordinaryDescendants =
                if (killStrays && foundOrdinary.isNotEmpty()) {
                    foundOrdinary.forEach { runCatching { it.destroy() } }
                    withTimeoutOrNull(500.milliseconds) { while (foundOrdinary.any { it.isAlive }) delay(25.milliseconds) }
                    foundOrdinary.filter { it.isAlive }.forEach { runCatching { it.destroyForcibly() } }
                    withTimeoutOrNull(500.milliseconds) { while (foundOrdinary.any { it.isAlive }) delay(25.milliseconds) }
                    foundOrdinary.filter { it.isAlive }
                } else {
                    foundOrdinary
                }
            if (ordinaryDescendants.isNotEmpty()) {
                if (process != null) {
                    trackedDescendants[process] = ordinaryDescendants.toMutableSet()
                }
                return@withContext ordinaryDescendants.mapNotNull {
                    runCatching { it.pid() }.getOrNull()
                }
            }
            if (process != null) trackedDescendants.remove(process)
            return@withContext emptyList()
        }

        watcherJob?.cancel()
        stdoutJob?.cancel()
        stderrJob?.cancel()
        stdinJob?.cancel()

        process?.let(::closeStreamsInBackground)

        process?.descendants()?.forEach(knownDescendants::add)
        val pid = process?.let { runCatching { it.pid() }.getOrNull() }
        // The command may already have exited with a child still running (it is then no descendant of anything);
        // its session still names it, so cancellation and timeouts reach it too.
        pid?.let { addGroupMembers(it, knownDescendants) }

        // A group leader that is gone may still have a group: members forked after the scan above are only reachable
        // by signaling the group itself.
        if (pid != null && (process.isAlive || limits.isolatedProcessGroup)) {
            sendGroupSignal("TERM", pid)
        }
        knownDescendants.forEach { if (it.isAlive) runCatching { it.destroy() } }
        if (process?.isAlive == true) runCatching { process.destroy() }

        withTimeoutOrNull(500.milliseconds) {
            while ((process?.isAlive == true) || knownDescendants.any { it.isAlive }) delay(25.milliseconds)
        }

        if (pid != null && (process?.isAlive == true || limits.isolatedProcessGroup)) {
            sendGroupSignal("KILL", pid)
        }
        pid?.let { addGroupMembers(it, knownDescendants) }
        knownDescendants.forEach { if (it.isAlive) runCatching { it.destroyForcibly() } }
        if (process?.isAlive == true) runCatching { process.destroyForcibly() }

        withTimeoutOrNull(500.milliseconds) {
            while ((process?.isAlive == true) || knownDescendants.any { it.isAlive }) delay(25.milliseconds)
        }

        withTimeoutOrNull(500.milliseconds) {
            watcherJob?.join()
            stdoutJob?.join()
            stderrJob?.join()
            stdinJob?.join()
        }

        val survivors = mutableListOf<Long>()
        if (process?.isAlive == true) {
            runCatching { process.pid() }.getOrNull()?.let { survivors.add(it) }
        }
        knownDescendants.filter { it.isAlive }.forEach {
            runCatching { it.pid() }.getOrNull()?.let { pidVal -> survivors.add(pidVal) }
        }
        if (survivors.isEmpty() && process != null) trackedDescendants.remove(process)
        survivors
    }

    private suspend fun <T> runWithOptionalTimeout(
        timeoutMs: Long,
        block: suspend CoroutineScope.() -> T
    ): T {
        return if (timeoutMs > 0) {
            withTimeout(timeoutMs.milliseconds, block)
        } else {
            coroutineScope(block)
        }
    }
}
