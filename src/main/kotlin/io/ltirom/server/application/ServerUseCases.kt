package io.ltirom.server.application

import io.ltirom.server.domain.ports.ProcessCancellationPort
import io.ltirom.server.domain.ports.ProcessExecutionPort
import io.ltirom.server.domain.ports.ProcessOutputChunk
import io.ltirom.server.domain.ports.ToolResolverPort
import io.ltirom.server.model.PathTranslationDirection
import io.ltirom.server.model.PathTranslationRequest
import io.ltirom.server.model.PathTranslationResponse
import io.ltirom.server.model.StreamEvent
import io.ltirom.server.model.ToolExecutionRequest
import io.ltirom.server.model.ToolExecutionResponse
import io.ltirom.server.model.ToolStatusInfo
import io.ltirom.server.model.WslServerInfo
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.io.File

internal fun validateToolAndWorkingDir(
    resolver: ToolResolverPort,
    request: ToolExecutionRequest,
): Result<File> {
    if (resolver.resolve(request.toolId) == null) {
        return Result.failure(IllegalArgumentException("Tool '${request.toolId}' not found or not executable"))
    }
    val workingDir = request.workingDirectory?.let(::File)
    if (workingDir == null || !workingDir.isAbsolute || !workingDir.isDirectory) {
        return Result.failure(IllegalArgumentException("working directory missing"))
    }
    return Result.success(workingDir)
}

/**
 * Application Use Case: Orchestrates the lookup and execution of a tool command.
 */
class ExecuteToolUseCase(
    private val resolver: ToolResolverPort,
    private val processRunner: ProcessExecutionPort
) {
    suspend fun execute(
        request: ToolExecutionRequest,
        executionId: String? = null
    ): ToolExecutionResponse {
        val workingDir = validateToolAndWorkingDir(resolver, request).getOrElse { error ->
            return ToolExecutionResponse(
                exitCode = -1,
                stdout = "",
                stderr = error.message.orEmpty(),
                durationMs = 0L
            )
        }

        return try {
            val result = processRunner.runProcess(
                toolName = request.toolId,
                arguments = request.arguments,
                workingDir = workingDir,
                environment = request.environment,
                stdinText = request.stdinText,
                timeoutMs = request.timeoutMs,
                executionId = executionId
            )

            ToolExecutionResponse(
                exitCode = result.exitCode,
                stdout = result.stdout,
                stderr = result.stderr,
                durationMs = result.durationMs
            )
        } catch (ce: CancellationException) {
            throw ce
        } catch (e: Exception) {
            ToolExecutionResponse(
                exitCode = -1,
                stdout = "",
                stderr = e.message ?: "Execution error",
                durationMs = 0L
            )
        }
    }
}

/**
 * Application Use Case: Orchestrates real-time streaming of process output via reactive Flow.
 */
class StreamToolUseCase(
    private val resolver: ToolResolverPort,
    private val processRunner: ProcessExecutionPort
) {
    suspend fun stream(
        request: ToolExecutionRequest,
        executionId: String? = null,
        emitEvent: suspend (StreamEvent) -> Unit
    ) {
        val workingDir = validateToolAndWorkingDir(resolver, request).getOrElse { error ->
            val msg = error.message.orEmpty()
            val summary = if (msg == "working directory missing") msg else "Tool not found"
            emitEvent(StreamEvent.OutputChunk(msg, isError = true))
            emitEvent(StreamEvent.ExecutionFinished(exitCode = -1, durationMs = 0L, summary = summary))
            return
        }

        try {
            processRunner.runProcessFlow(
                toolName = request.toolId,
                arguments = request.arguments,
                workingDir = workingDir,
                environment = request.environment,
                stdinText = request.stdinText,
                timeoutMs = request.timeoutMs,
                executionId = executionId
            ).collect { chunk ->
                when (chunk) {
                    is ProcessOutputChunk.Started -> Unit
                    is ProcessOutputChunk.Stdout -> emitEvent(StreamEvent.OutputChunk(chunk.line, isError = false))
                    is ProcessOutputChunk.Stderr -> emitEvent(StreamEvent.OutputChunk(chunk.line, isError = true))
                    is ProcessOutputChunk.Exit -> emitEvent(StreamEvent.ExecutionFinished(exitCode = chunk.exitCode, durationMs = chunk.durationMs))
                }
            }
        } catch (ce: CancellationException) {
            throw ce
        } catch (e: Exception) {
            emitEvent(StreamEvent.OutputChunk(e.message ?: "Execution failed", isError = true))
            emitEvent(StreamEvent.ExecutionFinished(exitCode = -1, durationMs = 0L, summary = e.message))
        }
    }
}

/**
 * Application Use Case: Cancels an active remote process by its execution ID.
 */
class CancelProcessUseCase(
    private val cancellationPort: ProcessCancellationPort
) {
    fun cancel(executionId: String, signal: String = "SIGTERM"): Boolean {
        return cancellationPort.cancelProcess(executionId, signal)
    }
}

/**
 * Application Use Case: Path translation via wslpath.
 */
class TranslatePathUseCase {
    suspend fun translate(request: PathTranslationRequest): PathTranslationResponse {
        val flag = if (request.direction == PathTranslationDirection.WINDOWS_TO_WSL) "-u" else "-w"
        val translated = runCatching {
            withContext(Dispatchers.IO) {
                val pb = ProcessBuilder("wslpath", flag, request.path).start()
                val out = pb.inputStream.bufferedReader().readText().trim()
                pb.waitFor()
                out
            }
        }.getOrElse { request.path }

        return PathTranslationResponse(request.path, translated)
    }
}

/**
 * Application Use Case: Gathers system health and lists available tools.
 */
class GetServerHealthUseCase(
    val resolver: ToolResolverPort,
    private val distroName: String,
    private val startTimeEpochMs: Long = System.currentTimeMillis()
) {
    fun getHealth(): WslServerInfo {
        val uptime = System.currentTimeMillis() - startTimeEpochMs
        val kernel = System.getProperty("os.version") ?: "unknown"
        val arch = System.getProperty("os.arch") ?: "unknown"
        val javaVer = System.getProperty("java.version") ?: "unknown"

        val available = resolver.listAvailableTools().filterValues { it }.keys.toList()
        val serverVersion = readServerVersion()

        return WslServerInfo(
            status = "UP",
            distro = distroName,
            kernelRelease = kernel,
            architecture = arch,
            javaVersion = javaVer,
            serverUptimeMs = uptime,
            availableTools = available,
            serverVersion = serverVersion
        )
    }

    private fun readServerVersion(): String? {
        return GetServerHealthUseCase::class.java.getResourceAsStream("/server-version.txt")
            ?.bufferedReader()
            ?.use { it.readText().trim() }
            ?.takeIf { it.isNotEmpty() }
    }

    fun listTools(): List<ToolStatusInfo> {
        return resolver.listToolStatuses()
    }

    fun refreshTools(): List<ToolStatusInfo> {
        (resolver as? io.ltirom.server.infra.DynamicToolRegistry)?.refresh()
        return listTools()
    }
}
