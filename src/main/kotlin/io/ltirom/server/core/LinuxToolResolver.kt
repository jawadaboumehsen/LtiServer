package io.ltirom.server.core

import io.ltirom.server.domain.ports.ToolResolverPort
import java.io.File

/**
 * Resolves Linux tool binaries under the managed pinned directory, standard system paths,
 * and `PATH` (filtering Windows WSL interop mounts to avoid cross-9P lookup overhead).
 */
public class LinuxToolResolver(
    private val toolsBinDir: File = File(System.getProperty("user.home"), "LtiRomTools/bin"),
    private val fallbackDirs: List<File> = listOf(
        File(System.getProperty("user.home"), ".local/bin"),
        File(System.getProperty("user.home"), "Android/Sdk/platform-tools"),
        File("/opt/ltirom/bin"),
        File("/usr/local/bin"),
        File("/usr/bin"),
        File("/usr/sbin"),
        File("/sbin"),
        File("/home/linuxbrew/.linuxbrew/bin")
    ),
    searchPath: String = System.getenv("PATH").orEmpty(),
) : ToolResolverPort {
    public val knownTools: Set<String> = setOf(
        "aapt2", "adb", "apktool", "append2simg", "avbtool", "dump.erofs", "e2fsdroid",
        "erofsfuse", "ext2simg", "fastboot", "fec", "fsck.erofs", "gh", "img2sdat",
        "img2simg", "lpadd", "lpdump", "lpflash", "lpmake", "lpunpack", "make_f2fs",
        "mkbootfs", "mkbootimg", "mkdtboimg", "mke2fs", "mkf2fsuserimg", "mkfs.erofs",
        "mkuserimg_mke2fs", "payload-dumper-go", "repack_bootimg", "signapk", "simg2img",
        "sload_f2fs", "unpack_bootimg", "zipalign"
    )

    /**
     * PATH without WSL's Windows interop entries (`/mnt/c/...`, appended from the Windows PATH): every
     * lookup there crosses the 9P bridge (dozens of folders, ~1 s per health check for 35 tools), and no
     * Linux tool lives there.
     */
    private val pathDirs: List<File> = searchPath.split(':')
        .filter { it.isNotBlank() && !isWindowsInteropDir(it) }
        .map(::File)

    private fun isUsableToolFile(file: File): Boolean {
        if (!file.isFile) return false
        if (file.name.endsWith(".jar") || file.name.endsWith(".py")) {
            return file.canRead()
        }
        return file.canExecute()
    }

    override fun resolve(toolName: String): File? {
        // A full path names the file itself. File(dir, "/abs") appends instead of replacing, so without this
        // every probe of a binary by its path came back "not found" while the binary ran fine.
        File(toolName).takeIf { it.isAbsolute }?.let { return it.takeIf { f -> isUsableToolFile(f) } }
        val direct = File(toolsBinDir, toolName)
        if (isUsableToolFile(direct)) return direct

        for (dir in fallbackDirs) {
            val f = File(dir, toolName)
            if (isUsableToolFile(f)) return f
        }

        for (dir in pathDirs) {
            val f = File(dir, toolName)
            if (isUsableToolFile(f)) return f
        }

        return null
    }

    override fun listAvailableTools(): Map<String, Boolean> {
        return knownTools.associateWith { resolve(it) != null }
    }

    override fun resolveSource(toolName: String): String? {
        val direct = File(toolsBinDir, toolName)
        if (direct.isFile && direct.canExecute()) return "PINNED"
        if (resolve(toolName) != null) return "SYSTEM_PATH"
        return null
    }

    public companion object {
        private val WINDOWS_DRIVE_MOUNT = Regex("^/mnt/[A-Za-z](/.*)?$")

        public fun isWindowsInteropDir(dir: String): Boolean = WINDOWS_DRIVE_MOUNT.matches(dir)
    }
}
