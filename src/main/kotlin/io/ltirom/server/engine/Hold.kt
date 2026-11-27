package io.ltirom.server.engine

import kotlinx.serialization.Serializable

@Serializable
sealed interface Hold {
    val label: String

    @Serializable
    data object Shutdown : Hold {
        override val label: String get() = "SHUTDOWN"
        override fun toString(): String = label
    }

    @Serializable
    data object ClientLifecycle : Hold {
        override val label: String get() = "CLIENT_LIFECYCLE"
        override fun toString(): String = label
    }

}
