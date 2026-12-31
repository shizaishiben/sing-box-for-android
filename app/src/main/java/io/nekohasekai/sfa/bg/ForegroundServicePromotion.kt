package io.nekohasekai.sfa.bg

import android.app.Service

internal object ForegroundServicePromotion {
    inline fun startOrAbort(
        promote: () -> Unit,
        onFailure: (Exception) -> Unit,
        stopSelf: () -> Unit,
        onSuccess: () -> Int,
    ): Int {
        try {
            promote()
        } catch (e: Exception) {
            onFailure(e)
            stopSelf()
            return Service.START_NOT_STICKY
        }
        return onSuccess()
    }
}
