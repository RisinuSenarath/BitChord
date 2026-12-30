package com.music.bitchord.download

import android.content.Context
import android.net.NetworkCapabilities
import android.net.NetworkRequest
import android.net.Uri
import androidx.work.Constraints
import androidx.work.CoroutineWorker
import androidx.work.ExistingPeriodicWorkPolicy
import androidx.work.NetworkType
import androidx.work.PeriodicWorkRequestBuilder
import androidx.work.WorkManager
import androidx.work.WorkerParameters
import com.music.bitchord.data.DebugLog as Log
import com.music.bitchord.data.innertube.StreamResolver
import com.music.bitchord.data.model.Song
import com.music.bitchord.data.settings.AppSettings
import com.music.bitchord.data.stats.ListeningStats
import com.music.bitchord.data.stats.ReplayPeriod
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import org.json.JSONObject
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.job
import java.io.File
import java.io.FileOutputStream
import java.util.concurrent.TimeUnit

/** Private, replaceable copies. Never hand these files to MediaStore or the export pipeline. */
object SmartDownloads {
    private const val WORK = "smart_downloads"
    private val scope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val lock = Mutex()
    private val index = MutableStateFlow<Map<String, Song>>(emptyMap())
    val songs = index.asStateFlow()
    // Sizes are refreshed from disk on startup and updated under the transfer lock.
    private val sizes = mutableMapOf<String, Long>()
    private val usage = MutableStateFlow(0L)
    val usedBytes = usage.asStateFlow()
    private val limit get() = AppSettings.smartLimitMb.value * 1_000_000L
    private val enabled get() = AppSettings.smartDownloads.value

    private data class Schedule(val enabled: Boolean, val limitMb: Int, val wifi: Boolean, val days: Int)

    fun init(context: Context) {
        scope.launch {
            SmartDownloadControls.init(context)
            var previous: Schedule? = null
            combine(
                AppSettings.smartDownloads,
                AppSettings.smartLimitMb,
                AppSettings.smartWifiOnly,
                AppSettings.smartIntervalDays,
                ::Schedule,
            ).collect { schedule ->
                val before = previous
                previous = schedule
                if (!schedule.enabled && before == null && !directory(context).exists()) return@collect
                val manager = WorkManager.getInstance(context)
                if (!schedule.enabled) {
                    manager.cancelUniqueWork(WORK)
                    SmartDownloadControls.cancel(context)
                }
                if (before?.enabled != schedule.enabled || before.limitMb != schedule.limitMb) {
                    lock.withLock { restore(context) }
                }
                if (!schedule.enabled) return@collect

                // A cadence change alone preserves the last run as the scheduling anchor.
                val restart = before != null && (before.wifi != schedule.wifi ||
                    before.limitMb != schedule.limitMb || !before.enabled)
                enqueue(manager, schedule, restart)
            }
        }
        scope.launch {
            Downloads.saved.collect { saved ->
                if (index.value.keys.any { it in saved }) {
                    lock.withLock { index.value.keys.intersect(saved.keys).forEach { remove(context, it) } }
                }
            }
        }
    }

    internal fun restart(context: Context) {
        val schedule = Schedule(true, AppSettings.smartLimitMb.value,
            AppSettings.smartWifiOnly.value, AppSettings.smartIntervalDays.value)
        enqueue(WorkManager.getInstance(context), schedule, restart = true)
    }

    private fun enqueue(manager: WorkManager, schedule: Schedule, restart: Boolean) {
        val constraints = Constraints.Builder().setRequiresStorageNotLow(true)
        if (schedule.wifi) {
            val wifi = NetworkRequest.Builder()
                .addTransportType(NetworkCapabilities.TRANSPORT_WIFI)
                .addCapability(NetworkCapabilities.NET_CAPABILITY_INTERNET)
                .build()
            // Older Android versions use the fallback. Check the actual transport
            // in the worker too, including during a switch to mobile data.
            constraints.setRequiredNetworkRequest(wifi, NetworkType.CONNECTED)
        } else {
            constraints.setRequiredNetworkType(NetworkType.CONNECTED)
        }
        val policy = if (restart) ExistingPeriodicWorkPolicy.CANCEL_AND_REENQUEUE
            else ExistingPeriodicWorkPolicy.UPDATE
        manager.enqueueUniquePeriodicWork(
            WORK, policy,
            PeriodicWorkRequestBuilder<SmartDownloadWorker>(schedule.days.toLong(), TimeUnit.DAYS)
                .setConstraints(constraints.build()).build(),
        )
    }

    private fun directory(context: Context) = File(context.noBackupFilesDir, "smart-audio")

    // A sidecar is committed last. An interrupted transfer is never playable.
    private fun restore(context: Context) {
        val dir = directory(context)
        val files = dir.listFiles().orEmpty()
        val restored = mutableMapOf<String, Song>()
        sizes.clear()
        var remaining = if (enabled) limit else 0L
        // Do not stat every file on every sort comparison, or sort the JSON sidecars.
        val audioFiles = files.asSequence().filterNot { it.extension == "json" }
            .map { it to it.lastModified() }.sortedByDescending { it.second }
        for ((file, modified) in audioFiles) {
            val length = file.length()
            val id = file.nameWithoutExtension
            val meta = File(dir, "$id.json")
            val song = runCatching {
                require(SmartDownloadPolicy.youtubeId.matches(id) && (file.extension == "webm" || file.extension == "m4a"))
                require(id !in Downloads.saved.value && id !in restored && length in 1..remaining)
                val data = JSONObject(meta.readText())
                require(data.getLong("bytes") == length)
                Song(id, data.getString("title"), data.getString("artist"),
                    data.optString("art").ifEmpty { null }, albumName = data.optString("album").ifEmpty { null },
                    localUri = Uri.fromFile(file).toString(), localDateAddedSeconds = modified / 1000)
            }.getOrNull()
            if (song == null) file.delete() else {
                restored[id] = song
                sizes[id] = length
                remaining -= length
            }
        }
        files.filter { it.extension == "json" && it.nameWithoutExtension !in restored }.forEach { it.delete() }
        val partial = SmartPartial(context.noBackupFilesDir)
        if (!enabled || partial.audio.length() > remaining) partial.clear()
        usage.value = sizes.values.sum()
        index.value = restored
    }

    private fun audio(song: Song) = File(requireNotNull(Uri.parse(requireNotNull(song.localUri)).path))

    private fun remove(context: Context, id: String) {
        val file = audio(index.value[id] ?: return)
        if (file.exists() && !file.delete()) return
        File(directory(context), "$id.json").delete()
        sizes.remove(id)
        usage.value = sizes.values.sum()
        index.value = index.value - id
    }

    internal suspend fun refresh(context: Context, job: Job) = withContext(Dispatchers.IO) {
        if (!enabled) return@withContext
        val ranked = SmartDownloadPolicy.rankedTracks(
            ListeningStats.summary(ReplayPeriod.THIS_MONTH).songs,
            ListeningStats.summary(ReplayPeriod.ALL_TIME).songs,
        )
        val ranks = ranked.mapIndexed { i, song -> song.videoId to i }.toMap()
        val dir = directory(context)
        lock.withLock { restore(context) }
        var failures = 0
        var tooLarge = 0
        val partial = SmartPartial(context.noBackupFilesDir)
        val pending = ranked.filter {
            it.videoId !in Downloads.saved.value && it.videoId !in Downloads.active.value && it.videoId !in index.value
        }
        for ((number, song) in pending.withIndex()) {
            currentCoroutineContext().ensureActive()
            val id = song.videoId
            if (!enabled || !AppSettings.smartNetworkAllowed || failures >= 5) break
            if (id in Downloads.saved.value || id in Downloads.active.value || id in index.value) continue
            try {
                lock.withLock {
                    if (!enabled || id in index.value || id in Downloads.saved.value) return@withLock
                    val budget = limit
                    val policy = SmartDownloadPolicy(budget, sizes, ranks, id)
                    if (policy.available < 500_000L) return@withContext
                    SmartDownloadControls.progress(context, job, song, number + 1, pending.size, -1)
                    val kbps = AppSettings.downloadQuality.value.maxKbps
                    val stream = StreamResolver.resolveForDownload(id, kbps)
                    dir.mkdirs()
                    val tmp = partial.audio
                    val dest = File(dir, "$id.${stream.downloadExtension}")
                    try {
                        job.ensureActive()
                        FileOutputStream(tmp, true).use { sink ->
                            Downloader.fetch(id, stream, kbps, false, sink, onProgress = { written, total ->
                                SmartDownloadControls.progress(context, job, song, number + 1, pending.size,
                                    (written * 100 / total).toInt())
                                check(enabled && budget == limit && AppSettings.smartNetworkAllowed)
                            }, reserveBytes = { bytes ->
                                check(enabled && limit == budget && AppSettings.smartNetworkAllowed)
                                job.ensureActive()
                                val victims = policy.evictions(bytes) ?: throw NoRoom()
                                for (old in victims) {
                                    remove(context, old)
                                    check(old !in index.value)
                                }
                                partial.prepare(sink, id, "${stream.mimeType}|${stream.kbps}", bytes)
                            })
                        }
                        currentCoroutineContext().ensureActive()
                        if (!enabled || budget != limit || id in Downloads.saved.value) return@withLock
                        check(tmp.renameTo(dest))
                        File(dir, "$id.json").writeText(JSONObject().put("title", song.title)
                            .put("artist", song.artist).put("art", song.thumbnailUrl)
                            .put("album", song.albumName).put("bytes", dest.length()).toString())
                        sizes[id] = dest.length()
                        usage.value = sizes.values.sum()
                        index.value += id to song.copy(localUri = Uri.fromFile(dest).toString(),
                            localDateAddedSeconds = dest.lastModified() / 1000)
                        failures = 0
                        tooLarge = 0
                    } finally {
                        // Cancel may have arrived while the file was open. Retry deletion
                        // after closing it, preserving only an explicit pause.
                        if (!SmartDownloadControls.shouldKeepPartial(job)) partial.clear()
                        if (id !in index.value) dest.delete()
                    }
                }
            } catch (e: CancellationException) {
                throw e
            } catch (_: NoRoom) {
                if (++tooLarge >= 5) break
            } catch (e: Exception) {
                Log.w("BitChord", "Smart download skipped: ${e.message}")
                failures++
            }
        }
    }

    private class NoRoom : Exception()
}

class SmartDownloadWorker(context: Context, params: WorkerParameters) : CoroutineWorker(context, params) {
    override suspend fun doWork(): Result {
        // The worker may be the first entry point after a cold start.
        SmartDownloadControls.init(applicationContext)
        if (!AppSettings.smartDownloads.value || SmartDownloadControls.paused.value) return Result.success()
        if (!AppSettings.smartNetworkAllowed) return Result.retry()
        var interrupted = false
        coroutineScope {
            launch {
                val job = currentCoroutineContext().job
                if (!SmartDownloadControls.begin(job)) return@launch
                try {
                    SmartDownloads.refresh(applicationContext, job)
                } finally {
                    interrupted = !job.isActive
                    SmartDownloadControls.finish(applicationContext, job)
                }
            }
        }
        return if (interrupted || AppSettings.smartNetworkAllowed) Result.success() else Result.retry()
    }
}
