package com.music.bitchord.download

import com.music.bitchord.data.model.Song
import com.music.bitchord.data.stats.RankedSong

/** Only smart copies ranked below the incoming track can be replaced. */
internal class SmartDownloadPolicy(
    limit: Long,
    private val sizes: Map<String, Long>,
    ranks: Map<String, Int>,
    incoming: String,
) {
    private val free = limit - sizes.values.sum()
    private val candidates = sizes.keys
        .filter { (ranks[it] ?: Int.MAX_VALUE) > ranks.getValue(incoming) }
        .sortedByDescending { ranks[it] ?: Int.MAX_VALUE }
    val available = free + candidates.sumOf { sizes.getValue(it) }

    /** Null means skip this song without disturbing any existing files. */
    fun evictions(bytes: Long): List<String>? {
        if (bytes !in 1..available) return null
        var remaining = free
        val victims = mutableListOf<String>()
        for (id in candidates) {
            if (remaining >= bytes) break
            victims += id
            remaining += sizes.getValue(id)
        }
        return victims
    }

    companion object {
        /** Keep Replay order within each period. A repeat keeps its monthly position. */
        fun rankedTracks(month: List<RankedSong>, allTime: List<RankedSong>): List<Song> =
            (month.asSequence() + allTime.asSequence())
                .filter { it.plays > 0 && youtubeId.matches(it.song.videoId) }
                .map { it.song }
                .distinctBy { it.videoId }
                .toList()

        val youtubeId = Regex("[a-zA-Z0-9_-]{11}")
    }
}
