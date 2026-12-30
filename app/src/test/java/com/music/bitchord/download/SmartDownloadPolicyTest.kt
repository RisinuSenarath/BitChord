package com.music.bitchord.download

import com.music.bitchord.data.model.Song
import com.music.bitchord.data.stats.RankedSong
import org.junit.Assert.*
import org.junit.Test

class SmartDownloadPolicyTest {
    private val policy = SmartDownloadPolicy(
        limit = 100,
        sizes = mapOf("favorite" to 40L, "older" to 30L, "unranked" to 20L),
        ranks = mapOf("favorite" to 0, "incoming" to 1, "older" to 2),
        incoming = "incoming",
    )

    private fun ranked(id: String, plays: Int = 1) =
        RankedSong(Song(id, "Track", "Artist", null), ms = 90_000L, plays = plays)

    @Test fun monthlySongsComeFirstAndDuplicatesKeepTheirFirstPosition() {
        val songs = SmartDownloadPolicy.rankedTracks(
            month = listOf(ranked("aaaaaaaaaaa"), ranked("bbbbbbbbbbb")),
            allTime = listOf(ranked("ccccccccccc", 100), ranked("aaaaaaaaaaa", 50)),
        )
        assertEquals(listOf("aaaaaaaaaaa", "bbbbbbbbbbb", "ccccccccccc"), songs.map { it.videoId })
    }

    @Test fun skipsUnplayedAndLocalTracksButAllowsEarlierQualifyingPlays() {
        val songs = SmartDownloadPolicy.rankedTracks(
            month = listOf(ranked("aaaaaaaaaaa", 0), ranked("file:///abc"), ranked("bbbbbbbbbbb", 0)),
            allTime = listOf(ranked("bbbbbbbbbbb", 3)),
        )
        assertEquals(listOf("bbbbbbbbbbb"), songs.map { it.videoId })
    }

    @Test fun fitsExactlyWithoutEviction() {
        assertEquals(emptyList<String>(), policy.evictions(10))
    }

    @Test fun evictsOnlyAsMuchAsNeededInRankOrder() {
        assertEquals(listOf("unranked"), policy.evictions(30))
        assertEquals(listOf("unranked", "older"), policy.evictions(60))
    }

    @Test fun neverEvictsHigherRankedSongs() {
        assertEquals(60L, policy.available)
        assertNull(policy.evictions(61))
        assertNull(policy.evictions(0))
    }

    @Test fun supportsLimitsLargerThanTwoGigabytes() {
        val big = SmartDownloadPolicy(10_000_000_000L, emptyMap(), mapOf("new" to 0), "new")
        assertEquals(emptyList<String>(), big.evictions(10_000_000_000L))
        assertNull(big.evictions(10_000_000_001L))
    }

    @Test fun rejectsPathsAndNonYoutubeSources() {
        assertTrue(SmartDownloadPolicy.youtubeId.matches("aB_0123-xyz"))
        assertFalse(SmartDownloadPolicy.youtubeId.matches("../12345678"))
        assertFalse(SmartDownloadPolicy.youtubeId.matches("file:///abc"))
    }
}
