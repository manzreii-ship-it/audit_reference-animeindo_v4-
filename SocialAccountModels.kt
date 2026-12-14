package com.example.domain.model

import androidx.annotation.DrawableRes
import androidx.compose.runtime.Immutable
import com.example.R
import java.security.MessageDigest
import java.text.SimpleDateFormat
import java.util.Date
import java.util.Locale
import java.util.TimeZone

enum class OnlineStatus(val raw: String) {
    ONLINE("ONLINE"),
    OFFLINE("OFFLINE");

    companion object {
        fun fromRaw(raw: String?): OnlineStatus =
            if (raw.equals("ONLINE", ignoreCase = true)) ONLINE else OFFLINE
    }
}

enum class FriendRequestStatus(val raw: String) {
    PENDING("PENDING"),
    ACCEPTED("ACCEPTED"),
    REJECTED("REJECTED"),
    CANCELLED("CANCELLED");

    companion object {
        fun fromRaw(raw: String?): FriendRequestStatus =
            entries.firstOrNull { it.raw.equals(raw, ignoreCase = true) } ?: PENDING
    }
}

enum class ActivityType(val raw: String) {
    WATCHED_EPISODE("WATCHED_EPISODE"),
    LEVEL_UP("LEVEL_UP"),
    NOBAR_HOST("NOBAR_HOST"),
    NOBAR_JOIN("NOBAR_JOIN"),
    FRIEND_ADDED("FRIEND_ADDED"),
    BOOKMARK_ADDED("BOOKMARK_ADDED");

    companion object {
        fun fromRaw(raw: String?): ActivityType =
            entries.firstOrNull { it.raw.equals(raw, ignoreCase = true) } ?: WATCHED_EPISODE
    }
}

enum class NobarPrivacy(val raw: String, val label: String) {
    PUBLIC("PUBLIC", "Public"),
    PRIVATE("PRIVATE", "Private");

    companion object {
        fun fromRaw(raw: String?): NobarPrivacy =
            if (raw.equals("PRIVATE", ignoreCase = true)) PRIVATE else PUBLIC
    }
}

enum class NobarRoomStatus(val raw: String) {
    LIVE("LIVE"),
    ENDED("ENDED");

    companion object {
        fun fromRaw(raw: String?): NobarRoomStatus =
            if (raw.equals("ENDED", ignoreCase = true)) ENDED else LIVE
    }
}

enum class NobarRole(val raw: String, val label: String) {
    HOST("HOST", "Host"),
    CO_HOST("CO_HOST", "Co-Host"),
    MEMBER("MEMBER", "Anggota");

    companion object {
        fun fromRaw(raw: String?): NobarRole =
            entries.firstOrNull { it.raw.equals(raw, ignoreCase = true) } ?: MEMBER
    }
}

enum class NobarMessageType(val raw: String) {
    CHAT("CHAT"),
    REACTION("REACTION"),
    SYSTEM("SYSTEM");

    companion object {
        fun fromRaw(raw: String?): NobarMessageType =
            entries.firstOrNull { it.raw.equals(raw, ignoreCase = true) } ?: CHAT
    }
}

enum class NobarInviteStatus(val raw: String) {
    PENDING("PENDING"),
    ACCEPTED("ACCEPTED"),
    DECLINED("DECLINED");

    companion object {
        fun fromRaw(raw: String?): NobarInviteStatus =
            entries.firstOrNull { it.raw.equals(raw, ignoreCase = true) } ?: PENDING
    }
}

enum class XpSourceType(val raw: String) {
    WATCH_EPISODE("WATCH_EPISODE"),
    NOBAR_SESSION("NOBAR_SESSION"),
    FRIEND_MILESTONE("FRIEND_MILESTONE")
}

@Immutable
data class AvatarPreset(
    val key: String,
    val label: String,
    @DrawableRes val drawableResId: Int
) {
    val uri: String get() = "preset://$key"
}

object AvatarCatalog {
    val presets: List<AvatarPreset> = listOf(
        AvatarPreset("cyber_ronin", "Cyber Ronin", R.drawable.img_hero_cyber_ronin),
        AvatarPreset("astral_blade", "Astral Blade", R.drawable.img_poster_astral_blade),
        AvatarPreset("neon_shrine", "Neon Shrine", R.drawable.img_poster_neon_shrine),
        AvatarPreset("starlight", "Starlight", R.drawable.img_poster_starlight_academy),
        AvatarPreset("nobar_hero", "Watch Party", R.drawable.img_premium_character_1796550341784),
        AvatarPreset("animeindo_logo", "Animeindo", R.drawable.ic_animehub_logo)
    )

    @DrawableRes
    fun drawableForPresetUri(rawUrl: String?): Int? {
        val clean = rawUrl?.trim().orEmpty()
        if (!clean.startsWith("preset://")) return null
        val key = clean.removePrefix("preset://")
        return presets.firstOrNull { it.key == key }?.drawableResId ?: R.drawable.img_poster_starlight_academy
    }
}

object AccountIdGenerator {
    private val VALID_ACCOUNT_ID = Regex("^animeindo_[a-z0-9]{4,16}$")

    fun isValid(accountId: String?): Boolean =
        accountId != null && VALID_ACCOUNT_ID.matches(accountId.trim())

    fun fromUid(uid: String): String {
        val clean = uid.trim()
        if (clean.isEmpty()) return "animeindo_0000"
        val digest = MessageDigest.getInstance("SHA-256")
            .digest("animeindo_v4:$clean".toByteArray(Charsets.UTF_8))
        val suffix = buildString(8) {
            for (i in 0 until 4) {
                append("%02x".format(digest[i]))
            }
        }
        return "animeindo_$suffix"
    }
}

@Immutable
data class LevelProgressInfo(
    val level: Int,
    val totalXp: Long,
    val currentLevelFloorXp: Long,
    val nextLevelTargetXp: Long,
    val xpIntoLevel: Long,
    val xpNeededForNextLevel: Long,
    val progressFraction: Float,
    val dailyXpEarnedToday: Int,
    val dailyXpCap: Int,
    val badgeTitle: String
)

object LevelSystem {
    const val MIN_LEVEL = 1
    const val MAX_LEVEL = 500
    const val MAX_TOTAL_XP = 10_000_000L
    const val DAILY_XP_CAP = 300
    const val MAX_XP_PER_AWARD = 50
    const val XP_COOLDOWN_MS = 10_000L
    const val XP_WATCH_EPISODE = 25
    const val XP_NOBAR_SESSION = 30
    const val XP_FRIEND_MILESTONE = 15

    fun xpFloorForLevel(level: Int): Long {
        val clamped = level.coerceIn(MIN_LEVEL, MAX_LEVEL).toLong()
        return 50L * (clamped - 1L) * clamped
    }

    fun xpTargetForNextLevel(level: Int): Long {
        val clamped = level.coerceIn(MIN_LEVEL, MAX_LEVEL).toLong()
        return 50L * clamped * (clamped + 1L)
    }

    fun levelForXp(xp: Long): Int {
        val safeXp = xp.coerceIn(0L, MAX_TOTAL_XP)
        var lvl = MIN_LEVEL
        while (lvl < MAX_LEVEL && safeXp >= xpTargetForNextLevel(lvl)) {
            lvl++
        }
        return lvl
    }

    fun badgeTitleForLevel(level: Int): String = when {
        level >= 25 -> "Anime Sovereign"
        level >= 15 -> "Shadow Commander"
        level >= 10 -> "Senpai Streamer"
        level >= 5 -> "Otaku Explorer"
        else -> "Genin Watcher"
    }

    fun todayUtcDateString(nowMs: Long = System.currentTimeMillis()): String {
        val fmt = SimpleDateFormat("yyyy-MM-dd", Locale.US).apply {
            timeZone = TimeZone.getTimeZone("UTC")
        }
        return fmt.format(Date(nowMs))
    }

    fun computeProgress(
        xp: Long,
        dailyXpEarned: Int = 0,
        dailyXpDate: String = "",
        todayDate: String = todayUtcDateString()
    ): LevelProgressInfo {
        val safeXp = xp.coerceIn(0L, MAX_TOTAL_XP)
        val level = levelForXp(safeXp)
        val floor = xpFloorForLevel(level)
        val next = xpTargetForNextLevel(level)
        val span = (next - floor).coerceAtLeast(100L)
        val into = (safeXp - floor).coerceAtLeast(0L)
        val dailyToday = if (dailyXpDate == todayDate) dailyXpEarned.coerceIn(0, DAILY_XP_CAP) else 0
        return LevelProgressInfo(
            level = level,
            totalXp = safeXp,
            currentLevelFloorXp = floor,
            nextLevelTargetXp = next,
            xpIntoLevel = into,
            xpNeededForNextLevel = span,
            progressFraction = (into.toFloat() / span.toFloat()).coerceIn(0f, 1f),
            dailyXpEarnedToday = dailyToday,
            dailyXpCap = DAILY_XP_CAP,
            badgeTitle = badgeTitleForLevel(level)
        )
    }

    fun calculateAwardDelta(
        requestedAmount: Int,
        currentDailyXp: Int,
        currentDailyDate: String,
        todayDate: String,
        lastAwardAtMs: Long,
        nowMs: Long
    ): Int {
        if (requestedAmount <= 0) return 0
        if (lastAwardAtMs > 0L && (nowMs - lastAwardAtMs) < XP_COOLDOWN_MS) return 0
        val earnedToday = if (currentDailyDate == todayDate) currentDailyXp.coerceAtLeast(0) else 0
        val remainingDaily = (DAILY_XP_CAP - earnedToday).coerceAtLeast(0)
        return requestedAmount.coerceAtMost(MAX_XP_PER_AWARD).coerceAtMost(remainingDaily)
    }
}

@Immutable
data class UserPublicProfile(
    val userId: String,
    val accountId: String,
    val username: String,
    val usernameLower: String,
    val displayName: String,
    val displayNameLower: String,
    val photoUrl: String? = null,
    val localAvatarPath: String? = null,
    val bio: String = "",
    val location: String = "",
    val socialLink: String = "",
    val level: Int = 1,
    val xp: Long = 0L,
    val dailyXpDate: String = "",
    val dailyXpEarned: Int = 0,
    val lastXpAwardAtMs: Long = 0L,
    val nobarCount: Int = 0,
    val friendCount: Int = 0,
    val bookmarkCount: Int = 0,
    val historyCount: Int = 0,
    val premiumLabel: String = "Unlimited Aktif",
    val onlineStatus: OnlineStatus = OnlineStatus.ONLINE,
    val lastSeenAtMs: Long = 0L,
    val joinedAtMs: Long = 0L
) {
    val isOnline: Boolean get() = onlineStatus == OnlineStatus.ONLINE
    val levelProgress: LevelProgressInfo
        get() = LevelSystem.computeProgress(
            xp = xp,
            dailyXpEarned = dailyXpEarned,
            dailyXpDate = dailyXpDate
        )
    val effectivePhotoModel: String?
        get() = localAvatarPath?.takeIf { it.isNotBlank() } ?: photoUrl
}

@Immutable
data class FriendRequestItem(
    val id: String,
    val fromUid: String,
    val fromUsername: String,
    val fromAccountId: String = "",
    val fromPhotoUrl: String? = null,
    val fromLevel: Int = 1,
    val toUid: String,
    val toUsername: String,
    val toAccountId: String = "",
    val toPhotoUrl: String? = null,
    val toLevel: Int = 1,
    val status: FriendRequestStatus = FriendRequestStatus.PENDING,
    val createdAtMs: Long = 0L,
    val updatedAtMs: Long = 0L
)

@Immutable
data class FriendSummary(
    val friendshipId: String,
    val profile: UserPublicProfile,
    val sinceMs: Long = 0L
)

@Immutable
data class UserActivityItem(
    val id: String,
    val userId: String,
    val type: ActivityType,
    val title: String,
    val subtitle: String = "",
    val animeId: String? = null,
    val xpEarned: Int = 0,
    val timestampMs: Long = 0L
)

@Immutable
data class NobarRoom(
    val id: String,
    val roomCode: String,
    val title: String,
    val subtitle: String = "",
    val hostUid: String,
    val hostName: String,
    val hostPhotoUrl: String? = null,
    val coHostUid: String? = null,
    val coHostName: String? = null,
    val animeId: String,
    val animeTitle: String,
    val posterUrl: String? = null,
    val posterResName: String = "img_poster_astral_blade",
    val sourceSlug: String = "animeindo",
    val episodeId: String,
    val episodeNumber: Int = 1,
    val episodeTitle: String = "",
    val quality: String = "720p",
    val privacy: NobarPrivacy = NobarPrivacy.PUBLIC,
    val status: NobarRoomStatus = NobarRoomStatus.LIVE,
    val locked: Boolean = false,
    val maxParticipants: Int = 8,
    val participantCount: Int = 1,
    val participantUids: List<String> = emptyList(),
    val invitedUids: List<String> = emptyList(),
    val playbackPositionMs: Long = 0L,
    val playing: Boolean = true,
    val createdAtMs: Long = 0L,
    val updatedAtMs: Long = 0L
)

@Immutable
data class NobarParticipant(
    val userId: String,
    val displayName: String,
    val photoUrl: String? = null,
    val role: NobarRole = NobarRole.MEMBER,
    val muted: Boolean = false,
    val joinedAtMs: Long = 0L
)

@Immutable
data class NobarMessage(
    val id: String,
    val senderUid: String,
    val senderName: String,
    val senderPhotoUrl: String? = null,
    val type: NobarMessageType = NobarMessageType.CHAT,
    val text: String,
    val replyToAuthor: String? = null,
    val replyToExcerpt: String? = null,
    val timestampMs: Long = 0L
)

@Immutable
data class NobarInvitation(
    val id: String,
    val roomId: String,
    val roomCode: String,
    val roomTitle: String,
    val animeTitle: String,
    val fromUid: String,
    val fromName: String,
    val toUid: String,
    val status: NobarInviteStatus = NobarInviteStatus.PENDING,
    val createdAtMs: Long = 0L
)

object RoomCodeGenerator {
    private const val CHARS = "ABCDEFGHJKLMNPQRSTUVWXYZ23456789"

    fun generate(seed: String = java.util.UUID.randomUUID().toString()): String {
        val digest = MessageDigest.getInstance("SHA-256")
            .digest(seed.toByteArray(Charsets.UTF_8))
        return buildString(6) {
            for (i in 0 until 6) {
                val idx = (digest[i].toInt() and 0xFF) % CHARS.length
                append(CHARS[idx])
            }
        }
    }
}
