package com.example.data.remote

import androidx.annotation.Keep
import com.google.firebase.Timestamp
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.IgnoreExtraProperties
import com.google.firebase.firestore.ServerTimestamp

@Keep
@IgnoreExtraProperties
data class FirestoreUserProfile(
    val userId: String = "",
    val displayName: String = "",
    val photoUrl: String? = null,
    val preferredAccent: String? = null,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class FirestoreSavedAnime(
    val userId: String = "",
    val animeId: String = "",
    val title: String = "",
    val posterResName: String = "",
    val posterUrl: String? = null,
    val sourceSlug: String = "",
    val rating: Double = 0.0,
    val totalEpisodes: Long = 0L,
    val addedAtMs: Long = 0L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class FirestoreWatchHistory(
    val userId: String = "",
    val animeId: String = "",
    val animeTitle: String = "",
    val posterResName: String = "",
    val posterUrl: String? = null,
    val sourceSlug: String = "",
    val episodeId: String = "",
    val episodeNumber: Long = 0L,
    val episodeTitle: String = "",
    val positionMs: Long = 0L,
    val durationMs: Long = 0L,
    val updatedAtMs: Long = 0L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

@Keep
@IgnoreExtraProperties
data class FirestoreEpisodeProgress(
    val userId: String = "",
    val episodeId: String = "",
    val animeId: String = "",
    val positionMs: Long = 0L,
    val durationMs: Long = 0L,
    val updatedAtMs: Long = 0L,
    @ServerTimestamp val createdAt: Timestamp? = null,
    @ServerTimestamp val updatedAt: Timestamp? = null
)

internal val VALID_ACCENT_KEYS = setOf("cyan", "green", "purple", "yellow", "pink")

private val PLACEHOLDER_TEXT_TOKENS = setOf(
    "null", "undefined", "nan", "none", "n/a", "na", "nil", "-", "--", "?", "unknown"
)

internal fun cleanFirestoreString(raw: String?, fallback: String, maxLen: Int): String {
    val trimmed = raw?.trim().orEmpty()
    val valid = trimmed.takeIf {
        it.isNotEmpty() && it.lowercase() !in PLACEHOLDER_TEXT_TOKENS
    }
    return (valid ?: fallback).take(maxLen)
}

internal fun cleanOptionalFirestoreString(raw: String?, maxLen: Int): String {
    val trimmed = raw?.trim().orEmpty()
    return if (trimmed.isNotEmpty() && trimmed.lowercase() !in PLACEHOLDER_TEXT_TOKENS) {
        trimmed.take(maxLen)
    } else {
        ""
    }
}

internal fun safeFirestoreRating(rating: Double): Double =
    if (rating.isFinite()) rating.coerceIn(0.0, 10.0) else 0.0

internal fun sanitizeHttpUrl(raw: String?): String? {
    val trimmed = raw?.trim()?.take(790).orEmpty()
    return when {
        trimmed.startsWith("https://", ignoreCase = true) ->
            "https://" + trimmed.substring(8)
        trimmed.startsWith("http://", ignoreCase = true) ->
            "http://" + trimmed.substring(7)
        else -> null
    }
}

internal fun sanitizeAvatarPhotoUrl(raw: String?): String? {
    val trimmed = raw?.trim().orEmpty()
    return when {
        trimmed.startsWith("preset://") &&
            trimmed.length <= 1190 &&
            Regex("^preset://[a-zA-Z0-9_\\-]+$").matches(trimmed) -> trimmed
        trimmed.startsWith("data:image/", ignoreCase = true) &&
            trimmed.length <= 79_900 &&
            Regex("^data:image/(jpeg|png|webp);base64,[A-Za-z0-9+/=]+$", RegexOption.IGNORE_CASE).matches(trimmed) -> trimmed
        else -> sanitizeHttpUrl(trimmed.take(1190))
    }
}

internal fun buildCreateProfilePayload(
    userId: String,
    displayName: String,
    photoUrl: String?,
    preferredAccent: String?
): Map<String, Any> = mapOf(
    "userId" to userId,
    "displayName" to cleanFirestoreString(displayName, "Pengguna Animeindo", 100),
    "photoUrl" to sanitizeAvatarPhotoUrl(photoUrl),
    "preferredAccent" to preferredAccent?.takeIf { it in VALID_ACCENT_KEYS },
    "createdAt" to FieldValue.serverTimestamp(),
    "updatedAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildUpdateProfilePayload(
    displayName: String,
    photoUrl: String?,
    preferredAccent: String?
): Map<String, Any> = mapOf(
    "displayName" to cleanFirestoreString(displayName, "Pengguna Animeindo", 100),
    "photoUrl" to sanitizeAvatarPhotoUrl(photoUrl),
    "preferredAccent" to preferredAccent?.takeIf { it in VALID_ACCENT_KEYS },
    "updatedAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildSavedAnimeCreatePayload(
    userId: String,
    animeId: String,
    title: String,
    posterResName: String,
    posterUrl: String?,
    sourceSlug: String,
    rating: Double,
    totalEpisodes: Int,
    addedAtMs: Long
): Map<String, Any> = mapOf(
    "userId" to userId,
    "animeId" to cleanFirestoreString(animeId, "unknown", 300),
    "title" to cleanFirestoreString(title, "Anime", 300),
    "posterResName" to cleanOptionalFirestoreString(posterResName, 150),
    "posterUrl" to sanitizeHttpUrl(posterUrl),
    "sourceSlug" to cleanFirestoreString(sourceSlug, "animeindo", 40),
    "rating" to safeFirestoreRating(rating),
    "totalEpisodes" to totalEpisodes.coerceIn(0, 100000).toLong(),
    "addedAtMs" to addedAtMs.coerceAtLeast(0L),
    "createdAt" to FieldValue.serverTimestamp(),
    "updatedAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildSavedAnimeUpdatePayload(
    title: String,
    posterResName: String,
    posterUrl: String?,
    sourceSlug: String,
    rating: Double,
    totalEpisodes: Int,
    addedAtMs: Long
): Map<String, Any> = mapOf(
    "title" to cleanFirestoreString(title, "Anime", 300),
    "posterResName" to cleanOptionalFirestoreString(posterResName, 150),
    "posterUrl" to sanitizeHttpUrl(posterUrl),
    "sourceSlug" to cleanFirestoreString(sourceSlug, "animeindo", 40),
    "rating" to safeFirestoreRating(rating),
    "totalEpisodes" to totalEpisodes.coerceIn(0, 100000).toLong(),
    "addedAtMs" to addedAtMs.coerceAtLeast(0L),
    "updatedAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildWatchHistoryCreatePayload(
    userId: String,
    animeId: String,
    animeTitle: String,
    posterResName: String,
    posterUrl: String?,
    sourceSlug: String,
    episodeId: String,
    episodeNumber: Int,
    episodeTitle: String,
    positionMs: Long,
    durationMs: Long,
    updatedAtMs: Long
): Map<String, Any> {
    val safeDuration = durationMs.coerceIn(0L, 86_400_000L)
    val safePosition = positionMs.coerceIn(0L, safeDuration)
    return mapOf(
        "userId" to userId,
        "animeId" to cleanFirestoreString(animeId, "unknown", 300),
        "animeTitle" to cleanFirestoreString(animeTitle, "Anime", 300),
        "posterResName" to cleanOptionalFirestoreString(posterResName, 150),
        "posterUrl" to sanitizeHttpUrl(posterUrl),
        "sourceSlug" to cleanFirestoreString(sourceSlug, "animeindo", 40),
        "episodeId" to cleanFirestoreString(episodeId, "ep_unknown", 350),
        "episodeNumber" to episodeNumber.coerceIn(0, 100000).toLong(),
        "episodeTitle" to cleanOptionalFirestoreString(episodeTitle, 300),
        "positionMs" to safePosition,
        "durationMs" to safeDuration,
        "updatedAtMs" to updatedAtMs.coerceAtLeast(0L),
        "createdAt" to FieldValue.serverTimestamp(),
        "updatedAt" to FieldValue.serverTimestamp()
    ).filterValues { it != null }.mapValues { it.value!! }
}

internal fun buildWatchHistoryUpdatePayload(
    animeTitle: String,
    posterResName: String,
    posterUrl: String?,
    sourceSlug: String,
    episodeId: String,
    episodeNumber: Int,
    episodeTitle: String,
    positionMs: Long,
    durationMs: Long,
    updatedAtMs: Long
): Map<String, Any> {
    val safeDuration = durationMs.coerceIn(0L, 86_400_000L)
    val safePosition = positionMs.coerceIn(0L, safeDuration)
    return mapOf(
        "animeTitle" to cleanFirestoreString(animeTitle, "Anime", 300),
        "posterResName" to cleanOptionalFirestoreString(posterResName, 150),
        "posterUrl" to sanitizeHttpUrl(posterUrl),
        "sourceSlug" to cleanFirestoreString(sourceSlug, "animeindo", 40),
        "episodeId" to cleanFirestoreString(episodeId, "ep_unknown", 350),
        "episodeNumber" to episodeNumber.coerceIn(0, 100000).toLong(),
        "episodeTitle" to cleanOptionalFirestoreString(episodeTitle, 300),
        "positionMs" to safePosition,
        "durationMs" to safeDuration,
        "updatedAtMs" to updatedAtMs.coerceAtLeast(0L),
        "updatedAt" to FieldValue.serverTimestamp()
    ).filterValues { it != null }.mapValues { it.value!! }
}

internal fun buildEpisodeProgressCreatePayload(
    userId: String,
    episodeId: String,
    animeId: String,
    positionMs: Long,
    durationMs: Long,
    updatedAtMs: Long
): Map<String, Any> {
    val safeDuration = durationMs.coerceIn(0L, 86_400_000L)
    val safePosition = positionMs.coerceIn(0L, safeDuration)
    return mapOf(
        "userId" to userId,
        "episodeId" to cleanFirestoreString(episodeId, "ep_unknown", 350),
        "animeId" to cleanFirestoreString(animeId, "unknown", 300),
        "positionMs" to safePosition,
        "durationMs" to safeDuration,
        "updatedAtMs" to updatedAtMs.coerceAtLeast(0L),
        "createdAt" to FieldValue.serverTimestamp(),
        "updatedAt" to FieldValue.serverTimestamp()
    )
}

internal fun buildEpisodeProgressUpdatePayload(
    positionMs: Long,
    durationMs: Long,
    updatedAtMs: Long
): Map<String, Any> {
    val safeDuration = durationMs.coerceIn(0L, 86_400_000L)
    val safePosition = positionMs.coerceIn(0L, safeDuration)
    return mapOf(
        "positionMs" to safePosition,
        "durationMs" to safeDuration,
        "updatedAtMs" to updatedAtMs.coerceAtLeast(0L),
        "updatedAt" to FieldValue.serverTimestamp()
    )
}

internal fun buildPublicProfileCreatePayload(
    userId: String,
    accountId: String,
    username: String,
    displayName: String,
    photoUrl: String?,
    bio: String,
    location: String,
    socialLink: String,
    level: Int,
    xp: Long,
    nobarCount: Int,
    friendCount: Int,
    bookmarkCount: Int,
    historyCount: Int,
    premiumLabel: String?,
    onlineStatus: String,
    joinedAtMs: Long
): Map<String, Any> {
    val cleanDisplay = cleanFirestoreString(displayName, username, 60)
    val cleanUsername = cleanFirestoreString(username, "user_animeindo", 24)
    return mapOf(
        "userId" to userId,
        "accountId" to accountId,
        "username" to cleanUsername,
        "usernameLower" to cleanUsername.lowercase(),
        "displayName" to cleanDisplay,
        "displayNameLower" to cleanDisplay.lowercase(),
        "photoUrl" to sanitizeAvatarPhotoUrl(photoUrl),
        "bio" to bio.trim().take(220),
        "location" to location.trim().take(80),
        "socialLink" to socialLink.trim().take(200),
        "level" to level.coerceIn(1, 500),
        "xp" to xp.coerceAtLeast(0L),
        "nobarCount" to nobarCount.coerceIn(0, 100_000),
        "friendCount" to friendCount.coerceIn(0, 100_000),
        "bookmarkCount" to bookmarkCount.coerceIn(0, 100_000),
        "historyCount" to historyCount.coerceIn(0, 100_000),
        "premiumLabel" to premiumLabel?.trim()?.take(40),
        "onlineStatus" to if (onlineStatus == "ONLINE") "ONLINE" else "OFFLINE",
        "lastSeenAt" to FieldValue.serverTimestamp(),
        "joinedAtMs" to joinedAtMs.coerceAtLeast(0L),
        "createdAt" to FieldValue.serverTimestamp(),
        "updatedAt" to FieldValue.serverTimestamp()
    ).filterValues { it != null }.mapValues { it.value!! }
}

internal fun buildPublicProfileEditPayload(
    displayName: String,
    photoUrl: String?,
    bio: String,
    location: String,
    socialLink: String
): Map<String, Any> {
    val cleanDisplay = cleanFirestoreString(displayName, "Pengguna Animeindo", 60)
    return buildMap {
        put("displayName", cleanDisplay)
        put("displayNameLower", cleanDisplay.lowercase())
        sanitizeAvatarPhotoUrl(photoUrl)?.let { put("photoUrl", it) }
        put("bio", bio.trim().take(220))
        put("location", location.trim().take(80))
        put("socialLink", socialLink.trim().take(200))
        put("updatedAt", FieldValue.serverTimestamp())
    }
}

internal fun buildXpClaimPayload(
    userId: String,
    claimKey: String,
    sourceType: String,
    amount: Int
): Map<String, Any> = mapOf(
    "userId" to userId,
    "claimKey" to claimKey.take(128),
    "sourceType" to sourceType,
    "amount" to amount.coerceIn(1, 50),
    "createdAt" to FieldValue.serverTimestamp()
)

internal fun buildFriendRequestCreatePayload(
    fromUid: String,
    fromUsername: String,
    fromAccountId: String,
    fromPhotoUrl: String?,
    fromLevel: Int,
    toUid: String,
    toUsername: String,
    toAccountId: String,
    toPhotoUrl: String?,
    toLevel: Int
): Map<String, Any> = mapOf(
    "fromUid" to fromUid,
    "fromUsername" to cleanFirestoreString(fromUsername, "User", 60),
    "fromAccountId" to fromAccountId.take(40).takeIf { it.isNotBlank() },
    "fromPhotoUrl" to sanitizeAvatarPhotoUrl(fromPhotoUrl),
    "fromLevel" to fromLevel.coerceIn(1, 500),
    "toUid" to toUid,
    "toUsername" to cleanFirestoreString(toUsername, "User", 60),
    "toAccountId" to toAccountId.take(40).takeIf { it.isNotBlank() },
    "toPhotoUrl" to sanitizeAvatarPhotoUrl(toPhotoUrl),
    "toLevel" to toLevel.coerceIn(1, 500),
    "status" to "PENDING",
    "createdAt" to FieldValue.serverTimestamp(),
    "updatedAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildFriendshipCreatePayload(
    uidA: String,
    uidB: String,
    createdByUid: String
): Map<String, Any> {
    val sorted = listOf(uidA, uidB).sorted()
    return mapOf(
        "userIds" to sorted,
        "createdByUid" to createdByUid,
        "createdAt" to FieldValue.serverTimestamp(),
        "updatedAt" to FieldValue.serverTimestamp()
    )
}

internal fun buildUserActivityPayload(
    userId: String,
    type: String,
    title: String,
    subtitle: String?,
    animeId: String?,
    xpEarned: Int,
    timestampMs: Long
): Map<String, Any> = mapOf(
    "userId" to userId,
    "type" to type,
    "title" to cleanFirestoreString(title, "Aktivitas", 140),
    "subtitle" to subtitle?.trim()?.take(200),
    "animeId" to animeId?.trim()?.take(300),
    "xpEarned" to xpEarned.coerceIn(0, 50),
    "timestampMs" to timestampMs.coerceAtLeast(0L),
    "createdAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildNobarRoomCreatePayload(
    roomCode: String,
    title: String,
    subtitle: String,
    hostUid: String,
    hostName: String,
    hostPhotoUrl: String?,
    animeId: String,
    animeTitle: String,
    posterUrl: String?,
    posterResName: String,
    sourceSlug: String,
    episodeId: String,
    episodeNumber: Int,
    episodeTitle: String,
    quality: String,
    privacy: String,
    maxParticipants: Int
): Map<String, Any> = mapOf(
    "roomCode" to roomCode.uppercase().take(16),
    "title" to cleanFirestoreString(title, "Nobar Anime Seru", 80),
    "subtitle" to subtitle.trim().take(140),
    "hostUid" to hostUid,
    "hostName" to cleanFirestoreString(hostName, "Host", 60),
    "hostPhotoUrl" to sanitizeAvatarPhotoUrl(hostPhotoUrl),
    "animeId" to cleanFirestoreString(animeId, "unknown", 300),
    "animeTitle" to cleanFirestoreString(animeTitle, "Anime", 300),
    "posterUrl" to sanitizeHttpUrl(posterUrl),
    "posterResName" to cleanOptionalFirestoreString(posterResName, 150),
    "sourceSlug" to cleanFirestoreString(sourceSlug, "animeindo", 40),
    "episodeId" to cleanFirestoreString(episodeId, "ep_1", 350),
    "episodeNumber" to episodeNumber.coerceIn(0, 100_000),
    "episodeTitle" to episodeTitle.trim().take(200),
    "quality" to quality.trim().take(20).ifEmpty { "720p" },
    "privacy" to if (privacy == "PRIVATE") "PRIVATE" else "PUBLIC",
    "status" to "LIVE",
    "locked" to false,
    "maxParticipants" to maxParticipants.coerceIn(2, 20),
    "participantCount" to 1,
    "participantUids" to listOf(hostUid),
    "invitedUids" to emptyList<String>(),
    "playbackPositionMs" to 0L,
    "playing" to true,
    "createdAt" to FieldValue.serverTimestamp(),
    "updatedAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildNobarRoomCodePayload(
    roomId: String,
    roomCode: String,
    hostUid: String,
    privacy: String
): Map<String, Any> = mapOf(
    "roomId" to roomId,
    "roomCode" to roomCode.uppercase().take(16),
    "hostUid" to hostUid,
    "privacy" to if (privacy == "PRIVATE") "PRIVATE" else "PUBLIC",
    "status" to "LIVE",
    "createdAt" to FieldValue.serverTimestamp(),
    "updatedAt" to FieldValue.serverTimestamp()
)

internal fun buildNobarParticipantPayload(
    userId: String,
    displayName: String,
    photoUrl: String?,
    role: String,
    muted: Boolean,
    joinedAtMs: Long
): Map<String, Any> = mapOf(
    "userId" to userId,
    "displayName" to cleanFirestoreString(displayName, "Pengguna", 60),
    "photoUrl" to sanitizeAvatarPhotoUrl(photoUrl),
    "role" to role,
    "muted" to muted,
    "joinedAtMs" to joinedAtMs.coerceAtLeast(0L),
    "updatedAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildNobarMessagePayload(
    senderUid: String,
    senderName: String,
    senderPhotoUrl: String?,
    type: String,
    text: String,
    replyToAuthor: String?,
    replyToExcerpt: String?,
    timestampMs: Long
): Map<String, Any> = mapOf(
    "senderUid" to senderUid,
    "senderName" to cleanFirestoreString(senderName, "Pengguna", 60),
    "senderPhotoUrl" to sanitizeAvatarPhotoUrl(senderPhotoUrl),
    "type" to type,
    "text" to cleanFirestoreString(text, "...", 400),
    "replyToAuthor" to replyToAuthor?.trim()?.take(60)?.takeIf { it.isNotEmpty() },
    "replyToExcerpt" to replyToExcerpt?.trim()?.take(160)?.takeIf { it.isNotEmpty() },
    "timestampMs" to timestampMs.coerceAtLeast(0L),
    "createdAt" to FieldValue.serverTimestamp()
).filterValues { it != null }.mapValues { it.value!! }

internal fun buildNobarInvitationPayload(
    roomId: String,
    roomCode: String,
    roomTitle: String,
    animeTitle: String,
    fromUid: String,
    fromName: String,
    toUid: String
): Map<String, Any> = mapOf(
    "roomId" to roomId,
    "roomCode" to roomCode.uppercase().take(16),
    "roomTitle" to cleanFirestoreString(roomTitle, "Nobar Room", 80),
    "animeTitle" to cleanFirestoreString(animeTitle, "Anime", 300),
    "fromUid" to fromUid,
    "fromName" to cleanFirestoreString(fromName, "Host", 60),
    "toUid" to toUid,
    "status" to "PENDING",
    "createdAt" to FieldValue.serverTimestamp(),
    "updatedAt" to FieldValue.serverTimestamp()
)
