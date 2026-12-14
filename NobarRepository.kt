package com.example.data.repository

import android.content.Context
import android.util.Log
import com.example.data.remote.AccountAuthHelper
import com.example.data.remote.OperationType
import com.example.data.remote.buildNobarInvitationPayload
import com.example.data.remote.buildNobarMessagePayload
import com.example.data.remote.buildNobarParticipantPayload
import com.example.data.remote.buildNobarRoomCodePayload
import com.example.data.remote.buildNobarRoomCreatePayload
import com.example.data.remote.handleFirestoreError
import com.example.domain.model.Anime
import com.example.domain.model.Episode
import com.example.domain.model.LevelSystem
import com.example.domain.model.NobarInvitation
import com.example.domain.model.NobarInviteStatus
import com.example.domain.model.NobarMessage
import com.example.domain.model.NobarMessageType
import com.example.domain.model.NobarParticipant
import com.example.domain.model.NobarPrivacy
import com.example.domain.model.NobarRole
import com.example.domain.model.NobarRoom
import com.example.domain.model.NobarRoomStatus
import com.example.domain.model.RoomCodeGenerator
import com.example.domain.model.UserPublicProfile
import com.example.domain.model.XpSourceType
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.ListenerRegistration
import com.google.firebase.firestore.Query
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.tasks.await
import java.util.Locale
import java.util.UUID

class NobarRepository(
    private val context: Context,
    private val accountProfileRepository: AccountProfileRepository,
    private val injectedDb: FirebaseFirestore? = null
) {
    private val repoScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private var activeUid: String? = null
    private var publicRoomsListener: ListenerRegistration? = null
    private var participantRoomsListener: ListenerRegistration? = null
    private var hostedRoomsListener: ListenerRegistration? = null
    private var invitesListener: ListenerRegistration? = null

    private val publicRoomsMap = LinkedHashMap<String, NobarRoom>()
    private val participantRoomsMap = LinkedHashMap<String, NobarRoom>()
    private val hostedRoomsMap = LinkedHashMap<String, NobarRoom>()

    private val _allRooms = MutableStateFlow<List<NobarRoom>>(emptyList())
    val allRooms: StateFlow<List<NobarRoom>> = _allRooms.asStateFlow()

    private val _incomingInvitations = MutableStateFlow<List<NobarInvitation>>(emptyList())
    val incomingInvitations: StateFlow<List<NobarInvitation>> = _incomingInvitations.asStateFlow()

    private fun dbOrNull(): FirebaseFirestore? =
        injectedDb ?: AccountAuthHelper.resolveFirestore(context)

    @Synchronized
    private fun publishMergedRooms() {
        val merged = LinkedHashMap<String, NobarRoom>()
        publicRoomsMap.values.forEach { merged[it.id] = it }
        participantRoomsMap.values.forEach { merged[it.id] = it }
        hostedRoomsMap.values.forEach { merged[it.id] = it }
        _allRooms.value = merged.values.sortedByDescending { it.updatedAtMs }
    }

    fun startSyncForUser(uid: String) {
        if (uid.isBlank()) return
        if (activeUid == uid && publicRoomsListener != null) return
        stopSync()
        activeUid = uid

        val db = dbOrNull() ?: return

        publicRoomsListener = db.collection("nobar_rooms")
            .whereEqualTo("privacy", "PUBLIC")
            .limit(50)
            .addSnapshotListener { snap, err ->
                if (err != null) {
                    handleFirestoreError(err, OperationType.LIST, "nobar_rooms")
                    Log.w(TAG, "public nobar_rooms listener error: ${err.code}")
                    return@addSnapshotListener
                }
                synchronized(this) {
                    publicRoomsMap.clear()
                    snap?.documents?.mapNotNull { it.toNobarRoom() }?.forEach { publicRoomsMap[it.id] = it }
                    publishMergedRooms()
                }
            }

        participantRoomsListener = db.collection("nobar_rooms")
            .whereArrayContains("participantUids", uid)
            .limit(30)
            .addSnapshotListener { snap, err ->
                if (err != null) {
                    handleFirestoreError(err, OperationType.LIST, "nobar_rooms")
                    Log.w(TAG, "participant nobar_rooms listener error: ${err.code}")
                    return@addSnapshotListener
                }
                synchronized(this) {
                    participantRoomsMap.clear()
                    snap?.documents?.mapNotNull { it.toNobarRoom() }?.forEach { participantRoomsMap[it.id] = it }
                    publishMergedRooms()
                }
            }

        hostedRoomsListener = db.collection("nobar_rooms")
            .whereEqualTo("hostUid", uid)
            .limit(20)
            .addSnapshotListener { snap, err ->
                if (err != null) {
                    handleFirestoreError(err, OperationType.LIST, "nobar_rooms")
                    Log.w(TAG, "hosted nobar_rooms listener error: ${err.code}")
                    return@addSnapshotListener
                }
                synchronized(this) {
                    hostedRoomsMap.clear()
                    snap?.documents?.mapNotNull { it.toNobarRoom() }?.forEach { hostedRoomsMap[it.id] = it }
                    publishMergedRooms()
                }
            }

        invitesListener = db.collection("nobar_invitations")
            .whereEqualTo("toUid", uid)
            .limit(40)
            .addSnapshotListener { snap, err ->
                if (err != null) {
                    handleFirestoreError(err, OperationType.LIST, "nobar_invitations")
                    Log.w(TAG, "nobar_invitations listener error: ${err.code}")
                    return@addSnapshotListener
                }
                _incomingInvitations.value = snap?.documents
                    ?.mapNotNull { it.toNobarInvitation() }
                    ?.filter { it.status == NobarInviteStatus.PENDING }
                    ?.sortedByDescending { it.createdAtMs }
                    .orEmpty()
            }
    }

    fun stopSync() {
        activeUid = null
        publicRoomsListener?.remove()
        publicRoomsListener = null
        participantRoomsListener?.remove()
        participantRoomsListener = null
        hostedRoomsListener?.remove()
        hostedRoomsListener = null
        invitesListener?.remove()
        invitesListener = null
        synchronized(this) {
            publicRoomsMap.clear()
            participantRoomsMap.clear()
            hostedRoomsMap.clear()
        }
        _allRooms.value = emptyList()
        _incomingInvitations.value = emptyList()
    }

    fun observeRoom(roomId: String): Flow<NobarRoom?> {
        val db = dbOrNull() ?: return flowOf(null)
        return callbackFlow {
            val reg = db.collection("nobar_rooms").document(roomId)
                .addSnapshotListener { snap, err ->
                    if (err != null) {
                        handleFirestoreError(err, OperationType.GET, "nobar_rooms/$roomId")
                        return@addSnapshotListener
                    }
                    trySend(snap?.toNobarRoom())
                }
            awaitClose { reg.remove() }
        }
    }

    fun observeParticipants(roomId: String): Flow<List<NobarParticipant>> {
        val db = dbOrNull() ?: return flowOf(emptyList())
        return callbackFlow {
            val reg = db.collection("nobar_rooms").document(roomId)
                .collection("participants")
                .addSnapshotListener { snap, err ->
                    if (err != null) {
                        handleFirestoreError(err, OperationType.LIST, "nobar_rooms/$roomId/participants")
                        return@addSnapshotListener
                    }
                    val list = snap?.documents
                        ?.mapNotNull { it.toNobarParticipant() }
                        ?.sortedWith(
                            compareBy<NobarParticipant> {
                                when (it.role) {
                                    NobarRole.HOST -> 0
                                    NobarRole.CO_HOST -> 1
                                    NobarRole.MEMBER -> 2
                                }
                            }.thenBy { it.joinedAtMs }
                        )
                        .orEmpty()
                    trySend(list)
                }
            awaitClose { reg.remove() }
        }
    }

    fun observeMessages(roomId: String): Flow<List<NobarMessage>> {
        val db = dbOrNull() ?: return flowOf(emptyList())
        return callbackFlow {
            val reg = db.collection("nobar_rooms").document(roomId)
                .collection("messages")
                .orderBy("timestampMs", Query.Direction.ASCENDING)
                .limitToLast(120)
                .addSnapshotListener { snap, err ->
                    if (err != null) {
                        handleFirestoreError(err, OperationType.LIST, "nobar_rooms/$roomId/messages")
                        return@addSnapshotListener
                    }
                    val list = snap?.documents
                        ?.mapNotNull { it.toNobarMessage() }
                        ?.sortedBy { it.timestampMs }
                        .orEmpty()
                    trySend(list)
                }
            awaitClose { reg.remove() }
        }
    }

    suspend fun createRoom(
        title: String,
        subtitle: String,
        anime: Anime,
        episode: Episode,
        quality: String,
        privacy: NobarPrivacy,
        maxParticipants: Int = 8
    ): Result<NobarRoom> {
        val me = accountProfileRepository.ownProfile.value
            ?: return Result.failure(IllegalStateException("Profil akun belum siap."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))

        val roomId = "room_${UUID.randomUUID().toString().replace("-", "").take(16)}"
        val roomCode = RoomCodeGenerator.generate("$roomId:${System.currentTimeMillis()}")
        val nowMs = System.currentTimeMillis()
        val roomTitle = title.trim().ifEmpty { anime.title }.take(80)
        val roomSubtitle = subtitle.trim().ifEmpty { "Bersama teman-teman!" }.take(140)

        return try {
            val batch = db.batch()
            val roomRef = db.collection("nobar_rooms").document(roomId)
            batch.set(
                roomRef,
                buildNobarRoomCreatePayload(
                    roomCode = roomCode,
                    title = roomTitle,
                    subtitle = roomSubtitle,
                    hostUid = me.userId,
                    hostName = me.displayName,
                    hostPhotoUrl = me.photoUrl,
                    animeId = anime.id,
                    animeTitle = anime.title,
                    posterUrl = anime.posterUrl,
                    posterResName = anime.posterResName,
                    sourceSlug = anime.sourceId.apiSlug,
                    episodeId = episode.id,
                    episodeNumber = episode.number,
                    episodeTitle = episode.title,
                    quality = quality,
                    privacy = privacy.raw,
                    maxParticipants = maxParticipants
                )
            )
            batch.set(
                db.collection("nobar_room_codes").document(roomCode),
                buildNobarRoomCodePayload(
                    roomId = roomId,
                    roomCode = roomCode,
                    hostUid = me.userId,
                    privacy = privacy.raw
                )
            )
            batch.set(
                roomRef.collection("participants").document(me.userId),
                buildNobarParticipantPayload(
                    userId = me.userId,
                    displayName = me.displayName,
                    photoUrl = me.photoUrl,
                    role = NobarRole.HOST.raw,
                    muted = false,
                    joinedAtMs = nowMs
                )
            )
            batch.set(
                roomRef.collection("messages").document("sys_${UUID.randomUUID().toString().take(8)}"),
                buildNobarMessagePayload(
                    senderUid = me.userId,
                    senderName = me.displayName,
                    senderPhotoUrl = me.photoUrl,
                    type = NobarMessageType.SYSTEM.raw,
                    text = "${me.displayName} membuat room Nobar (${anime.title} Ep ${episode.number})",
                    replyToAuthor = null,
                    replyToExcerpt = null,
                    timestampMs = nowMs
                )
            )
            batch.commit().await()

            repoScope.launch {
                accountProfileRepository.incrementNobarCount(me.userId)
                accountProfileRepository.awardXpIfEligible(
                    claimKey = "nobar_host_$roomId",
                    sourceType = XpSourceType.NOBAR_SESSION,
                    requestedAmount = LevelSystem.XP_NOBAR_SESSION,
                    activityTitle = "Host Nobar: $roomTitle",
                    activitySubtitle = "${anime.title} • Ep ${episode.number}",
                    animeId = anime.id
                )
            }

            Result.success(
                NobarRoom(
                    id = roomId,
                    roomCode = roomCode,
                    title = roomTitle,
                    subtitle = roomSubtitle,
                    hostUid = me.userId,
                    hostName = me.displayName,
                    hostPhotoUrl = me.photoUrl,
                    animeId = anime.id,
                    animeTitle = anime.title,
                    posterUrl = anime.posterUrl,
                    posterResName = anime.posterResName,
                    sourceSlug = anime.sourceId.apiSlug,
                    episodeId = episode.id,
                    episodeNumber = episode.number,
                    episodeTitle = episode.title,
                    quality = quality,
                    privacy = privacy,
                    status = NobarRoomStatus.LIVE,
                    locked = false,
                    maxParticipants = maxParticipants,
                    participantCount = 1,
                    participantUids = listOf(me.userId),
                    invitedUids = emptyList(),
                    playbackPositionMs = 0L,
                    playing = true,
                    createdAtMs = nowMs,
                    updatedAtMs = nowMs
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun joinRoomByCode(codeRaw: String): Result<NobarRoom> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        val code = codeRaw.trim().uppercase(Locale.ROOT)
        if (!Regex("^[A-Z0-9]{4,16}$").matches(code)) {
            return Result.failure(IllegalArgumentException("Kode room harus 4–16 huruf/angka."))
        }
        return try {
            val codeSnap = db.collection("nobar_room_codes").document(code).get().await()
            if (codeSnap.exists()) {
                val status = codeSnap.getString("status")
                if (status != "LIVE") {
                    return Result.failure(IllegalStateException("Room dengan kode \"$code\" sudah selesai."))
                }
                val targetRoomId = codeSnap.getString("roomId")?.takeIf { it.isNotBlank() }
                    ?: return Result.failure(NoSuchElementException("Room dengan kode \"$code\" tidak ditemukan."))
                return joinRoomById(targetRoomId, fromRoomCode = true)
            }

            // Fallback for legacy PUBLIC rooms created before nobar_room_codes index existed
            val snap = db.collection("nobar_rooms")
                .whereEqualTo("roomCode", code)
                .whereEqualTo("privacy", "PUBLIC")
                .limit(3)
                .get()
                .await()
            val room = snap.documents
                .mapNotNull { it.toNobarRoom() }
                .firstOrNull { it.status == NobarRoomStatus.LIVE }
                ?: return Result.failure(NoSuchElementException("Room dengan kode \"$code\" tidak ditemukan atau sudah selesai."))
            joinRoomById(room.id, fromRoomCode = true)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.GET, "nobar_room_codes/$code")
            Result.failure(e)
        }
    }

    suspend fun joinRoomById(roomId: String, fromRoomCode: Boolean = false): Result<NobarRoom> {
        val me = accountProfileRepository.ownProfile.value
            ?: return Result.failure(IllegalStateException("Profil akun belum siap."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        val roomRef = db.collection("nobar_rooms").document(roomId)
        val participantRef = roomRef.collection("participants").document(me.userId)
        val nowMs = System.currentTimeMillis()

        return try {
            val roomSnap = try {
                roomRef.get().await()
            } catch (e: FirebaseFirestoreException) {
                if (e.code == FirebaseFirestoreException.Code.PERMISSION_DENIED && fromRoomCode) {
                    // Private room joined via exact roomCode: attempt atomic join directly
                    val batch = db.batch()
                    batch.set(
                        participantRef,
                        buildNobarParticipantPayload(
                            userId = me.userId,
                            displayName = me.displayName,
                            photoUrl = me.photoUrl,
                            role = NobarRole.MEMBER.raw,
                            muted = false,
                            joinedAtMs = nowMs
                        )
                    )
                    batch.update(
                        roomRef,
                        mapOf(
                            "participantUids" to FieldValue.arrayUnion(me.userId),
                            "participantCount" to FieldValue.increment(1L),
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    )
                    batch.set(
                        roomRef.collection("messages").document("sys_${UUID.randomUUID().toString().take(8)}"),
                        buildNobarMessagePayload(
                            senderUid = me.userId,
                            senderName = me.displayName,
                            senderPhotoUrl = me.photoUrl,
                            type = NobarMessageType.SYSTEM.raw,
                            text = "${me.displayName} bergabung ke Nobar",
                            replyToAuthor = null,
                            replyToExcerpt = null,
                            timestampMs = nowMs
                        )
                    )
                    try {
                        batch.commit().await()
                    } catch (commitErr: Exception) {
                        handleFirestoreError(commitErr, OperationType.WRITE, "nobar_rooms/$roomId")
                        return Result.failure(
                            IllegalStateException("Tidak dapat bergabung: room privat ini sedang dikunci, penuh, atau sudah berakhir.")
                        )
                    }
                    val joinedRoom = roomRef.get().await().toNobarRoom()
                        ?: return Result.failure(NoSuchElementException("Room Nobar tidak ditemukan."))
                    repoScope.launch {
                        accountProfileRepository.incrementNobarCount(me.userId)
                        accountProfileRepository.awardXpIfEligible(
                            claimKey = "nobar_join_$roomId",
                            sourceType = XpSourceType.NOBAR_SESSION,
                            requestedAmount = 20,
                            activityTitle = "Gabung Nobar: ${joinedRoom.title}",
                            activitySubtitle = "${joinedRoom.animeTitle} • Ep ${joinedRoom.episodeNumber}",
                            animeId = joinedRoom.animeId
                        )
                    }
                    return Result.success(joinedRoom)
                }
                handleFirestoreError(e, OperationType.GET, "nobar_rooms/$roomId")
                return Result.failure(
                    if (e.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                        IllegalStateException("Room privat hanya dapat diakses melalui kode room atau undangan.")
                    } else {
                        e
                    }
                )
            }

            val room = roomSnap.toNobarRoom()
                ?: return Result.failure(NoSuchElementException("Room Nobar tidak ditemukan."))
            if (room.status != NobarRoomStatus.LIVE) {
                return Result.failure(IllegalStateException("Sesi Nobar ini sudah berakhir."))
            }
            val existingPart = runCatching { participantRef.get().await() }.getOrNull()
            val inParticipantUids = me.userId in room.participantUids
            if (existingPart != null && existingPart.exists() && (inParticipantUids || room.hostUid == me.userId)) {
                return Result.success(room)
            }
            if (room.locked && room.hostUid != me.userId) {
                return Result.failure(IllegalStateException("Room sedang dikunci oleh Host."))
            }
            if (room.participantCount >= room.maxParticipants && room.hostUid != me.userId && !inParticipantUids) {
                return Result.failure(IllegalStateException("Kapasitas room sudah penuh (${room.maxParticipants}/${room.maxParticipants})."))
            }

            val batch = db.batch()
            if (existingPart == null || !existingPart.exists()) {
                batch.set(
                    participantRef,
                    buildNobarParticipantPayload(
                        userId = me.userId,
                        displayName = me.displayName,
                        photoUrl = me.photoUrl,
                        role = if (room.hostUid == me.userId) NobarRole.HOST.raw
                        else if (room.coHostUid == me.userId) NobarRole.CO_HOST.raw
                        else NobarRole.MEMBER.raw,
                        muted = false,
                        joinedAtMs = nowMs
                    )
                )
            }
            if (!inParticipantUids && room.hostUid != me.userId) {
                batch.update(
                    roomRef,
                    mapOf(
                        "participantUids" to FieldValue.arrayUnion(me.userId),
                        "participantCount" to FieldValue.increment(1L),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                )
                batch.set(
                    roomRef.collection("messages").document("sys_${UUID.randomUUID().toString().take(8)}"),
                    buildNobarMessagePayload(
                        senderUid = me.userId,
                        senderName = me.displayName,
                        senderPhotoUrl = me.photoUrl,
                        type = NobarMessageType.SYSTEM.raw,
                        text = "${me.displayName} bergabung ke Nobar",
                        replyToAuthor = null,
                        replyToExcerpt = null,
                        timestampMs = nowMs
                    )
                )
            }
            batch.commit().await()

            repoScope.launch {
                accountProfileRepository.incrementNobarCount(me.userId)
                accountProfileRepository.awardXpIfEligible(
                    claimKey = "nobar_join_$roomId",
                    sourceType = XpSourceType.NOBAR_SESSION,
                    requestedAmount = 20,
                    activityTitle = "Gabung Nobar: ${room.title}",
                    activitySubtitle = "${room.animeTitle} • Ep ${room.episodeNumber}",
                    animeId = room.animeId
                )
            }
            val updatedUids = if (inParticipantUids) room.participantUids else room.participantUids + me.userId
            val updatedCount = if (inParticipantUids || room.hostUid == me.userId) room.participantCount else (room.participantCount + 1).coerceAtMost(room.maxParticipants)
            Result.success(room.copy(participantCount = updatedCount, participantUids = updatedUids))
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun leaveRoom(roomId: String): Result<Unit> {
        val me = accountProfileRepository.ownProfile.value ?: return Result.success(Unit)
        val db = dbOrNull() ?: return Result.success(Unit)
        return try {
            val roomRef = db.collection("nobar_rooms").document(roomId)
            val snap = roomRef.get().await()
            val room = snap.toNobarRoom() ?: return Result.success(Unit)
            val batch = db.batch()
            batch.delete(roomRef.collection("participants").document(me.userId))
            if (room.status == NobarRoomStatus.LIVE && me.userId in room.participantUids) {
                batch.update(
                    roomRef,
                    mapOf(
                        "participantUids" to FieldValue.arrayRemove(me.userId),
                        "participantCount" to (room.participantCount - 1).coerceAtLeast(0),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                )
            }
            batch.commit().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun endRoom(roomId: String): Result<Unit> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            val roomRef = db.collection("nobar_rooms").document(roomId)
            val roomSnap = roomRef.get().await()
            val roomCode = roomSnap.getString("roomCode")?.trim()?.uppercase(Locale.ROOT)
            val batch = db.batch()
            batch.update(
                roomRef,
                mapOf(
                    "status" to NobarRoomStatus.ENDED.raw,
                    "playing" to false,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            )
            if (!roomCode.isNullOrBlank()) {
                val codeRef = db.collection("nobar_room_codes").document(roomCode)
                val codeExists = runCatching { codeRef.get().await().exists() }.getOrDefault(false)
                if (codeExists) {
                    batch.update(
                        codeRef,
                        mapOf(
                            "status" to NobarRoomStatus.ENDED.raw,
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    )
                }
            }
            batch.commit().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun sendMessage(
        roomId: String,
        text: String,
        type: NobarMessageType = NobarMessageType.CHAT,
        replyToAuthor: String? = null,
        replyToExcerpt: String? = null
    ): Result<Unit> {
        val me = accountProfileRepository.ownProfile.value
            ?: return Result.failure(IllegalStateException("Profil belum siap."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        val clean = text.trim()
        if (clean.isEmpty()) return Result.success(Unit)
        return try {
            db.collection("nobar_rooms").document(roomId)
                .collection("messages")
                .document("msg_${UUID.randomUUID().toString().take(12)}")
                .set(
                    buildNobarMessagePayload(
                        senderUid = me.userId,
                        senderName = me.displayName,
                        senderPhotoUrl = me.photoUrl,
                        type = type.raw,
                        text = clean,
                        replyToAuthor = replyToAuthor,
                        replyToExcerpt = replyToExcerpt,
                        timestampMs = System.currentTimeMillis()
                    )
                )
                .await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "nobar_rooms/$roomId/messages")
            Result.failure(e)
        }
    }

    suspend fun toggleMuteSelf(roomId: String, muted: Boolean): Result<Unit> {
        val myUid = activeUid ?: return Result.failure(IllegalStateException("Belum login."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            db.collection("nobar_rooms").document(roomId)
                .collection("participants").document(myUid)
                .update(mapOf("muted" to muted, "updatedAt" to FieldValue.serverTimestamp()))
                .await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "nobar_rooms/$roomId/participants/$myUid")
            Result.failure(e)
        }
    }

    suspend fun toggleRoomLock(roomId: String, locked: Boolean): Result<Unit> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            db.collection("nobar_rooms").document(roomId)
                .update(mapOf("locked" to locked, "updatedAt" to FieldValue.serverTimestamp()))
                .await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun updatePlaybackState(roomId: String, playing: Boolean, positionMs: Long): Result<Unit> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            db.collection("nobar_rooms").document(roomId)
                .update(
                    mapOf(
                        "playing" to playing,
                        "playbackPositionMs" to positionMs.coerceIn(0L, 86_400_000L),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                )
                .await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun updateQuality(roomId: String, quality: String): Result<Unit> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            db.collection("nobar_rooms").document(roomId)
                .update(mapOf("quality" to quality.take(20), "updatedAt" to FieldValue.serverTimestamp()))
                .await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun promoteCoHost(roomId: String, participant: NobarParticipant): Result<Unit> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            val roomRef = db.collection("nobar_rooms").document(roomId)
            val roomSnap = roomRef.get().await()
            val room = roomSnap.toNobarRoom()
                ?: return Result.failure(NoSuchElementException("Room Nobar tidak ditemukan."))
            val oldCoHostUid = room.coHostUid
            val batch = db.batch()
            batch.update(
                roomRef,
                mapOf(
                    "coHostUid" to participant.userId,
                    "coHostName" to participant.displayName,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            )
            if (!oldCoHostUid.isNullOrBlank() && oldCoHostUid != participant.userId && oldCoHostUid != room.hostUid) {
                val oldCoHostRef = roomRef.collection("participants").document(oldCoHostUid)
                val oldExists = runCatching { oldCoHostRef.get().await().exists() }.getOrDefault(false)
                if (oldExists) {
                    batch.update(
                        oldCoHostRef,
                        mapOf(
                            "role" to NobarRole.MEMBER.raw,
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    )
                }
            }
            batch.update(
                roomRef.collection("participants").document(participant.userId),
                mapOf(
                    "role" to NobarRole.CO_HOST.raw,
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            )
            batch.commit().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "nobar_rooms/$roomId")
            Result.failure(e)
        }
    }

    suspend fun inviteFriend(room: NobarRoom, friend: UserPublicProfile): Result<String> {
        val me = accountProfileRepository.ownProfile.value
            ?: return Result.failure(IllegalStateException("Profil belum siap."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        val inviteId = "${room.id}__${friend.userId}"
        return try {
            val ref = db.collection("nobar_invitations").document(inviteId)
            val roomRef = db.collection("nobar_rooms").document(room.id)
            val existing = runCatching { ref.get().await() }.getOrNull()
            val batch = db.batch()
            if (existing != null && existing.exists()) {
                batch.update(ref, mapOf("status" to "PENDING", "updatedAt" to FieldValue.serverTimestamp()))
            } else {
                batch.set(
                    ref,
                    buildNobarInvitationPayload(
                        roomId = room.id,
                        roomCode = room.roomCode,
                        roomTitle = room.title,
                        animeTitle = room.animeTitle,
                        fromUid = me.userId,
                        fromName = me.displayName,
                        toUid = friend.userId
                    )
                )
            }
            if (friend.userId !in room.invitedUids) {
                batch.update(
                    roomRef,
                    mapOf(
                        "invitedUids" to FieldValue.arrayUnion(friend.userId),
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                )
            }
            batch.commit().await()
            Result.success("Undangan Nobar dikirim ke ${friend.displayName}.")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "nobar_invitations/$inviteId")
            Result.failure(e)
        }
    }

    suspend fun respondInvitation(invite: NobarInvitation, accept: Boolean): Result<NobarRoom?> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            if (accept) {
                val room = joinRoomById(invite.roomId).getOrThrow()
                db.collection("nobar_invitations").document(invite.id)
                    .update(
                        mapOf(
                            "status" to "ACCEPTED",
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    )
                    .await()
                Result.success(room)
            } else {
                db.collection("nobar_invitations").document(invite.id)
                    .update(
                        mapOf(
                            "status" to "DECLINED",
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    )
                    .await()
                Result.success(null)
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "nobar_invitations/${invite.id}")
            Result.failure(e)
        }
    }

    companion object {
        private const val TAG = "NobarRepo"
    }
}

internal fun DocumentSnapshot.toNobarRoom(): NobarRoom? {
    if (!exists()) return null
    val title = getString("title")?.takeIf { it.isNotBlank() } ?: return null
    val roomCode = getString("roomCode")?.takeIf { it.isNotBlank() } ?: return null
    return NobarRoom(
        id = id,
        roomCode = roomCode,
        title = title,
        subtitle = getString("subtitle").orEmpty(),
        hostUid = getString("hostUid").orEmpty(),
        hostName = getString("hostName") ?: "Host",
        hostPhotoUrl = getString("hostPhotoUrl"),
        coHostUid = getString("coHostUid"),
        coHostName = getString("coHostName"),
        animeId = getString("animeId").orEmpty(),
        animeTitle = getString("animeTitle") ?: title,
        posterUrl = getString("posterUrl"),
        posterResName = getString("posterResName") ?: "img_poster_astral_blade",
        sourceSlug = getString("sourceSlug") ?: "animeindo",
        episodeId = getString("episodeId").orEmpty(),
        episodeNumber = (getLong("episodeNumber") ?: 1L).toInt(),
        episodeTitle = getString("episodeTitle").orEmpty(),
        quality = getString("quality") ?: "720p",
        privacy = NobarPrivacy.fromRaw(getString("privacy")),
        status = NobarRoomStatus.fromRaw(getString("status")),
        locked = getBoolean("locked") == true,
        maxParticipants = (getLong("maxParticipants") ?: 8L).toInt(),
        participantCount = (getLong("participantCount") ?: 1L).toInt(),
        participantUids = (get("participantUids") as? List<*>)?.mapNotNull { it as? String }.orEmpty(),
        invitedUids = (get("invitedUids") as? List<*>)?.mapNotNull { it as? String }.orEmpty(),
        playbackPositionMs = getLong("playbackPositionMs") ?: 0L,
        playing = getBoolean("playing") != false,
        createdAtMs = getTimestamp("createdAt")?.toDate()?.time ?: 0L,
        updatedAtMs = getTimestamp("updatedAt")?.toDate()?.time ?: 0L
    )
}

internal fun DocumentSnapshot.toNobarParticipant(): NobarParticipant? {
    if (!exists()) return null
    val userId = getString("userId")?.takeIf { it.isNotBlank() } ?: id
    return NobarParticipant(
        userId = userId,
        displayName = getString("displayName") ?: "Anggota",
        photoUrl = getString("photoUrl"),
        role = NobarRole.fromRaw(getString("role")),
        muted = getBoolean("muted") == true,
        joinedAtMs = getLong("joinedAtMs") ?: 0L
    )
}

internal fun DocumentSnapshot.toNobarMessage(): NobarMessage? {
    if (!exists()) return null
    val text = getString("text")?.takeIf { it.isNotBlank() } ?: return null
    return NobarMessage(
        id = id,
        senderUid = getString("senderUid").orEmpty(),
        senderName = getString("senderName") ?: "Anggota",
        senderPhotoUrl = getString("senderPhotoUrl"),
        type = NobarMessageType.fromRaw(getString("type")),
        text = text,
        replyToAuthor = getString("replyToAuthor"),
        replyToExcerpt = getString("replyToExcerpt"),
        timestampMs = getLong("timestampMs") ?: getTimestamp("createdAt")?.toDate()?.time ?: 0L
    )
}

internal fun DocumentSnapshot.toNobarInvitation(): NobarInvitation? {
    if (!exists()) return null
    val roomId = getString("roomId")?.takeIf { it.isNotBlank() } ?: return null
    return NobarInvitation(
        id = id,
        roomId = roomId,
        roomCode = getString("roomCode").orEmpty(),
        roomTitle = getString("roomTitle") ?: "Room Nobar",
        animeTitle = getString("animeTitle") ?: "Anime",
        fromUid = getString("fromUid").orEmpty(),
        fromName = getString("fromName") ?: "Teman",
        toUid = getString("toUid").orEmpty(),
        status = NobarInviteStatus.fromRaw(getString("status")),
        createdAtMs = getTimestamp("createdAt")?.toDate()?.time ?: 0L
    )
}
