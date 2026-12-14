package com.example.data.repository

import android.content.Context
import android.util.Log
import com.example.data.remote.AccountAuthHelper
import com.example.data.remote.OperationType
import com.example.data.remote.buildFriendRequestCreatePayload
import com.example.data.remote.buildFriendshipCreatePayload
import com.example.data.remote.handleFirestoreError
import com.example.domain.model.ActivityType
import com.example.domain.model.FriendRequestItem
import com.example.domain.model.FriendRequestStatus
import com.example.domain.model.FriendSummary
import com.example.domain.model.LevelSystem
import com.example.domain.model.UserPublicProfile
import com.example.domain.model.XpSourceType
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.ListenerRegistration
import com.google.firebase.firestore.Query
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.launch
import kotlinx.coroutines.tasks.await
import java.util.Locale

class FriendsRepository(
    private val context: Context,
    private val accountProfileRepository: AccountProfileRepository,
    private val injectedDb: FirebaseFirestore? = null
) {
    private val repoScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private var activeUid: String? = null
    private var incomingListener: ListenerRegistration? = null
    private var outgoingListener: ListenerRegistration? = null
    private var friendshipsListener: ListenerRegistration? = null
    private val friendProfileListeners = mutableMapOf<String, ListenerRegistration>()
    private val friendProfileCache = mutableMapOf<String, UserPublicProfile>()
    private var currentFriendshipDocs: List<Pair<String, Pair<String, Long>>> = emptyList()

    private val _incomingRequests = MutableStateFlow<List<FriendRequestItem>>(emptyList())
    val incomingRequests: StateFlow<List<FriendRequestItem>> = _incomingRequests.asStateFlow()

    private val _outgoingRequests = MutableStateFlow<List<FriendRequestItem>>(emptyList())
    val outgoingRequests: StateFlow<List<FriendRequestItem>> = _outgoingRequests.asStateFlow()

    private val _friends = MutableStateFlow<List<FriendSummary>>(emptyList())
    val friends: StateFlow<List<FriendSummary>> = _friends.asStateFlow()

    private fun dbOrNull(): FirebaseFirestore? =
        injectedDb ?: AccountAuthHelper.resolveFirestore(context)

    fun startSyncForUser(uid: String) {
        if (uid.isBlank()) return
        if (activeUid == uid && friendshipsListener != null) return
        stopSync()
        activeUid = uid

        val db = dbOrNull() ?: return

        incomingListener = db.collection("friend_requests")
            .whereEqualTo("toUid", uid)
            .whereEqualTo("status", "PENDING")
            .addSnapshotListener { snap, err ->
                if (err != null) {
                    Log.w(TAG, "incoming friend_requests listener error: ${err.code}")
                    return@addSnapshotListener
                }
                _incomingRequests.value = snap?.documents
                    ?.mapNotNull { it.toFriendRequestItem() }
                    ?.sortedByDescending { it.updatedAtMs }
                    .orEmpty()
            }

        outgoingListener = db.collection("friend_requests")
            .whereEqualTo("fromUid", uid)
            .whereEqualTo("status", "PENDING")
            .addSnapshotListener { snap, err ->
                if (err != null) {
                    Log.w(TAG, "outgoing friend_requests listener error: ${err.code}")
                    return@addSnapshotListener
                }
                _outgoingRequests.value = snap?.documents
                    ?.mapNotNull { it.toFriendRequestItem() }
                    ?.sortedByDescending { it.updatedAtMs }
                    .orEmpty()
            }

        friendshipsListener = db.collection("friendships")
            .whereArrayContains("userIds", uid)
            .addSnapshotListener { snap, err ->
                if (err != null) {
                    Log.w(TAG, "friendships listener error: ${err.code}")
                    return@addSnapshotListener
                }
                val docs = snap?.documents.orEmpty()
                val parsed = docs.mapNotNull { doc ->
                    @Suppress("UNCHECKED_CAST")
                    val ids = doc.get("userIds") as? List<String> ?: return@mapNotNull null
                    val otherUid = ids.firstOrNull { it != uid } ?: return@mapNotNull null
                    val since = doc.getTimestamp("createdAt")?.toDate()?.time ?: 0L
                    Triple(doc.id, otherUid, since)
                }
                currentFriendshipDocs = parsed.map { it.first to (it.second to it.third) }
                syncFriendProfileListeners(db, parsed.map { it.second }.toSet())
                rebuildFriendsList()
                repoScope.launch {
                    accountProfileRepository.syncFriendCount(parsed.size)
                }
            }
    }

    fun stopSync() {
        activeUid = null
        incomingListener?.remove()
        incomingListener = null
        outgoingListener?.remove()
        outgoingListener = null
        friendshipsListener?.remove()
        friendshipsListener = null
        friendProfileListeners.values.forEach { it.remove() }
        friendProfileListeners.clear()
        friendProfileCache.clear()
        currentFriendshipDocs = emptyList()
        _incomingRequests.value = emptyList()
        _outgoingRequests.value = emptyList()
        _friends.value = emptyList()
    }

    private fun syncFriendProfileListeners(db: FirebaseFirestore, friendUids: Set<String>) {
        val removed = friendProfileListeners.keys - friendUids
        removed.forEach { uid ->
            friendProfileListeners.remove(uid)?.remove()
            friendProfileCache.remove(uid)
        }
        val added = friendUids - friendProfileListeners.keys
        added.forEach { friendUid ->
            val reg = db.collection("public_profiles")
                .document(friendUid)
                .addSnapshotListener { snap, _ ->
                    val profile = snap?.toUserPublicProfile()
                    if (profile != null) {
                        friendProfileCache[friendUid] = profile
                        rebuildFriendsList()
                    }
                }
            friendProfileListeners[friendUid] = reg
        }
    }

    private fun rebuildFriendsList() {
        val items = currentFriendshipDocs.mapNotNull { (friendshipId, pair) ->
            val (otherUid, since) = pair
            val profile = friendProfileCache[otherUid] ?: return@mapNotNull null
            FriendSummary(friendshipId = friendshipId, profile = profile, sinceMs = since)
        }.sortedWith(
            compareByDescending<FriendSummary> { it.profile.isOnline }
                .thenBy { it.profile.displayNameLower }
        )
        _friends.value = items
    }

    suspend fun searchUsers(query: String): Result<List<UserPublicProfile>> {
        val myUid = activeUid ?: return Result.failure(IllegalStateException("Belum login."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        val q = query.trim().lowercase(Locale.ROOT)
        if (q.isEmpty()) return Result.success(emptyList())

        return try {
            val found = linkedMapOf<String, UserPublicProfile>()
            var lastQueryError: Throwable? = null
            var anySucceeded = false

            // Prefix & exact lookups on indexed single fields (no composite index required)
            listOf("accountId", "usernameLower", "displayNameLower").forEach { field ->
                runCatching {
                    db.collection("public_profiles")
                        .orderBy(field)
                        .startAt(q)
                        .endAt(q + "\uf8ff")
                        .limit(20)
                        .get()
                        .await()
                }.onSuccess { snap ->
                    anySucceeded = true
                    snap.documents.mapNotNull { it.toUserPublicProfile() }.forEach { p ->
                        if (p.userId != myUid) found[p.userId] = p
                    }
                }.onFailure { err ->
                    if (err is CancellationException) throw err
                    lastQueryError = err
                    handleFirestoreError(err, OperationType.LIST, "public_profiles")
                }
            }

            // Recent active profiles scan (substring match for mid-word queries)
            runCatching {
                db.collection("public_profiles")
                    .orderBy("lastSeenAt", Query.Direction.DESCENDING)
                    .limit(60)
                    .get()
                    .await()
            }.onSuccess { batch ->
                anySucceeded = true
                batch.documents.mapNotNull { it.toUserPublicProfile() }.forEach { p ->
                    if (p.userId != myUid) {
                        val matches = p.usernameLower.contains(q) ||
                            p.displayNameLower.contains(q) ||
                            p.accountId.lowercase(Locale.ROOT).contains(q)
                        if (matches) found[p.userId] = p
                    }
                }
            }.onFailure { err ->
                if (err is CancellationException) throw err
                lastQueryError = err
                handleFirestoreError(err, OperationType.LIST, "public_profiles")
            }

            if (!anySucceeded && lastQueryError != null) {
                return Result.failure(lastQueryError!!)
            }

            Result.success(
                found.values.sortedWith(
                    compareByDescending<UserPublicProfile> {
                        it.accountId.equals(q, ignoreCase = true) ||
                            it.usernameLower == q ||
                            it.displayNameLower == q
                    }.thenByDescending { it.isOnline }
                )
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.LIST, "public_profiles")
            Result.failure(e)
        }
    }

    suspend fun sendFriendRequest(target: UserPublicProfile): Result<String> {
        val me = accountProfileRepository.ownProfile.value
            ?: return Result.failure(IllegalStateException("Profil akun belum siap."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        if (target.userId == me.userId) {
            return Result.failure(IllegalArgumentException("Tidak bisa menambahkan diri sendiri sebagai teman."))
        }

        return try {
            // Check if already friends
            val friendshipId = listOf(me.userId, target.userId).sorted().joinToString("__")
            val existingFriendship = db.collection("friendships").document(friendshipId).get().await()
            if (existingFriendship.exists()) {
                return Result.failure(IllegalStateException("${target.displayName} sudah ada di daftar temanmu."))
            }

            // Check if target already sent us a PENDING request -> accept automatically!
            val reverseReqId = "${target.userId}__${me.userId}"
            val reverseSnap = db.collection("friend_requests").document(reverseReqId).get().await()
            val reverseItem = reverseSnap.toFriendRequestItem()
            if (reverseItem != null && reverseItem.status == FriendRequestStatus.PENDING) {
                return acceptFriendRequest(reverseItem)
                    .map { "Permintaan dari ${target.displayName} diterima!" }
            }

            val reqId = "${me.userId}__${target.userId}"
            val reqRef = db.collection("friend_requests").document(reqId)
            val existing = reqRef.get().await()
            if (existing.exists()) {
                val status = existing.getString("status")
                if (status == "PENDING") {
                    return Result.failure(IllegalStateException("Permintaan pertemanan sudah dikirim."))
                }
                reqRef.update(
                    mapOf(
                        "status" to "PENDING",
                        "updatedAt" to FieldValue.serverTimestamp()
                    )
                ).await()
            } else {
                reqRef.set(
                    buildFriendRequestCreatePayload(
                        fromUid = me.userId,
                        fromUsername = me.displayName,
                        fromAccountId = me.accountId,
                        fromPhotoUrl = me.photoUrl,
                        fromLevel = me.level,
                        toUid = target.userId,
                        toUsername = target.displayName,
                        toAccountId = target.accountId,
                        toPhotoUrl = target.photoUrl,
                        toLevel = target.level
                    )
                ).await()
            }
            Result.success("Permintaan pertemanan dikirim ke ${target.displayName}.")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "friend_requests/${me.userId}__${target.userId}")
            Result.failure(e)
        }
    }

    suspend fun acceptFriendRequest(request: FriendRequestItem): Result<String> {
        val me = accountProfileRepository.ownProfile.value
            ?: return Result.failure(IllegalStateException("Profil akun belum siap."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        val friendshipId = listOf(request.fromUid, request.toUid).sorted().joinToString("__")
        return try {
            val batch = db.batch()
            batch.update(
                db.collection("friend_requests").document(request.id),
                mapOf(
                    "status" to "ACCEPTED",
                    "updatedAt" to FieldValue.serverTimestamp()
                )
            )
            batch.set(
                db.collection("friendships").document(friendshipId),
                buildFriendshipCreatePayload(request.fromUid, request.toUid, me.userId)
            )
            batch.commit().await()

            repoScope.launch {
                val xpAwarded = accountProfileRepository.awardXpIfEligible(
                    claimKey = "friend_$friendshipId",
                    sourceType = XpSourceType.FRIEND_MILESTONE,
                    requestedAmount = LevelSystem.XP_FRIEND_MILESTONE,
                    activityTitle = "Berteman dengan ${request.fromUsername}",
                    activitySubtitle = request.fromAccountId.takeIf { it.isNotBlank() }
                )
                if (!xpAwarded) {
                    accountProfileRepository.logActivity(
                        type = ActivityType.FRIEND_ADDED,
                        title = "Berteman dengan ${request.fromUsername}",
                        subtitle = request.fromAccountId.takeIf { it.isNotBlank() },
                        xpEarned = 0
                    )
                }
            }
            Result.success("${request.fromUsername} sekarang menjadi temanmu!")
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "friendships/$friendshipId")
            Result.failure(e)
        }
    }

    suspend fun rejectFriendRequest(request: FriendRequestItem): Result<Unit> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            db.collection("friend_requests").document(request.id)
                .update(mapOf("status" to "REJECTED", "updatedAt" to FieldValue.serverTimestamp()))
                .await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "friend_requests/${request.id}")
            Result.failure(e)
        }
    }

    suspend fun cancelFriendRequest(request: FriendRequestItem): Result<Unit> {
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        return try {
            db.collection("friend_requests").document(request.id)
                .update(mapOf("status" to "CANCELLED", "updatedAt" to FieldValue.serverTimestamp()))
                .await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "friend_requests/${request.id}")
            Result.failure(e)
        }
    }

    suspend fun removeFriend(friendUid: String): Result<Unit> {
        val myUid = activeUid ?: return Result.failure(IllegalStateException("Belum login."))
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))
        val friendshipId = listOf(myUid, friendUid).sorted().joinToString("__")
        return try {
            db.collection("friendships").document(friendshipId).delete().await()
            // Clean up any prior ACCEPTED friend_requests in either direction so re-adding works smoothly
            listOf("${myUid}__${friendUid}", "${friendUid}__${myUid}").forEach { reqId ->
                runCatching { db.collection("friend_requests").document(reqId).delete().await() }
            }
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, "friendships/$friendshipId")
            Result.failure(e)
        }
    }

    companion object {
        private const val TAG = "FriendsRepo"
    }
}

internal fun DocumentSnapshot.toFriendRequestItem(): FriendRequestItem? {
    if (!exists()) return null
    val fromUid = getString("fromUid")?.takeIf { it.isNotBlank() } ?: return null
    val toUid = getString("toUid")?.takeIf { it.isNotBlank() } ?: return null
    return FriendRequestItem(
        id = id,
        fromUid = fromUid,
        fromUsername = getString("fromUsername") ?: "User",
        fromAccountId = getString("fromAccountId").orEmpty(),
        fromPhotoUrl = getString("fromPhotoUrl"),
        fromLevel = (getLong("fromLevel") ?: 1L).toInt(),
        toUid = toUid,
        toUsername = getString("toUsername") ?: "User",
        toAccountId = getString("toAccountId").orEmpty(),
        toPhotoUrl = getString("toPhotoUrl"),
        toLevel = (getLong("toLevel") ?: 1L).toInt(),
        status = FriendRequestStatus.fromRaw(getString("status")),
        createdAtMs = getTimestamp("createdAt")?.toDate()?.time ?: 0L,
        updatedAtMs = getTimestamp("updatedAt")?.toDate()?.time ?: 0L
    )
}
