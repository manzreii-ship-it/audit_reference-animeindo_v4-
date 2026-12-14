package com.example.data.repository

import android.content.Context
import android.graphics.Bitmap
import android.graphics.BitmapFactory
import android.net.Uri
import android.util.Base64
import android.util.Log
import com.example.data.local.AnimeHubDao
import com.example.data.local.LocalProfileExtras
import com.example.data.local.PreferencesManager
import com.example.data.remote.AccountAuthHelper
import com.example.data.remote.OperationType
import com.example.data.remote.buildPublicProfileCreatePayload
import com.example.data.remote.buildPublicProfileEditPayload
import com.example.data.remote.buildUserActivityPayload
import com.example.data.remote.buildXpClaimPayload
import com.example.data.remote.firebaseAuthOrNull
import com.example.data.remote.handleFirestoreError
import com.example.data.remote.sanitizeAvatarPhotoUrl
import com.example.domain.model.AccountIdGenerator
import com.example.domain.model.ActivityType
import com.example.domain.model.LevelSystem
import com.example.domain.model.OnlineStatus
import com.example.domain.model.UserActivityItem
import com.example.domain.model.UserPublicProfile
import com.example.domain.model.XpSourceType
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.UserProfileChangeRequest
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.ListenerRegistration
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.launch
import kotlinx.coroutines.tasks.await
import java.io.ByteArrayOutputStream
import java.io.File
import java.io.FileOutputStream
import java.util.Locale
import java.util.UUID

class AccountProfileRepository(
    private val context: Context,
    private val dao: AnimeHubDao,
    private val preferencesManager: PreferencesManager,
    private val injectedDb: FirebaseFirestore? = null,
    private val injectedAuth: FirebaseAuth? = null
) {
    private val repoScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

    private var activeUid: String? = null
    private var collectorJob: Job? = null
    private var publicProfileListener: ListenerRegistration? = null
    private var privateUserListener: ListenerRegistration? = null
    private var activityListener: ListenerRegistration? = null

    private val rawPublicDoc = MutableStateFlow<DocumentSnapshot?>(null)
    private val rawPrivateUserDoc = MutableStateFlow<DocumentSnapshot?>(null)

    private val _ownProfile = MutableStateFlow<UserPublicProfile?>(null)
    val ownProfile: StateFlow<UserPublicProfile?> = _ownProfile.asStateFlow()

    private val _ownActivities = MutableStateFlow<List<UserActivityItem>>(emptyList())
    val ownActivities: StateFlow<List<UserActivityItem>> = _ownActivities.asStateFlow()

    private val _isSaving = MutableStateFlow(false)
    val isSaving: StateFlow<Boolean> = _isSaving.asStateFlow()

    private fun dbOrNull(): FirebaseFirestore? =
        injectedDb ?: AccountAuthHelper.resolveFirestore(context)

    private fun authOrNull(): FirebaseAuth? =
        injectedAuth ?: firebaseAuthOrNull(context)

    fun startSyncForUser(uid: String) {
        if (uid.isBlank()) return
        if (activeUid == uid && collectorJob?.isActive == true) return
        stopSync()
        activeUid = uid

        val db = dbOrNull()
        if (db != null) {
            publicProfileListener = db.collection("public_profiles")
                .document(uid)
                .addSnapshotListener { snap, err ->
                    if (err != null) {
                        Log.w(TAG, "public_profiles listener error: ${err.code}")
                        return@addSnapshotListener
                    }
                    rawPublicDoc.value = snap
                }

            privateUserListener = db.collection("users")
                .document(uid)
                .addSnapshotListener { snap, err ->
                    if (err != null) {
                        Log.w(TAG, "users listener error: ${err.code}")
                        return@addSnapshotListener
                    }
                    rawPrivateUserDoc.value = snap
                }

            activityListener = db.collection("user_activity")
                .whereEqualTo("userId", uid)
                .limit(40)
                .addSnapshotListener { snap, err ->
                    if (err != null) {
                        Log.w(TAG, "user_activity listener error: ${err.code}")
                        return@addSnapshotListener
                    }
                    val items = snap?.documents
                        ?.mapNotNull { it.toUserActivityItem() }
                        ?.sortedByDescending { it.timestampMs }
                        .orEmpty()
                    _ownActivities.value = items
                }
        }

        collectorJob = repoScope.launch {
            var initializedPublicDoc = false
            var lastSyncedStats: Pair<Int, Int>? = null
            combine(
                rawPublicDoc,
                rawPrivateUserDoc,
                dao.observeBookmarks(),
                dao.observeWatchHistory(),
                preferencesManager.localAvatarPathFlow(uid),
                preferencesManager.localProfileExtrasFlow(uid),
                preferencesManager.premiumPlanLabelFlow
            ) { values ->
                @Suppress("UNCHECKED_CAST")
                val pubSnap = values[0] as DocumentSnapshot?
                val usrSnap = values[1] as DocumentSnapshot?
                val bookmarks = values[2] as List<*>
                val history = values[3] as List<*>
                val localAvatar = values[4] as String?
                val localExtras = values[5] as LocalProfileExtras
                val premiumLabel = values[6] as String

                buildMergedOwnProfile(
                    uid = uid,
                    pubSnap = pubSnap,
                    usrSnap = usrSnap,
                    localAvatarPath = localAvatar?.takeIf { File(it).exists() },
                    localExtras = localExtras,
                    bookmarkCount = bookmarks.size,
                    historyCount = history.size,
                    premiumLabel = premiumLabel
                ) to (bookmarks.size to history.size)
            }.collect { (profile, localCounts) ->
                _ownProfile.value = profile
                val pubSnap = rawPublicDoc.value
                if (!initializedPublicDoc && pubSnap != null && !pubSnap.exists()) {
                    if (ensurePublicProfileDocument(profile)) {
                        initializedPublicDoc = true
                    }
                } else if (pubSnap != null && pubSnap.exists()) {
                    initializedPublicDoc = true
                    val remoteBm = (pubSnap.getLong("bookmarkCount") ?: 0L).toInt()
                    val remoteHist = (pubSnap.getLong("historyCount") ?: 0L).toInt()
                    val targetBm = maxOf(localCounts.first, remoteBm)
                    val targetHist = maxOf(localCounts.second, remoteHist)
                    if ((remoteBm != targetBm || remoteHist != targetHist) && lastSyncedStats != (targetBm to targetHist)) {
                        lastSyncedStats = targetBm to targetHist
                        syncLibraryCountsToCloud(uid, targetBm, targetHist)
                    }
                }
            }
        }

        repoScope.launch {
            setOnlineStatus(true)
        }
    }

    fun stopSync() {
        val prevUid = activeUid
        activeUid = null
        collectorJob?.cancel()
        collectorJob = null
        publicProfileListener?.remove()
        publicProfileListener = null
        privateUserListener?.remove()
        privateUserListener = null
        activityListener?.remove()
        activityListener = null
        rawPublicDoc.value = null
        rawPrivateUserDoc.value = null
        _ownProfile.value = null
        _ownActivities.value = emptyList()
        if (!prevUid.isNullOrBlank()) {
            repoScope.launch {
                runCatching { setOnlineStatusForUid(prevUid, false) }
            }
        }
    }

    private fun buildMergedOwnProfile(
        uid: String,
        pubSnap: DocumentSnapshot?,
        usrSnap: DocumentSnapshot?,
        localAvatarPath: String?,
        localExtras: LocalProfileExtras,
        bookmarkCount: Int,
        historyCount: Int,
        premiumLabel: String
    ): UserPublicProfile {
        val currentAuthUser = authOrNull()?.currentUser
        val authEmail = currentAuthUser?.email.orEmpty()
        val authUsernameFallback = authEmail.substringBefore('@')
            .takeIf { it.isNotBlank() && authEmail.endsWith("@auth.animeindo.internal", ignoreCase = true) }
            ?: currentAuthUser?.displayName?.takeIf { it.isNotBlank() }
            ?: "AnimeindoUser"

        val username = usrSnap?.getString("username")?.takeIf { it.isNotBlank() }
            ?: pubSnap?.getString("username")?.takeIf { it.isNotBlank() }
            ?: authUsernameFallback
        val usernameLower = usrSnap?.getString("usernameLower")?.takeIf { it.isNotBlank() }
            ?: username.lowercase(Locale.ROOT)
        val storedAccountId = pubSnap?.getString("accountId")?.takeIf { AccountIdGenerator.isValid(it) }
            ?: usrSnap?.getString("accountId")?.takeIf { AccountIdGenerator.isValid(it) }
        val accountId = storedAccountId ?: AccountIdGenerator.fromUid(uid)

        val displayName = pubSnap?.getString("displayName")?.takeIf { it.isNotBlank() }
            ?: usrSnap?.getString("displayName")?.takeIf { it.isNotBlank() }
            ?: localExtras.displayName?.takeIf { it.isNotBlank() }
            ?: currentAuthUser?.displayName?.takeIf { it.isNotBlank() }
            ?: username

        val remoteXp = maxOf(
            pubSnap?.getLong("xp") ?: 0L,
            usrSnap?.getLong("xp") ?: 0L,
            localExtras.xp
        )
        val level = LevelSystem.levelForXp(remoteXp)
        val dailyDate = pubSnap?.getString("dailyXpDate")
            ?: usrSnap?.getString("dailyXpDate")
            ?: localExtras.dailyXpDate
        val dailyEarned = (pubSnap?.getLong("dailyXpEarned")
            ?: usrSnap?.getLong("dailyXpEarned")
            ?: localExtras.dailyXpEarned.toLong()).toInt()
        val lastAwardMs = maxOf(
            pubSnap?.getTimestamp("lastXpAwardAt")?.toDate()?.time ?: 0L,
            usrSnap?.getTimestamp("lastXpAwardAt")?.toDate()?.time ?: 0L
        )
        val photoUrl = pubSnap?.getString("photoUrl")
            ?: usrSnap?.getString("photoUrl")
            ?: localExtras.photoUrl
            ?: currentAuthUser?.photoUrl?.toString()
        val bio = pubSnap?.getString("bio")
            ?: usrSnap?.getString("bio")
            ?: localExtras.bio
        val location = pubSnap?.getString("location")
            ?: usrSnap?.getString("location")
            ?: localExtras.location
        val socialLink = pubSnap?.getString("socialLink")
            ?: usrSnap?.getString("socialLink")
            ?: localExtras.socialLink
        val joinedMs = pubSnap?.getLong("joinedAtMs")?.takeIf { it > 0L }
            ?: usrSnap?.getTimestamp("createdAt")?.toDate()?.time
            ?: currentAuthUser?.metadata?.creationTimestamp
            ?: System.currentTimeMillis()
        val nobarCount = (pubSnap?.getLong("nobarCount") ?: usrSnap?.getLong("nobarCount") ?: 0L).toInt()
        val friendCount = (pubSnap?.getLong("friendCount") ?: usrSnap?.getLong("friendCount") ?: 0L).toInt()
        val pubBm = (pubSnap?.getLong("bookmarkCount") ?: 0L).toInt()
        val pubHist = (pubSnap?.getLong("historyCount") ?: 0L).toInt()

        return UserPublicProfile(
            userId = uid,
            accountId = accountId,
            username = username,
            usernameLower = usernameLower,
            displayName = displayName,
            displayNameLower = displayName.lowercase(Locale.ROOT),
            photoUrl = sanitizeAvatarPhotoUrl(photoUrl),
            localAvatarPath = localAvatarPath,
            bio = bio,
            location = location,
            socialLink = socialLink,
            level = level,
            xp = remoteXp,
            dailyXpDate = dailyDate,
            dailyXpEarned = dailyEarned,
            lastXpAwardAtMs = lastAwardMs,
            nobarCount = nobarCount,
            friendCount = friendCount,
            bookmarkCount = maxOf(bookmarkCount, pubBm),
            historyCount = maxOf(historyCount, pubHist),
            premiumLabel = pubSnap?.getString("premiumLabel") ?: premiumLabel,
            onlineStatus = OnlineStatus.fromRaw(pubSnap?.getString("onlineStatus") ?: usrSnap?.getString("onlineStatus") ?: "ONLINE"),
            lastSeenAtMs = pubSnap?.getTimestamp("lastSeenAt")?.toDate()?.time
                ?: usrSnap?.getTimestamp("lastSeenAt")?.toDate()?.time
                ?: System.currentTimeMillis(),
            joinedAtMs = joinedMs
        )
    }

    private suspend fun ensurePublicProfileDocument(profile: UserPublicProfile): Boolean {
        val db = dbOrNull() ?: return false
        val uid = profile.userId
        val payload = buildPublicProfileCreatePayload(
            userId = uid,
            accountId = profile.accountId,
            username = profile.username,
            displayName = profile.displayName,
            photoUrl = profile.photoUrl,
            bio = profile.bio,
            location = profile.location,
            socialLink = profile.socialLink,
            level = profile.level,
            xp = profile.xp,
            nobarCount = profile.nobarCount,
            friendCount = profile.friendCount,
            bookmarkCount = profile.bookmarkCount,
            historyCount = profile.historyCount,
            premiumLabel = profile.premiumLabel,
            onlineStatus = "ONLINE",
            joinedAtMs = profile.joinedAtMs
        )
        return try {
            db.collection("public_profiles").document(uid).set(payload).await()
            if (rawPrivateUserDoc.value?.exists() == true) {
                runCatching {
                    db.collection("users").document(uid).update(
                        mapOf(
                            "accountId" to profile.accountId,
                            "displayNameLower" to profile.displayNameLower,
                            "onlineStatus" to "ONLINE",
                            "lastSeenAt" to FieldValue.serverTimestamp(),
                            "updatedAt" to FieldValue.serverTimestamp()
                        )
                    ).await()
                }.onFailure { err ->
                    if (err is CancellationException) throw err
                    handleFirestoreError(err, OperationType.UPDATE, "users/$uid")
                }
            }
            true
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "public_profiles/$uid")
            false
        }
    }

    private suspend fun syncLibraryCountsToCloud(uid: String, bookmarkCount: Int, historyCount: Int) {
        val db = dbOrNull() ?: return
        val updates = mapOf(
            "bookmarkCount" to bookmarkCount.coerceIn(0, 100_000),
            "historyCount" to historyCount.coerceIn(0, 100_000),
            "updatedAt" to FieldValue.serverTimestamp()
        )
        runCatching {
            db.collection("public_profiles").document(uid).update(updates).await()
        }.onFailure { err ->
            if (err !is CancellationException) {
                handleFirestoreError(err, OperationType.UPDATE, "public_profiles/$uid")
            }
        }
        if (rawPrivateUserDoc.value?.exists() == true) {
            runCatching {
                db.collection("users").document(uid).update(updates).await()
            }.onFailure { err ->
                if (err !is CancellationException) {
                    handleFirestoreError(err, OperationType.UPDATE, "users/$uid")
                }
            }
        }
    }

    suspend fun setOnlineStatus(online: Boolean) {
        val uid = activeUid ?: authOrNull()?.currentUser?.uid ?: return
        setOnlineStatusForUid(uid, online)
    }

    private suspend fun setOnlineStatusForUid(uid: String, online: Boolean) {
        val db = dbOrNull() ?: return
        val statusStr = if (online) "ONLINE" else "OFFLINE"
        val updates = mapOf(
            "onlineStatus" to statusStr,
            "lastSeenAt" to FieldValue.serverTimestamp(),
            "updatedAt" to FieldValue.serverTimestamp()
        )
        runCatching {
            db.collection("public_profiles").document(uid).update(updates).await()
        }
        runCatching {
            db.collection("users").document(uid).update(updates).await()
        }
    }

    fun observeUserProfile(targetUid: String): Flow<UserPublicProfile?> {
        if (targetUid == activeUid) return ownProfile
        val db = dbOrNull() ?: return flowOf(null)
        return callbackFlow {
            val reg = db.collection("public_profiles")
                .document(targetUid)
                .addSnapshotListener { snap, _ ->
                    trySend(snap?.toUserPublicProfile())
                }
            awaitClose { reg.remove() }
        }
    }

    suspend fun fetchUserProfileOnce(targetUid: String): Result<UserPublicProfile> {
        if (targetUid == activeUid) {
            ownProfile.value?.let { return Result.success(it) }
        }
        val db = dbOrNull() ?: return Result.failure(IllegalStateException("Firestore tidak tersedia"))
        return try {
            val snap = db.collection("public_profiles").document(targetUid).get().await()
            val profile = snap.toUserPublicProfile()
                ?: return Result.failure(NoSuchElementException("Profil pengguna tidak ditemukan."))
            Result.success(profile)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Result.failure(e)
        }
    }

    fun observeUserActivities(targetUid: String): Flow<List<UserActivityItem>> {
        if (targetUid == activeUid) return ownActivities
        val db = dbOrNull() ?: return flowOf(emptyList())
        return callbackFlow {
            val reg = db.collection("user_activity")
                .whereEqualTo("userId", targetUid)
                .limit(30)
                .addSnapshotListener { snap, _ ->
                    val items = snap?.documents
                        ?.mapNotNull { it.toUserActivityItem() }
                        ?.sortedByDescending { it.timestampMs }
                        .orEmpty()
                    trySend(items)
                }
            awaitClose { reg.remove() }
        }
    }

    suspend fun savePickedAvatarUri(uri: Uri): Result<String> {
        val uid = activeUid ?: authOrNull()?.currentUser?.uid
            ?: return Result.failure(IllegalStateException("Belum ada sesi akun aktif."))
        return try {
            val avatarsDir = File(context.filesDir, "avatars").apply { mkdirs() }
            val outFile = File(avatarsDir, "$uid.jpg")
            val boundsOpts = BitmapFactory.Options().apply { inJustDecodeBounds = true }
            context.contentResolver.openInputStream(uri)?.use { stream ->
                BitmapFactory.decodeStream(stream, null, boundsOpts)
            }
            var sampleSize = 1
            val maxDim = maxOf(boundsOpts.outWidth, boundsOpts.outHeight)
            while (maxDim / sampleSize > 512) {
                sampleSize *= 2
            }
            val decodeOpts = BitmapFactory.Options().apply { inSampleSize = sampleSize }
            val decoded = context.contentResolver.openInputStream(uri)?.use { stream ->
                BitmapFactory.decodeStream(stream, null, decodeOpts)
            } ?: return Result.failure(IllegalArgumentException("Gagal membaca gambar dari galeri."))

            FileOutputStream(outFile).use { fos ->
                decoded.compress(Bitmap.CompressFormat.JPEG, 86, fos)
            }

            // Build compact square-bounded JPEG data URI (<= 56 KB) for cross-device Firestore sync
            val thumbDim = 128
            val w = decoded.width.coerceAtLeast(1)
            val h = decoded.height.coerceAtLeast(1)
            val scale = thumbDim.toFloat() / maxOf(w, h).toFloat()
            val targetW = (w * scale).toInt().coerceIn(32, thumbDim)
            val targetH = (h * scale).toInt().coerceIn(32, thumbDim)
            val thumb = Bitmap.createScaledBitmap(decoded, targetW, targetH, true)
            decoded.recycle()

            var quality = 74
            var jpegBytes: ByteArray
            do {
                val baos = ByteArrayOutputStream()
                thumb.compress(Bitmap.CompressFormat.JPEG, quality, baos)
                jpegBytes = baos.toByteArray()
                quality -= 10
            } while (jpegBytes.size > 48_000 && quality >= 30)
            thumb.recycle()

            val dataUri = "data:image/jpeg;base64," + Base64.encodeToString(jpegBytes, Base64.NO_WRAP)
            preferencesManager.setLocalAvatarPath(uid, outFile.absolutePath)
            Result.success(dataUri)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            Result.failure(e)
        }
    }

    suspend fun saveProfileEdits(
        newDisplayName: String,
        newBio: String,
        newLocation: String,
        newSocialLink: String,
        newPhotoUrl: String?,
        clearLocalAvatar: Boolean
    ): Result<String> {
        val uid = activeUid ?: authOrNull()?.currentUser?.uid
            ?: return Result.failure(IllegalStateException("Belum ada sesi akun aktif."))
        val cleanName = newDisplayName.trim()
        if (cleanName.length < 2 || cleanName.length > 40) {
            return Result.failure(IllegalArgumentException("Nama tampilan harus 2–40 karakter."))
        }
        val cleanBio = newBio.trim().take(220)
        val cleanLocation = newLocation.trim().take(80)
        val cleanSocial = newSocialLink.trim().take(200)
        val cleanPhotoUrl = sanitizeAvatarPhotoUrl(newPhotoUrl)

        _isSaving.value = true
        return try {
            val lower = cleanName.lowercase(Locale.ROOT)
            val db = dbOrNull()
                ?: return Result.failure(IllegalStateException("Firestore tidak tersedia."))

            // Verify no other user already uses this public displayName
            val dupSnap = try {
                db.collection("public_profiles")
                    .whereEqualTo("displayNameLower", lower)
                    .limit(5)
                    .get()
                    .await()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                handleFirestoreError(e, OperationType.LIST, "public_profiles")
                return Result.failure(e)
            }
            if (dupSnap.documents.any { it.id != uid }) {
                return Result.failure(IllegalArgumentException("Nama tampilan \"$cleanName\" sudah dipakai pengguna lain."))
            }

            val existingProfile = _ownProfile.value
            val effectiveCloudPhoto = cleanPhotoUrl ?: existingProfile?.photoUrl
            val pubRef = db.collection("public_profiles").document(uid)
            val usrRef = db.collection("users").document(uid)
            val pubSnap = pubRef.get().await()
            val usrSnap = rawPrivateUserDoc.value ?: usrRef.get().await()

            val batch = db.batch()
            if (pubSnap.exists()) {
                batch.update(
                    pubRef,
                    buildPublicProfileEditPayload(
                        displayName = cleanName,
                        photoUrl = effectiveCloudPhoto,
                        bio = cleanBio,
                        location = cleanLocation,
                        socialLink = cleanSocial
                    )
                )
            } else if (existingProfile != null) {
                batch.set(
                    pubRef,
                    buildPublicProfileCreatePayload(
                        userId = uid,
                        accountId = existingProfile.accountId,
                        username = existingProfile.username,
                        displayName = cleanName,
                        photoUrl = effectiveCloudPhoto,
                        bio = cleanBio,
                        location = cleanLocation,
                        socialLink = cleanSocial,
                        level = existingProfile.level,
                        xp = existingProfile.xp,
                        nobarCount = existingProfile.nobarCount,
                        friendCount = existingProfile.friendCount,
                        bookmarkCount = existingProfile.bookmarkCount,
                        historyCount = existingProfile.historyCount,
                        premiumLabel = existingProfile.premiumLabel,
                        onlineStatus = "ONLINE",
                        joinedAtMs = existingProfile.joinedAtMs
                    )
                )
            }

            if (usrSnap.exists()) {
                val userUpdates = buildMap<String, Any> {
                    put("displayName", cleanName)
                    put("displayNameLower", lower)
                    effectiveCloudPhoto?.let { put("photoUrl", it) }
                    put("bio", cleanBio)
                    put("location", cleanLocation)
                    put("socialLink", cleanSocial)
                    put("updatedAt", FieldValue.serverTimestamp())
                }
                batch.update(usrRef, userUpdates)
            }
            batch.commit().await()

            if (clearLocalAvatar || (cleanPhotoUrl != null && cleanPhotoUrl.startsWith("data:image/"))) {
                preferencesManager.setLocalAvatarPath(uid, null)
            }
            preferencesManager.saveLocalProfileExtras(
                uid = uid,
                displayName = cleanName,
                bio = cleanBio,
                location = cleanLocation,
                socialLink = cleanSocial,
                photoUrl = effectiveCloudPhoto
            )

            authOrNull()?.currentUser?.let { fbUser ->
                runCatching {
                    val req = UserProfileChangeRequest.Builder()
                        .setDisplayName(cleanName)
                        .apply {
                            if (cleanPhotoUrl != null && cleanPhotoUrl.startsWith("http")) {
                                setPhotoUri(Uri.parse(cleanPhotoUrl))
                            }
                        }
                        .build()
                    fbUser.updateProfile(req).await()
                }
            }

            Result.success("Profil berhasil diperbarui dan disinkronkan ke cloud!")
        } catch (e: CancellationException) {
            throw e
        } catch (e: FirebaseFirestoreException) {
            handleFirestoreError(e, OperationType.UPDATE, "public_profiles/$uid")
            if (e.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                Result.failure(IllegalStateException("Penyimpanan profil ditolak server (PERMISSION_DENIED). Pastikan status akun sudah APPROVED."))
            } else {
                Result.failure(e)
            }
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.UPDATE, "public_profiles/$uid")
            Result.failure(e)
        } finally {
            _isSaving.value = false
        }
    }

    suspend fun awardXpIfEligible(
        claimKey: String,
        sourceType: XpSourceType,
        requestedAmount: Int,
        activityTitle: String,
        activitySubtitle: String? = null,
        animeId: String? = null
    ): Boolean {
        val uid = activeUid ?: authOrNull()?.currentUser?.uid ?: return false
        val db = dbOrNull() ?: return false
        val safeClaimKey = claimKey.replace(Regex("[^a-zA-Z0-9_\\-]"), "_").take(120)
        if (safeClaimKey.isBlank()) return false

        val profile = _ownProfile.value ?: return false
        val nowMs = System.currentTimeMillis()
        val today = LevelSystem.todayUtcDateString(nowMs)
        val delta = LevelSystem.calculateAwardDelta(
            requestedAmount = requestedAmount,
            currentDailyXp = profile.dailyXpEarned,
            currentDailyDate = profile.dailyXpDate,
            todayDate = today,
            lastAwardAtMs = profile.lastXpAwardAtMs,
            nowMs = nowMs
        )
        if (delta <= 0) return false

        return try {
            val claimRef = db.collection("users").document(uid)
                .collection("xp_claims").document(safeClaimKey)
            val existingClaim = runCatching { claimRef.get().await() }.getOrNull()
            if (existingClaim != null && existingClaim.exists()) {
                return false // Idempotent: sudah pernah diklaim
            }

            val newXp = (profile.xp + delta).coerceAtMost(LevelSystem.MAX_TOTAL_XP)
            val newLevel = LevelSystem.levelForXp(newXp)
            val newDaily = if (profile.dailyXpDate == today) profile.dailyXpEarned + delta else delta

            val xpUpdates = mapOf(
                "xp" to newXp,
                "level" to newLevel,
                "dailyXpDate" to today,
                "dailyXpEarned" to newDaily,
                "lastXpAwardAt" to FieldValue.serverTimestamp(),
                "updatedAt" to FieldValue.serverTimestamp()
            )
            val usrRef = db.collection("users").document(uid)
            val usrExists = rawPrivateUserDoc.value?.exists()
                ?: runCatching { usrRef.get().await().exists() }.getOrDefault(false)

            val batch = db.batch()
            batch.set(claimRef, buildXpClaimPayload(uid, safeClaimKey, sourceType.raw, delta))
            batch.update(db.collection("public_profiles").document(uid), xpUpdates)
            if (usrExists) {
                batch.update(usrRef, xpUpdates)
            }
            batch.set(
                db.collection("user_activity").document(UUID.randomUUID().toString()),
                buildUserActivityPayload(
                    userId = uid,
                    type = if (sourceType == XpSourceType.WATCH_EPISODE) ActivityType.WATCHED_EPISODE.raw
                    else if (sourceType == XpSourceType.NOBAR_SESSION) ActivityType.NOBAR_JOIN.raw
                    else ActivityType.FRIEND_ADDED.raw,
                    title = activityTitle,
                    subtitle = activitySubtitle,
                    animeId = animeId,
                    xpEarned = delta,
                    timestampMs = nowMs
                )
            )
            if (newLevel > profile.level) {
                batch.set(
                    db.collection("user_activity").document(UUID.randomUUID().toString()),
                    buildUserActivityPayload(
                        userId = uid,
                        type = ActivityType.LEVEL_UP.raw,
                        title = "Naik ke Level $newLevel (${LevelSystem.badgeTitleForLevel(newLevel)})",
                        subtitle = "Total $newXp XP",
                        animeId = null,
                        xpEarned = 0,
                        timestampMs = nowMs + 1L
                    )
                )
            }
            batch.commit().await()

            preferencesManager.saveLocalProfileExtras(
                uid = uid,
                xp = newXp,
                dailyXpEarned = newDaily,
                dailyXpDate = today
            )
            true
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, "public_profiles/$uid")
            Log.w(TAG, "awardXpIfEligible skipped: ${e.message}")
            false
        }
    }

    suspend fun incrementNobarCount(uid: String = activeUid.orEmpty()) {
        val targetUid = uid.takeIf { it.isNotBlank() } ?: return
        val db = dbOrNull() ?: return
        val nextCount = ((_ownProfile.value?.nobarCount ?: 0) + 1).coerceAtMost(100_000)
        val updates = mapOf(
            "nobarCount" to nextCount,
            "updatedAt" to FieldValue.serverTimestamp()
        )
        runCatching { db.collection("public_profiles").document(targetUid).update(updates).await() }
        runCatching { db.collection("users").document(targetUid).update(updates).await() }
    }

    suspend fun syncFriendCount(friendCount: Int) {
        val uid = activeUid ?: return
        val db = dbOrNull() ?: return
        val safeCount = friendCount.coerceIn(0, 100_000)
        if (_ownProfile.value?.friendCount == safeCount) return
        val updates = mapOf(
            "friendCount" to safeCount,
            "updatedAt" to FieldValue.serverTimestamp()
        )
        runCatching { db.collection("public_profiles").document(uid).update(updates).await() }
        runCatching { db.collection("users").document(uid).update(updates).await() }
    }

    suspend fun logActivity(
        type: ActivityType,
        title: String,
        subtitle: String? = null,
        animeId: String? = null,
        xpEarned: Int = 0
    ) {
        val uid = activeUid ?: authOrNull()?.currentUser?.uid ?: return
        val db = dbOrNull() ?: return
        runCatching {
            db.collection("user_activity")
                .document(UUID.randomUUID().toString())
                .set(
                    buildUserActivityPayload(
                        userId = uid,
                        type = type.raw,
                        title = title,
                        subtitle = subtitle,
                        animeId = animeId,
                        xpEarned = xpEarned,
                        timestampMs = System.currentTimeMillis()
                    )
                )
                .await()
        }
    }

    companion object {
        private const val TAG = "AccountProfileRepo"
    }
}

internal fun DocumentSnapshot.toUserPublicProfile(): UserPublicProfile? {
    if (!exists()) return null
    val userId = getString("userId")?.takeIf { it.isNotBlank() } ?: id
    val username = getString("username")?.takeIf { it.isNotBlank() } ?: "User"
    val displayName = getString("displayName")?.takeIf { it.isNotBlank() } ?: username
    val xp = getLong("xp") ?: 0L
    val storedAccountId = getString("accountId")?.takeIf { AccountIdGenerator.isValid(it) }
    return UserPublicProfile(
        userId = userId,
        accountId = storedAccountId ?: AccountIdGenerator.fromUid(userId),
        username = username,
        usernameLower = getString("usernameLower") ?: username.lowercase(Locale.ROOT),
        displayName = displayName,
        displayNameLower = getString("displayNameLower") ?: displayName.lowercase(Locale.ROOT),
        photoUrl = sanitizeAvatarPhotoUrl(getString("photoUrl")),
        bio = getString("bio").orEmpty(),
        location = getString("location").orEmpty(),
        socialLink = getString("socialLink").orEmpty(),
        level = LevelSystem.levelForXp(xp),
        xp = xp,
        dailyXpDate = getString("dailyXpDate").orEmpty(),
        dailyXpEarned = (getLong("dailyXpEarned") ?: 0L).toInt(),
        lastXpAwardAtMs = getTimestamp("lastXpAwardAt")?.toDate()?.time ?: 0L,
        nobarCount = (getLong("nobarCount") ?: 0L).toInt(),
        friendCount = (getLong("friendCount") ?: 0L).toInt(),
        bookmarkCount = (getLong("bookmarkCount") ?: 0L).toInt(),
        historyCount = (getLong("historyCount") ?: 0L).toInt(),
        premiumLabel = getString("premiumLabel") ?: "Unlimited Aktif",
        onlineStatus = OnlineStatus.fromRaw(getString("onlineStatus")),
        lastSeenAtMs = getTimestamp("lastSeenAt")?.toDate()?.time ?: 0L,
        joinedAtMs = getLong("joinedAtMs") ?: getTimestamp("createdAt")?.toDate()?.time ?: 0L
    )
}

internal fun DocumentSnapshot.toUserActivityItem(): UserActivityItem? {
    if (!exists()) return null
    val title = getString("title")?.takeIf { it.isNotBlank() } ?: return null
    return UserActivityItem(
        id = id,
        userId = getString("userId").orEmpty(),
        type = ActivityType.fromRaw(getString("type")),
        title = title,
        subtitle = getString("subtitle").orEmpty(),
        animeId = getString("animeId"),
        xpEarned = (getLong("xpEarned") ?: 0L).toInt(),
        timestampMs = getLong("timestampMs") ?: getTimestamp("createdAt")?.toDate()?.time ?: 0L
    )
}
