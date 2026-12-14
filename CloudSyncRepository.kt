package com.example.data.repository

import android.content.Context
import android.util.Log
import com.example.data.local.AnimeHubDao
import com.example.data.local.BookmarkEntity
import com.example.data.local.EpisodeProgressEntity
import com.example.data.local.FavoriteEntity
import com.example.data.local.PreferencesManager
import com.example.data.local.WatchHistoryEntity
import com.example.data.remote.FirestoreEpisodeProgress
import com.example.data.remote.FirestoreSavedAnime
import com.example.data.remote.FirestoreUserProfile
import com.example.data.remote.FirestoreWatchHistory
import com.example.data.remote.OperationType
import com.example.data.remote.VALID_ACCENT_KEYS
import com.example.data.remote.buildEpisodeProgressCreatePayload
import com.example.data.remote.buildEpisodeProgressUpdatePayload
import com.example.data.remote.buildSavedAnimeCreatePayload
import com.example.data.remote.buildSavedAnimeUpdatePayload
import com.example.data.remote.buildUpdateProfilePayload
import com.example.data.remote.buildWatchHistoryCreatePayload
import com.example.data.remote.buildWatchHistoryUpdatePayload
import com.example.data.remote.firebaseAuthOrNull
import com.example.data.remote.firestoreDocId
import com.example.data.remote.handleFirestoreError
import com.example.data.remote.sanitizeHttpUrl
import com.example.domain.model.AccentTheme
import com.example.data.remote.cleanFirestoreString
import com.example.data.remote.cleanOptionalFirestoreString
import com.example.data.remote.safeFirestoreRating
import com.google.firebase.FirebaseApp
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.FirebaseUser
import com.google.firebase.firestore.CollectionReference
import com.google.firebase.firestore.DocumentReference
import com.google.firebase.firestore.DocumentSnapshot
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.MetadataChanges
import com.google.firebase.firestore.Query
import com.google.firebase.firestore.QuerySnapshot
import com.google.firebase.firestore.Source
import com.google.firebase.firestore.snapshots
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.StateFlow
import kotlinx.coroutines.flow.asStateFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
import java.util.Locale
import java.util.concurrent.ConcurrentHashMap
import kotlin.math.abs

sealed interface CloudSyncStatus {
    data object SignedOut : CloudSyncStatus
    data object Syncing : CloudSyncStatus
    data class Synced(val lastSyncedAtMs: Long) : CloudSyncStatus
    data class Error(val message: String) : CloudSyncStatus
}

class CloudSyncRepository(
    private val db: FirebaseFirestore?,
    private val dao: AnimeHubDao,
    private val preferencesManager: PreferencesManager,
    private val auth: FirebaseAuth? = firebaseAuthOrNull()
) {
    constructor(
        context: Context,
        dao: AnimeHubDao,
        preferencesManager: PreferencesManager
    ) : this(
        db = resolveFirestore(context),
        dao = dao,
        preferencesManager = preferencesManager,
        auth = firebaseAuthOrNull(context)
    )

    companion object {
        private const val FIRESTORE_DB_RES_NAME = "firestore_database_id"
        private const val DEFAULT_FIRESTORE_DATABASE_ID =
            "ai-studio-android-animeind-b472688a-0588-4a13-9300-51378d78c810"

        private fun resolveFirestore(context: Context): FirebaseFirestore? {
            val appCtx = context.applicationContext
            if (FirebaseApp.getApps(appCtx).isEmpty()) {
                runCatching { FirebaseApp.initializeApp(appCtx) }
            }
            if (FirebaseApp.getApps(appCtx).isEmpty()) return null
            val resId = appCtx.resources.getIdentifier(
                FIRESTORE_DB_RES_NAME,
                "string",
                appCtx.packageName
            )
            val dbId = if (resId != 0) {
                runCatching { appCtx.getString(resId).trim() }.getOrDefault("")
            } else {
                ""
            }.ifBlank { DEFAULT_FIRESTORE_DATABASE_ID }
            return runCatching {
                FirebaseFirestore.getInstance(dbId)
            }.getOrNull()
        }
        private const val LOCAL_WRITE_GRACE_MS = 15_000L
    }

    private val syncScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)
    private val syncMutex = Mutex()
    private val mergeMutex = Mutex()
    private var initialSyncJob: Job? = null
    private var profileListenerJob: Job? = null
    private var subcollectionListenersJob: Job? = null
    @Volatile
    private var activeUid: String? = null
    @Volatile
    private var subcollectionsPermissionDeniedForUid: String? = null

    private class HandledSyncException(message: String, cause: Throwable) : IllegalStateException(message, cause)

    private val lastProgressWriteAt = ConcurrentHashMap<String, Pair<Long, Long>>()
    private val recentLocalBookmarkWrites = ConcurrentHashMap<String, Long>()
    private val recentLocalFavoriteWrites = ConcurrentHashMap<String, Long>()
    private val recentLocalHistoryWrites = ConcurrentHashMap<String, Long>()
    @Volatile
    private var lastLocalHistoryClearAtMs: Long = 0L

    private val _syncStatus = MutableStateFlow<CloudSyncStatus>(
        if (auth?.currentUser != null) CloudSyncStatus.Syncing else CloudSyncStatus.SignedOut
    )
    val syncStatus: StateFlow<CloudSyncStatus> = _syncStatus.asStateFlow()

    private fun currentUid(): String? = auth?.currentUser?.uid?.takeIf { it.isNotBlank() }

    private fun userDoc(uid: String): DocumentReference? =
        db?.collection("users")?.document(uid)

    private fun isSubcollectionPath(path: String): Boolean =
        path.contains("/bookmarks") ||
            path.contains("/favorites") ||
            path.contains("/watch_history") ||
            path.contains("/episode_progress")

    private fun shouldSkipSubcollectionOps(uid: String): Boolean =
        subcollectionsPermissionDeniedForUid == uid

    private fun ensureListenersLocked(uid: String, includeSubcollections: Boolean) {
        if (activeUid != uid) return
        if (profileListenerJob?.isActive != true) {
            profileListenerJob = syncScope.launch { observeProfileRealtime(uid) }
        }
        if (includeSubcollections && subcollectionListenersJob?.isActive != true) {
            subcollectionListenersJob = syncScope.launch {
                coroutineScope {
                    launch { observeBookmarksRealtime(uid) }
                    launch { observeFavoritesRealtime(uid) }
                    launch { observeWatchHistoryRealtime(uid) }
                    launch { observeEpisodeProgressRealtime(uid) }
                }
            }
        }
    }

    fun startSyncForUser(user: FirebaseUser) {
        val uid = user.uid
        if (uid.isBlank()) return
        syncScope.launch {
            syncMutex.withLock {
                val listenersHealthy = profileListenerJob?.isActive == true &&
                    subcollectionListenersJob?.isActive == true &&
                    _syncStatus.value !is CloudSyncStatus.Error
                if (activeUid == uid && (initialSyncJob?.isActive == true || listenersHealthy)) {
                    return@withLock
                }
                initialSyncJob?.cancelAndJoin()
                profileListenerJob?.cancelAndJoin()
                subcollectionListenersJob?.cancelAndJoin()
                activeUid = uid
                subcollectionsPermissionDeniedForUid = null
                _syncStatus.value = CloudSyncStatus.Syncing

                initialSyncJob = syncScope.launch {
                    val mergeResult = syncUserAndMergeLocal(user, forceTokenRefresh = false)
                    val mergeErr = mergeResult.exceptionOrNull()
                    syncMutex.withLock {
                        if (activeUid == uid && auth?.currentUser?.uid == uid) {
                            if (mergeResult.isFailure) {
                                _syncStatus.value = CloudSyncStatus.Error(
                                    mergeErr?.localizedMessage ?: "Gagal menyinkronkan data awal."
                                )
                            } else {
                                _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
                            }
                            ensureListenersLocked(
                                uid = uid,
                                includeSubcollections = !shouldSkipSubcollectionOps(uid)
                            )
                        }
                    }
                }
            }
        }
    }

    fun retrySyncIfErrored(user: FirebaseUser) {
        val uid = user.uid
        if (uid.isBlank()) return
        syncScope.launch {
            val shouldRetry = syncMutex.withLock {
                initialSyncJob?.isActive != true &&
                    _syncStatus.value is CloudSyncStatus.Error &&
                    auth?.currentUser?.uid == uid
            }
            if (shouldRetry) {
                syncNow()
            }
        }
    }

    suspend fun stopSync() {
        syncMutex.withLock {
            initialSyncJob?.cancelAndJoin()
            profileListenerJob?.cancelAndJoin()
            subcollectionListenersJob?.cancelAndJoin()
            initialSyncJob = null
            profileListenerJob = null
            subcollectionListenersJob = null
            activeUid = null
            subcollectionsPermissionDeniedForUid = null
            lastProgressWriteAt.clear()
            recentLocalBookmarkWrites.clear()
            recentLocalFavoriteWrites.clear()
            recentLocalHistoryWrites.clear()
            lastLocalHistoryClearAtMs = 0L
            _syncStatus.value = CloudSyncStatus.SignedOut
        }
    }

    suspend fun syncNow(): Result<Unit> {
        val user = auth?.currentUser
            ?: return Result.failure(IllegalStateException("Pengguna belum login ke akun Animeindo."))
        if (db == null) {
            return Result.failure(IllegalStateException("Layanan sinkronisasi cloud tidak tersedia pada build ini."))
        }
        val uid = user.uid
        syncMutex.withLock {
            initialSyncJob?.cancelAndJoin()
            initialSyncJob = null
            activeUid = uid
            subcollectionsPermissionDeniedForUid = null
            _syncStatus.value = CloudSyncStatus.Syncing
        }
        val result = syncUserAndMergeLocal(user, forceTokenRefresh = true)
        return result.onSuccess {
            syncMutex.withLock {
                if (auth?.currentUser?.uid == uid && activeUid == uid) {
                    _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
                    ensureListenersLocked(uid = uid, includeSubcollections = true)
                }
            }
        }.onFailure { err ->
            syncMutex.withLock {
                if (auth?.currentUser?.uid == uid) {
                    _syncStatus.value = CloudSyncStatus.Error(
                        err.localizedMessage ?: "Sinkronisasi cloud gagal."
                    )
                    if (activeUid == uid) {
                        ensureListenersLocked(
                            uid = uid,
                            includeSubcollections = !shouldSkipSubcollectionOps(uid)
                        )
                    }
                }
            }
        }
    }

    suspend fun syncPreferredAccent(accentKey: String) {
        if (accentKey !in VALID_ACCENT_KEYS) return
        val uid = currentUid() ?: return
        val user = auth?.currentUser ?: return
        val docRef = userDoc(uid) ?: return
        withContext(NonCancellable) {
            try {
                val existingSnap = getDocServerFirst(docRef)
                if (!existingSnap.exists()) {
                    Log.w("CloudSync", "Skip accent sync: users/$uid does not exist on server")
                    return@withContext
                }
                if (!canSafelyUpdateProfileDoc(existingSnap, uid)) {
                    Log.w("CloudSync", "Skip users/$uid profile update because userId field does not match $uid")
                    return@withContext
                }
                val remoteProfile = existingSnap.toObject(
                    FirestoreUserProfile::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                val safeDisplayName = remoteProfile?.displayName?.trim()?.takeIf { it.isNotBlank() }
                    ?: user.displayName?.trim()?.takeIf { it.isNotBlank() }
                    ?: "Pengguna Animeindo"
                val safePhotoUrl = sanitizeHttpUrl(remoteProfile?.photoUrl)
                    ?: sanitizeHttpUrl(user.photoUrl?.toString())
                docRef.update(
                    buildUpdateProfilePayload(
                        displayName = safeDisplayName,
                        photoUrl = safePhotoUrl,
                        preferredAccent = accentKey
                    )
                ).await()
            } catch (e: CancellationException) {
                throw e
            } catch (e: Exception) {
                handleFirestoreError(e, OperationType.UPDATE, docRef.path)
                val fsErr = unwrapFirestoreError(e)
                if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                    val diagnosed = diagnosePermissionDenied(uid, docRef.path, fsErr)
                    _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                }
            }
        }
    }

    suspend fun pushBookmark(
        entity: BookmarkEntity,
        knownExists: Boolean? = null
    ): Result<Unit> {
        val uid = currentUid() ?: return Result.success(Unit)
        if (shouldSkipSubcollectionOps(uid)) return Result.success(Unit)
        val userRef = userDoc(uid) ?: return Result.success(Unit)
        val docRef = userRef.collection("bookmarks").document(firestoreDocId(entity.animeId))
        recentLocalBookmarkWrites[entity.animeId] = System.currentTimeMillis()
        return try {
            upsertPreservingCreatedAt(
                docRef = docRef,
                knownExists = knownExists,
                updatePayload = buildSavedAnimeUpdatePayload(
                    title = entity.title,
                    posterResName = entity.posterResName,
                    posterUrl = entity.posterUrl,
                    sourceSlug = entity.sourceSlug,
                    rating = entity.rating,
                    totalEpisodes = entity.totalEpisodes,
                    addedAtMs = entity.addedAt
                ),
                createPayloadProvider = {
                    buildSavedAnimeCreatePayload(
                        userId = uid,
                        animeId = entity.animeId,
                        title = entity.title,
                        posterResName = entity.posterResName,
                        posterUrl = entity.posterUrl,
                        sourceSlug = entity.sourceSlug,
                        rating = entity.rating,
                        totalEpisodes = entity.totalEpisodes,
                        addedAtMs = entity.addedAt
                    )
                }
            )
            recentLocalBookmarkWrites[entity.animeId] = System.currentTimeMillis()
            _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, docRef.path)
            val fsErr = unwrapFirestoreError(e)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                subcollectionsPermissionDeniedForUid = uid
                val diagnosed = diagnosePermissionDenied(uid, docRef.path, fsErr)
                _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                return Result.failure(HandledSyncException(diagnosed, e))
            }
            Result.failure(e)
        }
    }

    suspend fun deleteCloudBookmark(animeId: String): Result<Unit> {
        val uid = currentUid() ?: return Result.success(Unit)
        if (shouldSkipSubcollectionOps(uid)) return Result.success(Unit)
        val userRef = userDoc(uid) ?: return Result.success(Unit)
        val docRef = userRef.collection("bookmarks").document(firestoreDocId(animeId))
        recentLocalBookmarkWrites[animeId] = System.currentTimeMillis()
        return try {
            docRef.delete().await()
            recentLocalBookmarkWrites[animeId] = System.currentTimeMillis()
            _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, docRef.path)
            val fsErr = unwrapFirestoreError(e)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                subcollectionsPermissionDeniedForUid = uid
                val diagnosed = diagnosePermissionDenied(uid, docRef.path, fsErr)
                _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                return Result.failure(HandledSyncException(diagnosed, e))
            }
            Result.failure(e)
        }
    }

    suspend fun pushFavorite(
        entity: FavoriteEntity,
        knownExists: Boolean? = null
    ): Result<Unit> {
        val uid = currentUid() ?: return Result.success(Unit)
        if (shouldSkipSubcollectionOps(uid)) return Result.success(Unit)
        val userRef = userDoc(uid) ?: return Result.success(Unit)
        val docRef = userRef.collection("favorites").document(firestoreDocId(entity.animeId))
        recentLocalFavoriteWrites[entity.animeId] = System.currentTimeMillis()
        return try {
            upsertPreservingCreatedAt(
                docRef = docRef,
                knownExists = knownExists,
                updatePayload = buildSavedAnimeUpdatePayload(
                    title = entity.title,
                    posterResName = entity.posterResName,
                    posterUrl = entity.posterUrl,
                    sourceSlug = entity.sourceSlug,
                    rating = entity.rating,
                    totalEpisodes = entity.totalEpisodes,
                    addedAtMs = entity.addedAt
                ),
                createPayloadProvider = {
                    buildSavedAnimeCreatePayload(
                        userId = uid,
                        animeId = entity.animeId,
                        title = entity.title,
                        posterResName = entity.posterResName,
                        posterUrl = entity.posterUrl,
                        sourceSlug = entity.sourceSlug,
                        rating = entity.rating,
                        totalEpisodes = entity.totalEpisodes,
                        addedAtMs = entity.addedAt
                    )
                }
            )
            recentLocalFavoriteWrites[entity.animeId] = System.currentTimeMillis()
            _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, docRef.path)
            val fsErr = unwrapFirestoreError(e)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                subcollectionsPermissionDeniedForUid = uid
                val diagnosed = diagnosePermissionDenied(uid, docRef.path, fsErr)
                _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                return Result.failure(HandledSyncException(diagnosed, e))
            }
            Result.failure(e)
        }
    }

    suspend fun deleteCloudFavorite(animeId: String): Result<Unit> {
        val uid = currentUid() ?: return Result.success(Unit)
        if (shouldSkipSubcollectionOps(uid)) return Result.success(Unit)
        val userRef = userDoc(uid) ?: return Result.success(Unit)
        val docRef = userRef.collection("favorites").document(firestoreDocId(animeId))
        recentLocalFavoriteWrites[animeId] = System.currentTimeMillis()
        return try {
            docRef.delete().await()
            recentLocalFavoriteWrites[animeId] = System.currentTimeMillis()
            _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, docRef.path)
            val fsErr = unwrapFirestoreError(e)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                subcollectionsPermissionDeniedForUid = uid
                val diagnosed = diagnosePermissionDenied(uid, docRef.path, fsErr)
                _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                return Result.failure(HandledSyncException(diagnosed, e))
            }
            Result.failure(e)
        }
    }

    suspend fun pushWatchHistoryAndProgress(
        history: WatchHistoryEntity,
        progress: EpisodeProgressEntity,
        forceImmediate: Boolean = false,
        knownHistoryExists: Boolean? = null,
        knownProgressExists: Boolean? = null
    ): Result<Unit> {
        val uid = currentUid() ?: return Result.success(Unit)
        if (shouldSkipSubcollectionOps(uid)) return Result.success(Unit)
        val userRef = userDoc(uid) ?: return Result.success(Unit)
        val now = System.currentTimeMillis()
        val prev = lastProgressWriteAt[progress.episodeId]
        if (!forceImmediate && prev != null) {
            val elapsedMs = now - prev.first
            val movedMs = abs(progress.positionMs - prev.second)
            if (elapsedMs < 3_500L && movedMs < 2_500L) {
                return Result.success(Unit)
            }
        }

        val histRef = userRef.collection("watch_history").document(firestoreDocId(history.animeId))
        val progRef = userRef.collection("episode_progress").document(firestoreDocId(progress.episodeId))
        recentLocalHistoryWrites[history.animeId] = now
        return try {
            upsertPreservingCreatedAt(
                docRef = histRef,
                knownExists = knownHistoryExists,
                updatePayload = buildWatchHistoryUpdatePayload(
                    animeTitle = history.animeTitle,
                    posterResName = history.posterResName,
                    posterUrl = history.posterUrl,
                    sourceSlug = history.sourceSlug,
                    episodeId = history.episodeId,
                    episodeNumber = history.episodeNumber,
                    episodeTitle = history.episodeTitle,
                    positionMs = history.positionMs,
                    durationMs = history.durationMs,
                    updatedAtMs = history.updatedAt
                ),
                createPayloadProvider = {
                    buildWatchHistoryCreatePayload(
                        userId = uid,
                        animeId = history.animeId,
                        animeTitle = history.animeTitle,
                        posterResName = history.posterResName,
                        posterUrl = history.posterUrl,
                        sourceSlug = history.sourceSlug,
                        episodeId = history.episodeId,
                        episodeNumber = history.episodeNumber,
                        episodeTitle = history.episodeTitle,
                        positionMs = history.positionMs,
                        durationMs = history.durationMs,
                        updatedAtMs = history.updatedAt
                    )
                }
            )
            upsertPreservingCreatedAt(
                docRef = progRef,
                knownExists = knownProgressExists,
                updatePayload = buildEpisodeProgressUpdatePayload(
                    positionMs = progress.positionMs,
                    durationMs = progress.durationMs,
                    updatedAtMs = progress.updatedAt
                ),
                createPayloadProvider = {
                    buildEpisodeProgressCreatePayload(
                        userId = uid,
                        episodeId = progress.episodeId,
                        animeId = progress.animeId,
                        positionMs = progress.positionMs,
                        durationMs = progress.durationMs,
                        updatedAtMs = progress.updatedAt
                    )
                }
            )
            val completedAt = System.currentTimeMillis()
            lastProgressWriteAt[progress.episodeId] = completedAt to progress.positionMs
            recentLocalHistoryWrites[history.animeId] = completedAt
            _syncStatus.value = CloudSyncStatus.Synced(completedAt)
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.WRITE, histRef.path)
            val fsErr = unwrapFirestoreError(e)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                subcollectionsPermissionDeniedForUid = uid
                val diagnosed = diagnosePermissionDenied(uid, histRef.path, fsErr)
                _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                return Result.failure(HandledSyncException(diagnosed, e))
            }
            Result.failure(e)
        }
    }

    suspend fun clearCloudWatchHistory(): Result<Unit> {
        val uid = currentUid() ?: return Result.success(Unit)
        if (shouldSkipSubcollectionOps(uid)) return Result.success(Unit)
        val userRef = userDoc(uid) ?: return Result.success(Unit)
        val colPath = "users/$uid/watch_history"
        lastLocalHistoryClearAtMs = System.currentTimeMillis()
        return try {
            deleteCollectionInBatches(userRef.collection("watch_history"))
            recentLocalHistoryWrites.clear()
            lastLocalHistoryClearAtMs = System.currentTimeMillis()
            _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, colPath)
            val fsErr = unwrapFirestoreError(e)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                subcollectionsPermissionDeniedForUid = uid
                val diagnosed = diagnosePermissionDenied(uid, colPath, fsErr)
                _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                return Result.failure(HandledSyncException(diagnosed, e))
            }
            Result.failure(e)
        }
    }

    suspend fun deleteAllUserCloudData(uid: String): Result<Unit> {
        if (uid.isBlank()) return Result.success(Unit)
        val firestore = db
        val userRef = userDoc(uid) ?: return Result.success(Unit)
        return try {
            stopSync()
            deleteCollectionInBatches(userRef.collection("bookmarks"))
            deleteCollectionInBatches(userRef.collection("favorites"))
            deleteCollectionInBatches(userRef.collection("watch_history"))
            deleteCollectionInBatches(userRef.collection("episode_progress"))
            runCatching { deleteCollectionInBatches(userRef.collection("xp_claims")) }

            if (firestore != null) {
                runCatching { firestore.collection("public_profiles").document(uid).delete().await() }
                runCatching {
                    deleteQueryInBatches(firestore.collection("user_activity").whereEqualTo("userId", uid))
                }
                runCatching {
                    deleteQueryInBatches(firestore.collection("friend_requests").whereEqualTo("fromUid", uid))
                }
                runCatching {
                    deleteQueryInBatches(firestore.collection("friend_requests").whereEqualTo("toUid", uid))
                }
                runCatching {
                    deleteQueryInBatches(firestore.collection("friendships").whereArrayContains("userIds", uid))
                }
                runCatching {
                    deleteQueryInBatches(firestore.collection("nobar_invitations").whereEqualTo("fromUid", uid))
                }
                runCatching {
                    deleteQueryInBatches(firestore.collection("nobar_invitations").whereEqualTo("toUid", uid))
                }
            }

            userRef.delete().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: Exception) {
            handleFirestoreError(e, OperationType.DELETE, userRef.path)
            Result.failure(e)
        }
    }

    private suspend fun syncUserAndMergeLocal(
        user: FirebaseUser,
        forceTokenRefresh: Boolean = false
    ): Result<Unit> = mergeMutex.withLock {
        val uid = user.uid
        val profileRef = userDoc(uid)
            ?: return@withLock Result.failure(IllegalStateException("Firestore tidak tersedia pada build ini."))
        var currentOpPath = profileRef.path
        var currentOpType = OperationType.GET
        try {
            runCatching { user.getIdToken(forceTokenRefresh).await() }
            val prefs = preferencesManager.preferencesFlow.first()
            val existingProfileSnap = getDocServerFirst(profileRef)
            if (!existingProfileSnap.exists()) {
                if (!existingProfileSnap.metadata.isFromCache) {
                    Log.w(
                        "CloudSync",
                        "Skip creating users/$uid during sync; account creation & status belong to registration/Verifier"
                    )
                }
            } else {
                val remoteProfile = existingProfileSnap.toObject(
                    FirestoreUserProfile::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                )
                val remoteDisplayName = remoteProfile?.displayName?.trim()?.takeIf { it.isNotBlank() }
                val authDisplayName = user.displayName?.trim()?.takeIf { it.isNotBlank() }
                val safeDisplayName = remoteDisplayName ?: authDisplayName ?: "Pengguna Animeindo"
                val safePhotoUrl = sanitizeHttpUrl(remoteProfile?.photoUrl)
                    ?: sanitizeHttpUrl(user.photoUrl?.toString())
                val remoteAccent = remoteProfile?.preferredAccent?.takeIf { it in VALID_ACCENT_KEYS }
                val safeAccent = remoteAccent ?: prefs.accentTheme.key
                // Do NOT force an unconditional write to users/{uid} merely because preferredAccent is unset;
                // Verifier-approved profiles omit preferredAccent and may restrict profile updates.
                val needsProfileUpdate = remoteDisplayName == null ||
                    (remoteProfile?.photoUrl == null && safePhotoUrl != null)
                if (needsProfileUpdate && canSafelyUpdateProfileDoc(existingProfileSnap, uid)) {
                    runCatching {
                        profileRef.update(
                            buildUpdateProfilePayload(
                                displayName = safeDisplayName,
                                photoUrl = safePhotoUrl,
                                preferredAccent = safeAccent
                            )
                        ).await()
                    }.onFailure { err ->
                        if (err is CancellationException) throw err
                        handleFirestoreError(err, OperationType.UPDATE, profileRef.path)
                    }
                }
                remoteAccent?.let { accentKey ->
                    preferencesManager.setAccentTheme(AccentTheme.fromKey(accentKey))
                }
            }

            // Merge Bookmarks
            currentOpPath = "users/$uid/bookmarks"
            currentOpType = OperationType.LIST
            val localBookmarks = dao.getAllBookmarksOnce().associateBy { it.animeId }
            val remoteBookmarkDocs = getQueryServerFirst(profileRef.collection("bookmarks"))
                .toObjects(FirestoreSavedAnime::class.java, DocumentSnapshot.ServerTimestampBehavior.ESTIMATE)
                .filter { it.animeId.isNotBlank() }
                .associateBy { it.animeId }

            val toUpsertLocalBookmarks = mutableListOf<BookmarkEntity>()
            remoteBookmarkDocs.values.forEach { remote ->
                val local = localBookmarks[remote.animeId]
                if (local == null || remote.addedAtMs > local.addedAt) {
                    toUpsertLocalBookmarks += BookmarkEntity(
                        animeId = remote.animeId,
                        title = cleanFirestoreString(remote.title, "Anime", 300),
                        posterResName = cleanOptionalFirestoreString(remote.posterResName, 150),
                        posterUrl = sanitizeHttpUrl(remote.posterUrl),
                        sourceSlug = cleanFirestoreString(remote.sourceSlug, "animeindo", 40),
                        rating = safeFirestoreRating(remote.rating),
                        totalEpisodes = remote.totalEpisodes.toInt(),
                        addedAt = remote.addedAtMs.coerceAtLeast(1L)
                    )
                }
            }
            if (toUpsertLocalBookmarks.isNotEmpty()) {
                dao.upsertBookmarks(toUpsertLocalBookmarks)
            }
            currentOpType = OperationType.WRITE
            localBookmarks.values.forEach { local ->
                val remote = remoteBookmarkDocs[local.animeId]
                if (remote == null || local.addedAt > remote.addedAtMs) {
                    pushBookmark(local, knownExists = remote != null).getOrThrow()
                }
            }

            // Merge Favorites
            currentOpPath = "users/$uid/favorites"
            currentOpType = OperationType.LIST
            val localFavorites = dao.getAllFavoritesOnce().associateBy { it.animeId }
            val remoteFavoriteDocs = getQueryServerFirst(profileRef.collection("favorites"))
                .toObjects(FirestoreSavedAnime::class.java, DocumentSnapshot.ServerTimestampBehavior.ESTIMATE)
                .filter { it.animeId.isNotBlank() }
                .associateBy { it.animeId }

            val toUpsertLocalFavorites = mutableListOf<FavoriteEntity>()
            remoteFavoriteDocs.values.forEach { remote ->
                val local = localFavorites[remote.animeId]
                if (local == null || remote.addedAtMs > local.addedAt) {
                    toUpsertLocalFavorites += FavoriteEntity(
                        animeId = remote.animeId,
                        title = cleanFirestoreString(remote.title, "Anime", 300),
                        posterResName = cleanOptionalFirestoreString(remote.posterResName, 150),
                        posterUrl = sanitizeHttpUrl(remote.posterUrl),
                        sourceSlug = cleanFirestoreString(remote.sourceSlug, "animeindo", 40),
                        rating = safeFirestoreRating(remote.rating),
                        totalEpisodes = remote.totalEpisodes.toInt(),
                        addedAt = remote.addedAtMs.coerceAtLeast(1L)
                    )
                }
            }
            if (toUpsertLocalFavorites.isNotEmpty()) {
                dao.upsertFavorites(toUpsertLocalFavorites)
            }
            currentOpType = OperationType.WRITE
            localFavorites.values.forEach { local ->
                val remote = remoteFavoriteDocs[local.animeId]
                if (remote == null || local.addedAt > remote.addedAtMs) {
                    pushFavorite(local, knownExists = remote != null).getOrThrow()
                }
            }

            // Merge Watch History
            currentOpPath = "users/$uid/watch_history"
            currentOpType = OperationType.LIST
            val localHistory = dao.getAllWatchHistoryOnce().associateBy { it.animeId }
            val remoteHistoryDocs = getQueryServerFirst(profileRef.collection("watch_history"))
                .toObjects(FirestoreWatchHistory::class.java, DocumentSnapshot.ServerTimestampBehavior.ESTIMATE)
                .filter { it.animeId.isNotBlank() }
                .associateBy { it.animeId }

            val toUpsertLocalHistory = mutableListOf<WatchHistoryEntity>()
            remoteHistoryDocs.values.forEach { remote ->
                val local = localHistory[remote.animeId]
                if (local == null || remote.updatedAtMs > local.updatedAt) {
                    toUpsertLocalHistory += WatchHistoryEntity(
                        animeId = remote.animeId,
                        animeTitle = cleanFirestoreString(remote.animeTitle, "Anime", 300),
                        posterResName = cleanOptionalFirestoreString(remote.posterResName, 150),
                        posterUrl = sanitizeHttpUrl(remote.posterUrl),
                        sourceSlug = cleanFirestoreString(remote.sourceSlug, "animeindo", 40),
                        episodeId = cleanFirestoreString(remote.episodeId, "ep_unknown", 350),
                        episodeNumber = remote.episodeNumber.toInt(),
                        episodeTitle = cleanOptionalFirestoreString(remote.episodeTitle, 300),
                        positionMs = remote.positionMs,
                        durationMs = remote.durationMs,
                        updatedAt = remote.updatedAtMs.coerceAtLeast(1L)
                    )
                }
            }
            if (toUpsertLocalHistory.isNotEmpty()) {
                dao.upsertWatchHistories(toUpsertLocalHistory)
            }

            // Merge Episode Progress
            currentOpPath = "users/$uid/episode_progress"
            currentOpType = OperationType.LIST
            val localProgress = dao.getAllEpisodeProgressOnce().associateBy { it.episodeId }
            val remoteProgressDocs = getQueryServerFirst(profileRef.collection("episode_progress"))
                .toObjects(FirestoreEpisodeProgress::class.java, DocumentSnapshot.ServerTimestampBehavior.ESTIMATE)
                .filter { it.episodeId.isNotBlank() }
                .associateBy { it.episodeId }

            val toUpsertLocalProgress = mutableListOf<EpisodeProgressEntity>()
            remoteProgressDocs.values.forEach { remote ->
                val local = localProgress[remote.episodeId]
                if (local == null || remote.updatedAtMs > local.updatedAt) {
                    toUpsertLocalProgress += EpisodeProgressEntity(
                        episodeId = remote.episodeId,
                        animeId = remote.animeId,
                        positionMs = remote.positionMs,
                        durationMs = remote.durationMs,
                        updatedAt = remote.updatedAtMs.coerceAtLeast(1L)
                    )
                }
            }
            if (toUpsertLocalProgress.isNotEmpty()) {
                dao.upsertEpisodeProgressList(toUpsertLocalProgress)
            }

            // Push newer local history & progress up
            currentOpPath = "users/$uid/watch_history"
            currentOpType = OperationType.WRITE
            localHistory.values.forEach { local ->
                val remote = remoteHistoryDocs[local.animeId]
                if (remote == null || local.updatedAt > remote.updatedAtMs) {
                    val remoteProg = remoteProgressDocs[local.episodeId]
                    val epProg = localProgress[local.episodeId] ?: EpisodeProgressEntity(
                        episodeId = local.episodeId,
                        animeId = local.animeId,
                        positionMs = local.positionMs,
                        durationMs = local.durationMs,
                        updatedAt = local.updatedAt
                    )
                    pushWatchHistoryAndProgress(
                        history = local,
                        progress = epProg,
                        forceImmediate = true,
                        knownHistoryExists = remote != null,
                        knownProgressExists = remoteProg != null
                    ).getOrThrow()
                }
            }
            currentOpPath = "users/$uid/episode_progress"
            currentOpType = OperationType.WRITE
            localProgress.values.forEach { local ->
                val remote = remoteProgressDocs[local.episodeId]
                if (remote == null || local.updatedAt > remote.updatedAtMs) {
                    val progRef = profileRef.collection("episode_progress").document(firestoreDocId(local.episodeId))
                    upsertPreservingCreatedAt(
                        docRef = progRef,
                        knownExists = remote != null,
                        updatePayload = buildEpisodeProgressUpdatePayload(
                            positionMs = local.positionMs,
                            durationMs = local.durationMs,
                            updatedAtMs = local.updatedAt
                        ),
                        createPayloadProvider = {
                            buildEpisodeProgressCreatePayload(
                                userId = uid,
                                episodeId = local.episodeId,
                                animeId = local.animeId,
                                positionMs = local.positionMs,
                                durationMs = local.durationMs,
                                updatedAtMs = local.updatedAt
                            )
                        }
                    )
                }
            }

            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (e: HandledSyncException) {
            Result.failure(e)
        } catch (e: Exception) {
            handleFirestoreError(e, currentOpType, currentOpPath)
            val fsErr = unwrapFirestoreError(e)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                if (isSubcollectionPath(currentOpPath)) {
                    subcollectionsPermissionDeniedForUid = uid
                }
                val diagnosed = diagnosePermissionDenied(uid, currentOpPath, fsErr)
                Result.failure(IllegalStateException(diagnosed, e))
            } else {
                Result.failure(e)
            }
        }
    }

    private suspend fun observeProfileRealtime(uid: String) {
        val docRef = userDoc(uid) ?: return
        docRef.snapshots(MetadataChanges.INCLUDE)
            .catch { error ->
                val firestoreError = unwrapFirestoreError(error)
                if (firestoreError == null && error is CancellationException) throw error
                if (auth?.currentUser?.uid == uid) {
                    val targetErr = firestoreError ?: error
                    handleFirestoreError(targetErr, OperationType.GET, docRef.path)
                    if (firestoreError?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                        val diagnosed = diagnosePermissionDenied(uid, docRef.path, firestoreError)
                        _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                    }
                }
            }
            .collect { snapshot ->
                if (auth?.currentUser?.uid != uid || !snapshot.exists()) return@collect
                val profile = snapshot.toObject(
                    FirestoreUserProfile::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                ) ?: return@collect
                profile.preferredAccent?.let { key ->
                    val target = AccentTheme.fromKey(key)
                    val current = preferencesManager.preferencesFlow.first().accentTheme
                    if (current != target) {
                        preferencesManager.setAccentTheme(target)
                    }
                }
            }
    }

    private suspend fun observeBookmarksRealtime(uid: String) {
        val userRef = userDoc(uid) ?: return
        var knownIds: Set<String> = emptySet()
        var baselineLoaded = false
        val colRef = userRef.collection("bookmarks")
        colRef.snapshots(MetadataChanges.INCLUDE)
            .catch { error ->
                val firestoreError = unwrapFirestoreError(error)
                if (firestoreError == null && error is CancellationException) throw error
                if (auth?.currentUser?.uid == uid) {
                    val targetErr = firestoreError ?: error
                    handleFirestoreError(targetErr, OperationType.LIST, colRef.path)
                    if (firestoreError?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                        subcollectionsPermissionDeniedForUid = uid
                        val diagnosed = diagnosePermissionDenied(uid, colRef.path, firestoreError)
                        _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                    }
                }
            }
            .collect { snapshot ->
                if (auth?.currentUser?.uid != uid) return@collect
                val remoteItems = snapshot.toObjects(
                    FirestoreSavedAnime::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                ).filter { it.animeId.isNotBlank() }

                val localById = dao.getAllBookmarksOnce().associateBy { it.animeId }
                val toUpsert = remoteItems.mapNotNull { remote ->
                    val local = localById[remote.animeId]
                    if (local == null || remote.addedAtMs > local.addedAt) {
                        BookmarkEntity(
                            animeId = remote.animeId,
                            title = cleanFirestoreString(remote.title, "Anime", 300),
                            posterResName = cleanOptionalFirestoreString(remote.posterResName, 150),
                            posterUrl = sanitizeHttpUrl(remote.posterUrl),
                            sourceSlug = cleanFirestoreString(remote.sourceSlug, "animeindo", 40),
                            rating = safeFirestoreRating(remote.rating),
                            totalEpisodes = remote.totalEpisodes.toInt(),
                            addedAt = remote.addedAtMs.coerceAtLeast(1L)
                        )
                    } else null
                }
                if (toUpsert.isNotEmpty()) {
                    dao.upsertBookmarks(toUpsert)
                }

                val currentIds = remoteItems.map { it.animeId }.toSet()
                val isAuthoritativeServerSnapshot =
                    !snapshot.metadata.isFromCache && !snapshot.metadata.hasPendingWrites()
                if (isAuthoritativeServerSnapshot) {
                    if (baselineLoaded) {
                        val now = System.currentTimeMillis()
                        val removed = (knownIds - currentIds).filterNot { animeId ->
                            val recentWriteAt = recentLocalBookmarkWrites[animeId]
                            recentWriteAt != null && (now - recentWriteAt) < LOCAL_WRITE_GRACE_MS
                        }
                        removed.forEach { dao.deleteBookmark(it) }
                    } else {
                        baselineLoaded = true
                    }
                    knownIds = currentIds
                    if (!shouldSkipSubcollectionOps(uid)) {
                        _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
                    }
                }
            }
    }

    private suspend fun observeFavoritesRealtime(uid: String) {
        val userRef = userDoc(uid) ?: return
        var knownIds: Set<String> = emptySet()
        var baselineLoaded = false
        val colRef = userRef.collection("favorites")
        colRef.snapshots(MetadataChanges.INCLUDE)
            .catch { error ->
                val firestoreError = unwrapFirestoreError(error)
                if (firestoreError == null && error is CancellationException) throw error
                if (auth?.currentUser?.uid == uid) {
                    val targetErr = firestoreError ?: error
                    handleFirestoreError(targetErr, OperationType.LIST, colRef.path)
                    if (firestoreError?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                        subcollectionsPermissionDeniedForUid = uid
                        val diagnosed = diagnosePermissionDenied(uid, colRef.path, firestoreError)
                        _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                    }
                }
            }
            .collect { snapshot ->
                if (auth?.currentUser?.uid != uid) return@collect
                val remoteItems = snapshot.toObjects(
                    FirestoreSavedAnime::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                ).filter { it.animeId.isNotBlank() }

                val localById = dao.getAllFavoritesOnce().associateBy { it.animeId }
                val toUpsert = remoteItems.mapNotNull { remote ->
                    val local = localById[remote.animeId]
                    if (local == null || remote.addedAtMs > local.addedAt) {
                        FavoriteEntity(
                            animeId = remote.animeId,
                            title = cleanFirestoreString(remote.title, "Anime", 300),
                            posterResName = cleanOptionalFirestoreString(remote.posterResName, 150),
                            posterUrl = sanitizeHttpUrl(remote.posterUrl),
                            sourceSlug = cleanFirestoreString(remote.sourceSlug, "animeindo", 40),
                            rating = safeFirestoreRating(remote.rating),
                            totalEpisodes = remote.totalEpisodes.toInt(),
                            addedAt = remote.addedAtMs.coerceAtLeast(1L)
                        )
                    } else null
                }
                if (toUpsert.isNotEmpty()) {
                    dao.upsertFavorites(toUpsert)
                }

                val currentIds = remoteItems.map { it.animeId }.toSet()
                val isAuthoritativeServerSnapshot =
                    !snapshot.metadata.isFromCache && !snapshot.metadata.hasPendingWrites()
                if (isAuthoritativeServerSnapshot) {
                    if (baselineLoaded) {
                        val now = System.currentTimeMillis()
                        val removed = (knownIds - currentIds).filterNot { animeId ->
                            val recentWriteAt = recentLocalFavoriteWrites[animeId]
                            recentWriteAt != null && (now - recentWriteAt) < LOCAL_WRITE_GRACE_MS
                        }
                        removed.forEach { dao.deleteFavorite(it) }
                    } else {
                        baselineLoaded = true
                    }
                    knownIds = currentIds
                    if (!shouldSkipSubcollectionOps(uid)) {
                        _syncStatus.value = CloudSyncStatus.Synced(System.currentTimeMillis())
                    }
                }
            }
    }

    private suspend fun observeWatchHistoryRealtime(uid: String) {
        val userRef = userDoc(uid) ?: return
        var knownIds: Set<String> = emptySet()
        var baselineLoaded = false
        val colRef = userRef.collection("watch_history")
        colRef.snapshots(MetadataChanges.INCLUDE)
            .catch { error ->
                val firestoreError = unwrapFirestoreError(error)
                if (firestoreError == null && error is CancellationException) throw error
                if (auth?.currentUser?.uid == uid) {
                    val targetErr = firestoreError ?: error
                    handleFirestoreError(targetErr, OperationType.LIST, colRef.path)
                    if (firestoreError?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                        subcollectionsPermissionDeniedForUid = uid
                        val diagnosed = diagnosePermissionDenied(uid, colRef.path, firestoreError)
                        _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                    }
                }
            }
            .collect { snapshot ->
                if (auth?.currentUser?.uid != uid) return@collect
                val remoteItems = snapshot.toObjects(
                    FirestoreWatchHistory::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                ).filter { it.animeId.isNotBlank() }

                val now = System.currentTimeMillis()
                val clearedRecently = (now - lastLocalHistoryClearAtMs) < LOCAL_WRITE_GRACE_MS
                val localById = dao.getAllWatchHistoryOnce().associateBy { it.animeId }
                val toUpsert = if (clearedRecently) {
                    emptyList()
                } else {
                    remoteItems.mapNotNull { remote ->
                        val local = localById[remote.animeId]
                        if (local == null || remote.updatedAtMs > local.updatedAt) {
                            WatchHistoryEntity(
                                animeId = remote.animeId,
                                animeTitle = cleanFirestoreString(remote.animeTitle, "Anime", 300),
                                posterResName = cleanOptionalFirestoreString(remote.posterResName, 150),
                                posterUrl = sanitizeHttpUrl(remote.posterUrl),
                                sourceSlug = cleanFirestoreString(remote.sourceSlug, "animeindo", 40),
                                episodeId = cleanFirestoreString(remote.episodeId, "ep_unknown", 350),
                                episodeNumber = remote.episodeNumber.toInt(),
                                episodeTitle = cleanOptionalFirestoreString(remote.episodeTitle, 300),
                                positionMs = remote.positionMs,
                                durationMs = remote.durationMs,
                                updatedAt = remote.updatedAtMs.coerceAtLeast(1L)
                            )
                        } else null
                    }
                }
                if (toUpsert.isNotEmpty()) {
                    dao.upsertWatchHistories(toUpsert)
                }

                val currentIds = remoteItems.map { it.animeId }.toSet()
                val isAuthoritativeServerSnapshot =
                    !snapshot.metadata.isFromCache && !snapshot.metadata.hasPendingWrites()
                if (isAuthoritativeServerSnapshot) {
                    if (baselineLoaded) {
                        val removed = (knownIds - currentIds).filterNot { animeId ->
                            val recentWriteAt = recentLocalHistoryWrites[animeId]
                            recentWriteAt != null && (now - recentWriteAt) < LOCAL_WRITE_GRACE_MS
                        }
                        removed.forEach { dao.deleteWatchHistory(it) }
                    } else {
                        baselineLoaded = true
                    }
                    knownIds = currentIds
                }
            }
    }

    private suspend fun observeEpisodeProgressRealtime(uid: String) {
        val userRef = userDoc(uid) ?: return
        val colRef = userRef.collection("episode_progress")
        colRef.snapshots(MetadataChanges.INCLUDE)
            .catch { error ->
                val firestoreError = unwrapFirestoreError(error)
                if (firestoreError == null && error is CancellationException) throw error
                if (auth?.currentUser?.uid == uid) {
                    val targetErr = firestoreError ?: error
                    handleFirestoreError(targetErr, OperationType.LIST, colRef.path)
                    if (firestoreError?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                        subcollectionsPermissionDeniedForUid = uid
                        val diagnosed = diagnosePermissionDenied(uid, colRef.path, firestoreError)
                        _syncStatus.value = CloudSyncStatus.Error(diagnosed)
                    }
                }
            }
            .collect { snapshot ->
                if (auth?.currentUser?.uid != uid) return@collect
                val remoteItems = snapshot.toObjects(
                    FirestoreEpisodeProgress::class.java,
                    DocumentSnapshot.ServerTimestampBehavior.ESTIMATE
                ).filter { it.episodeId.isNotBlank() }

                val localById = dao.getAllEpisodeProgressOnce().associateBy { it.episodeId }
                val toUpsert = remoteItems.mapNotNull { remote ->
                    val local = localById[remote.episodeId]
                    if (local == null || remote.updatedAtMs > local.updatedAt) {
                        EpisodeProgressEntity(
                            episodeId = remote.episodeId,
                            animeId = remote.animeId,
                            positionMs = remote.positionMs,
                            durationMs = remote.durationMs,
                            updatedAt = remote.updatedAtMs.coerceAtLeast(1L)
                        )
                    } else null
                }
                if (toUpsert.isNotEmpty()) {
                    dao.upsertEpisodeProgressList(toUpsert)
                }
            }
    }

    private suspend fun getDocServerFirst(docRef: DocumentReference): DocumentSnapshot {
        return try {
            docRef.get(Source.SERVER).await()
        } catch (e: CancellationException) {
            throw e
        } catch (err: Exception) {
            val fsErr = unwrapFirestoreError(err)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) throw err
            docRef.get().await()
        }
    }

    private suspend fun getQueryServerFirst(query: Query): QuerySnapshot {
        return try {
            query.get(Source.SERVER).await()
        } catch (e: CancellationException) {
            throw e
        } catch (err: Exception) {
            val fsErr = unwrapFirestoreError(err)
            if (fsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) throw err
            query.get().await()
        }
    }

    private suspend fun upsertPreservingCreatedAt(
        docRef: DocumentReference,
        updatePayload: Map<String, Any>,
        createPayloadProvider: () -> Map<String, Any>,
        knownExists: Boolean? = null
    ) {
        val docExists = knownExists ?: getDocServerFirst(docRef).exists()
        if (!docExists) {
            try {
                docRef.set(createPayloadProvider()).await()
                return
            } catch (e: FirebaseFirestoreException) {
                if (e.code == FirebaseFirestoreException.Code.ALREADY_EXISTS ||
                    e.code == FirebaseFirestoreException.Code.PERMISSION_DENIED
                ) {
                    val serverExists = runCatching { docRef.get(Source.SERVER).await().exists() }
                        .getOrDefault(false)
                    if (serverExists) {
                        docRef.update(updatePayload).await()
                        return
                    }
                }
                throw e
            }
        }
        try {
            docRef.update(updatePayload).await()
        } catch (e: FirebaseFirestoreException) {
            if (e.code == FirebaseFirestoreException.Code.NOT_FOUND) {
                docRef.set(createPayloadProvider()).await()
            } else {
                throw e
            }
        }
    }

    private suspend fun deleteCollectionInBatches(
        collection: CollectionReference
    ) {
        val firestore = db ?: return
        val snapshot = getQueryServerFirst(collection)
        if (snapshot.isEmpty) return
        val docs = snapshot.documents
        docs.chunked(400).forEach { chunk ->
            val batch = firestore.batch()
            chunk.forEach { batch.delete(it.reference) }
            batch.commit().await()
        }
    }

    private suspend fun deleteQueryInBatches(
        query: Query
    ) {
        val firestore = db ?: return
        val snapshot = getQueryServerFirst(query)
        if (snapshot.isEmpty) return
        snapshot.documents.chunked(400).forEach { chunk ->
            val batch = firestore.batch()
            chunk.forEach { batch.delete(it.reference) }
            batch.commit().await()
        }
    }

    private fun canSafelyUpdateProfileDoc(snapshot: DocumentSnapshot, uid: String): Boolean {
        if (!snapshot.exists()) return false
        if (!snapshot.contains("userId")) return true
        return snapshot.get("userId") == uid
    }

    private suspend fun diagnosePermissionDenied(
        uid: String,
        path: String,
        exception: FirebaseFirestoreException
    ): String {
        val firestore = db ?: return exception.localizedMessage
            ?: "PERMISSION_DENIED: Missing or insufficient permissions."
        val userSnap = runCatching {
            firestore.collection("users").document(uid).get(Source.SERVER).await()
        }.getOrNull()
        val reqSnap = runCatching {
            firestore.collection("account_requests").document(uid).get(Source.SERVER).await()
        }.getOrNull()

        val diagnosis = formatPermissionDeniedDiagnosis(
            uid = uid,
            path = path,
            usersExists = userSnap?.exists() == true,
            usersStatus = userSnap?.getString("status"),
            usersCanLogin = userSnap?.get("canLogin") as? Boolean,
            usersBlocked = userSnap?.get("blocked") as? Boolean,
            usersHasUserId = userSnap?.contains("userId") == true,
            usersUserId = userSnap?.getString("userId"),
            reqExists = reqSnap?.exists() == true,
            reqStatus = reqSnap?.getString("status"),
            reqCanLogin = reqSnap?.get("canLogin") as? Boolean,
            reqBlocked = reqSnap?.get("blocked") as? Boolean,
            rawMessage = exception.localizedMessage ?: "PERMISSION_DENIED"
        )
        Log.w(
            "CloudSync",
            "PERMISSION_DENIED diag | path=$path | uid=$uid | " +
                "users(exists=${userSnap?.exists() == true}, status=${userSnap?.getString("status")}, " +
                "canLogin=${userSnap?.get("canLogin")}, blocked=${userSnap?.get("blocked")}, " +
                "userIdMatch=${userSnap?.getString("userId") == uid}) | " +
                "account_requests(exists=${reqSnap?.exists() == true}, status=${reqSnap?.getString("status")}, " +
                "canLogin=${reqSnap?.get("canLogin")}, blocked=${reqSnap?.get("blocked")}) | " +
                "diagnosis=$diagnosis"
        )
        return diagnosis
    }

    private fun unwrapFirestoreError(error: Throwable): FirebaseFirestoreException? =
        generateSequence(error) { it.cause }
            .filterIsInstance<FirebaseFirestoreException>()
            .firstOrNull()
}

internal fun formatPermissionDeniedDiagnosis(
    uid: String,
    path: String,
    usersExists: Boolean,
    usersStatus: String?,
    usersCanLogin: Boolean?,
    usersBlocked: Boolean?,
    usersHasUserId: Boolean,
    usersUserId: String?,
    reqExists: Boolean,
    reqStatus: String?,
    reqCanLogin: Boolean?,
    reqBlocked: Boolean?,
    rawMessage: String
): String {
    val normUserStatus = usersStatus?.trim()?.uppercase(Locale.ROOT)
    val normReqStatus = reqStatus?.trim()?.uppercase(Locale.ROOT)
    val isSubcollection = path.contains("/bookmarks") ||
        path.contains("/favorites") ||
        path.contains("/watch_history") ||
        path.contains("/episode_progress")

    return when {
        usersBlocked == true || reqBlocked == true || normUserStatus == "BLOCKED" || normReqStatus == "BLOCKED" ->
            "Sinkronisasi ditolak Firestore Rules: akun $uid berstatus BLOCKED. Data lokal perangkat tetap aman."
        normUserStatus == "REJECTED" || normReqStatus == "REJECTED" ->
            "Sinkronisasi ditolak Firestore Rules: akun $uid berstatus REJECTED. Data lokal perangkat tetap aman."
        reqExists && normReqStatus == "APPROVED" && reqCanLogin == false ->
            "Sinkronisasi ditolak Firestore Rules: dokumen account_requests/$uid masih memiliki status APPROVED dengan canLogin=false. Verifier harus menyinkronkan account_requests.canLogin=true. Data lokal perangkat tetap aman."
        reqExists && normReqStatus == "PENDING" && usersExists && normUserStatus == "APPROVED" && usersCanLogin == true ->
            "Sinkronisasi ditolak Firestore Rules: dokumen account_requests/$uid masih berstatus PENDING (canLogin=$reqCanLogin) sedangkan users/$uid sudah APPROVED. Verifier harus menyinkronkan status account_requests/$uid ke APPROVED. Data lokal perangkat tetap aman."
        usersExists && normUserStatus == "APPROVED" && usersCanLogin != true ->
            "Sinkronisasi ditolak Firestore Rules: dokumen users/$uid memiliki canLogin=$usersCanLogin (wajib boolean true). Data lokal perangkat tetap aman."
        !usersExists && (!reqExists || normReqStatus != "APPROVED") ->
            "Sinkronisasi ditolak Firestore Rules: status akun belum APPROVED pada users/$uid maupun account_requests/$uid. Data lokal perangkat tetap aman."
        path == "users/$uid" && usersExists && usersHasUserId && usersUserId != uid ->
            "Sinkronisasi profil ditolak Firestore Rules: field userId pada users/$uid (${usersUserId ?: "null"}) tidak cocok dengan UID. Data lokal perangkat tetap aman."
        isSubcollection && usersExists && normUserStatus == "APPROVED" && usersCanLogin == true ->
            "Sinkronisasi subkoleksi $path ditolak Firestore Rules aktif meskipun akun sudah APPROVED (account_requests=$normReqStatus/canLogin=$reqCanLogin). Pastikan firestore.rules terpadu di repository Animeindo Verifier mengizinkan subkoleksi users/{userId}/(bookmarks,favorites,watch_history,episode_progress). Data lokal perangkat tetap aman."
        else ->
            "Sinkronisasi ditolak Firestore Rules pada $path ($rawMessage). Periksa App Check / firestore.rules aktif. Data lokal perangkat tetap aman."
    }
}
