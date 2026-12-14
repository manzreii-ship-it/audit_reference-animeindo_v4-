package com.example.data.remote

import android.content.Context
import android.util.Log
import com.example.domain.model.AuthUser
import com.google.firebase.Firebase
import com.google.firebase.FirebaseApp
import com.google.firebase.FirebaseNetworkException
import com.google.firebase.FirebaseTooManyRequestsException
import com.google.firebase.appcheck.FirebaseAppCheck
import com.google.firebase.auth.EmailAuthProvider
import com.google.firebase.auth.FirebaseAuth
import com.google.firebase.auth.FirebaseAuthException
import com.google.firebase.auth.FirebaseAuthInvalidCredentialsException
import com.google.firebase.auth.FirebaseAuthInvalidUserException
import com.google.firebase.auth.FirebaseAuthRecentLoginRequiredException
import com.google.firebase.auth.FirebaseAuthUserCollisionException
import com.google.firebase.auth.FirebaseUser
import com.google.firebase.auth.UserProfileChangeRequest
import com.google.firebase.auth.auth
import com.google.firebase.firestore.FieldValue
import com.google.firebase.firestore.FirebaseFirestore
import com.google.firebase.firestore.FirebaseFirestoreException
import com.google.firebase.firestore.MetadataChanges
import com.google.firebase.firestore.Source
import com.google.firebase.firestore.snapshots
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.channels.awaitClose
import kotlinx.coroutines.flow.Flow
import kotlinx.coroutines.flow.callbackFlow
import kotlinx.coroutines.flow.catch
import kotlinx.coroutines.flow.combine
import kotlinx.coroutines.flow.flowOf
import kotlinx.coroutines.flow.map
import kotlinx.coroutines.flow.mapNotNull
import kotlinx.coroutines.tasks.await
import kotlinx.coroutines.withContext
import java.util.Locale
import java.util.UUID

private const val ACCOUNT_AUTH_TAG = "AccountAuthHelper"
private const val FIRESTORE_DB_RES_NAME = "firestore_database_id"
private const val SYNTHETIC_INTERNAL_SUFFIX = "@auth.animeindo.internal"

object AccountInputValidator {
    private val USERNAME_REGEX = Regex("^[a-zA-Z0-9_]{3,24}$")
    private val SIMPLE_EMAIL_REGEX = Regex("^[^\\s@]+@[^\\s@]+\\.[^\\s@]{2,}$")

    fun normalizeUsername(raw: String): String = raw.trim()

    fun normalizeUsernameLower(raw: String): String = raw.trim().lowercase(Locale.ROOT)

    fun toSyntheticAuthEmail(username: String): String =
        "${normalizeUsernameLower(username)}$SYNTHETIC_INTERNAL_SUFFIX"

    fun validateRegistration(
        emailOptional: String,
        username: String,
        password: String,
        confirmPassword: String
    ): String? {
        val cleanUsername = normalizeUsername(username)
        if (!USERNAME_REGEX.matches(cleanUsername)) {
            return "Username harus 3-24 karakter (huruf, angka, atau garis bawah _ tanpa spasi)."
        }
        val cleanEmail = emailOptional.trim()
        if (cleanEmail.isNotEmpty() && (cleanEmail.length > 160 || !SIMPLE_EMAIL_REGEX.matches(cleanEmail))) {
            return "Format email opsional tidak valid. Kosongkan saja jika tidak ingin mengisi email."
        }
        if (password.length < 6 || password.length > 128) {
            return "Password minimal 6 karakter dan maksimal 128 karakter."
        }
        if (confirmPassword != password) {
            return "Konfirmasi password tidak cocok dengan password."
        }
        return null
    }

    fun validateLogin(username: String, password: String): String? {
        val cleanUsername = normalizeUsername(username)
        if (!USERNAME_REGEX.matches(cleanUsername)) {
            return "Username harus 3-24 karakter (huruf, angka, atau garis bawah _ tanpa spasi)."
        }
        if (password.isEmpty() || password.length > 128) {
            return "Password wajib diisi."
        }
        return null
    }

    fun validatePasswordChange(
        currentPassword: String,
        newPassword: String,
        confirmNewPassword: String
    ): String? {
        if (currentPassword.isEmpty() || currentPassword.length > 128) {
            return "Masukkan password Anda saat ini."
        }
        if (newPassword.length < 6 || newPassword.length > 128) {
            return "Password baru minimal 6 karakter dan maksimal 128 karakter."
        }
        if (confirmNewPassword != newPassword) {
            return "Konfirmasi password baru tidak cocok."
        }
        if (newPassword == currentPassword) {
            return "Password baru harus berbeda dari password saat ini."
        }
        return null
    }

    fun validatePasswordResetRequest(
        username: String,
        contactEmailOptional: String,
        noteOptional: String
    ): String? {
        val cleanUsername = normalizeUsername(username)
        if (!USERNAME_REGEX.matches(cleanUsername)) {
            return "Username harus 3-24 karakter (huruf, angka, atau garis bawah _ tanpa spasi)."
        }
        val cleanEmail = contactEmailOptional.trim()
        if (cleanEmail.isNotEmpty() && (cleanEmail.length > 160 || !SIMPLE_EMAIL_REGEX.matches(cleanEmail))) {
            return "Format email kontak tidak valid."
        }
        if (noteOptional.trim().length > 300) {
            return "Catatan maksimal 300 karakter."
        }
        return null
    }
}

sealed interface RegisterOutcome {
    data class PendingApproval(
        val username: String,
        val message: String
    ) : RegisterOutcome

    data class Error(val message: String) : RegisterOutcome
}

sealed interface LoginOutcome {
    data class Approved(
        val user: AuthUser,
        val contactEmail: String?
    ) : LoginOutcome

    data class Pending(val message: String) : LoginOutcome

    data class Rejected(
        val message: String,
        val reason: String? = null
    ) : LoginOutcome

    data class Error(val message: String) : LoginOutcome
}

sealed interface SessionStatusCheck {
    data class Approved(val contactEmail: String?, val username: String?) : SessionStatusCheck
    data class Pending(val message: String) : SessionStatusCheck
    data class Rejected(val message: String) : SessionStatusCheck
    data object UnknownOffline : SessionStatusCheck
}

internal data class AccountDocSnapshot(
    val exists: Boolean,
    val userId: String? = null,
    val uidField: String? = null,
    val email: String? = null,
    val username: String? = null,
    val usernameLower: String? = null,
    val status: String? = null,
    val canLogin: Boolean? = null,
    val blocked: Boolean? = null,
    val blockReason: String? = null,
    val rejectionReason: String? = null,
    val contactEmail: String? = null
)

internal data class UsernameIndexSnapshot(
    val exists: Boolean,
    val userId: String? = null,
    val uidField: String? = null,
    val username: String? = null,
    val usernameLower: String? = null,
    val permissionDenied: Boolean = false
)

internal sealed interface AccountAccessEvaluation {
    data class Approved(
        val username: String?,
        val contactEmail: String?
    ) : AccountAccessEvaluation

    data class Pending(val message: String) : AccountAccessEvaluation

    data class Rejected(
        val message: String,
        val reason: String? = null
    ) : AccountAccessEvaluation
}

fun firebaseAuthOrNull(context: Context? = null): FirebaseAuth? {
    val initialized = if (context != null) {
        val appCtx = context.applicationContext
        if (FirebaseApp.getApps(appCtx).isEmpty()) {
            runCatching { FirebaseApp.initializeApp(appCtx) }
        }
        FirebaseApp.getApps(appCtx).isNotEmpty()
    } else {
        runCatching {
            FirebaseApp.getInstance()
            true
        }.getOrDefault(false)
    }
    return if (initialized) runCatching { Firebase.auth }.getOrNull() else null
}

fun FirebaseAuth.authStateFlow(): Flow<FirebaseUser?> = callbackFlow {
    val listener = FirebaseAuth.AuthStateListener { auth ->
        trySend(auth.currentUser)
    }
    addAuthStateListener(listener)
    awaitClose { removeAuthStateListener(listener) }
}

fun FirebaseAuth?.authStateFlowOrEmpty(): Flow<FirebaseUser?> =
    this?.authStateFlow() ?: flowOf(null)

fun FirebaseUser.toAuthUser(contactEmailOverride: String? = null): AuthUser {
    val sanitizedEmail = contactEmailOverride?.trim()?.takeIf { it.isNotBlank() }
        ?: email?.trim()?.takeIf {
            it.isNotBlank() && !it.endsWith(SYNTHETIC_INTERNAL_SUFFIX, ignoreCase = true)
        }
    return AuthUser(
        uid = uid,
        displayName = displayName?.trim()?.takeIf { it.isNotBlank() } ?: "Pengguna Animeindo",
        email = sanitizedEmail,
        photoUrl = photoUrl?.toString()?.takeIf { it.isNotBlank() }
    )
}

object AccountRegistrationPayloads {
    fun buildUserProfilePayload(
        uid: String,
        username: String,
        usernameLower: String,
        contactEmail: String?,
        syntheticEmail: String
    ): Map<String, Any> = buildMap {
        put("userId", uid)
        put("username", username)
        put("usernameLower", usernameLower)
        put("displayName", username)
        put("email", syntheticEmail)
        if (!contactEmail.isNullOrBlank()) {
            put("contactEmail", contactEmail)
        }
        put("status", "PENDING")
        put("canLogin", false)
        put("role", "user")
        put("blocked", false)
        put("createdAt", FieldValue.serverTimestamp())
        put("updatedAt", FieldValue.serverTimestamp())
    }

    fun buildAccountRequestPayload(
        uid: String,
        username: String,
        usernameLower: String,
        contactEmail: String?,
        syntheticEmail: String
    ): Map<String, Any> = buildMap {
        put("userId", uid)
        put("username", username)
        put("usernameLower", usernameLower)
        put("email", syntheticEmail)
        if (!contactEmail.isNullOrBlank()) {
            put("contactEmail", contactEmail)
            put("contactEmailLower", contactEmail.lowercase(Locale.ROOT))
        }
        put("status", "PENDING")
        put("canLogin", false)
        put("role", "user")
        put("blocked", false)
        put("createdAt", FieldValue.serverTimestamp())
        put("updatedAt", FieldValue.serverTimestamp())
    }

    fun buildUsernameIndexPayload(
        uid: String,
        username: String,
        usernameLower: String
    ): Map<String, Any> = mapOf(
        "userId" to uid,
        "username" to username,
        "usernameLower" to usernameLower,
        "createdAt" to FieldValue.serverTimestamp()
    )
}

object AccountAuthHelper {

    const val DEFAULT_FIRESTORE_DATABASE_ID =
        "ai-studio-android-animeind-b472688a-0588-4a13-9300-51378d78c810"

    private fun resolveStringResource(context: Context, name: String): String? {
        val resId = context.resources.getIdentifier(name, "string", context.packageName)
        if (resId == 0) return null
        return runCatching { context.getString(resId) }
            .getOrNull()
            ?.trim()
            ?.takeIf { it.isNotBlank() }
    }

    fun resolveDatabaseId(context: Context? = null): String {
        val fromRes = context?.let { resolveStringResource(it.applicationContext, FIRESTORE_DB_RES_NAME) }
        return fromRes?.takeIf { it.isNotBlank() } ?: DEFAULT_FIRESTORE_DATABASE_ID
    }

    fun resolveFirestore(context: Context): FirebaseFirestore? {
        val appCtx = context.applicationContext
        if (FirebaseApp.getApps(appCtx).isEmpty()) {
            runCatching { FirebaseApp.initializeApp(appCtx) }
        }
        if (FirebaseApp.getApps(appCtx).isEmpty()) return null
        val dbId = resolveDatabaseId(appCtx)
        return runCatching {
            FirebaseFirestore.getInstance(dbId)
        }.getOrNull()
    }

    suspend fun registerAccount(
        context: Context,
        emailOptional: String,
        username: String,
        password: String,
        confirmPassword: String
    ): RegisterOutcome {
        val validationError = AccountInputValidator.validateRegistration(
            emailOptional = emailOptional,
            username = username,
            password = password,
            confirmPassword = confirmPassword
        )
        if (validationError != null) {
            return RegisterOutcome.Error(validationError)
        }

        val firebaseAuth = firebaseAuthOrNull(context)
            ?: return RegisterOutcome.Error("Konfigurasi Firebase Auth belum terpasang pada build APK ini.")
        val db = resolveFirestore(context)
            ?: return RegisterOutcome.Error("Konfigurasi Cloud Firestore belum terpasang pada build APK ini.")

        val cleanUsername = AccountInputValidator.normalizeUsername(username)
        val usernameLower = AccountInputValidator.normalizeUsernameLower(cleanUsername)
        val syntheticEmail = AccountInputValidator.toSyntheticAuthEmail(cleanUsername)
        val cleanEmail = emailOptional.trim().takeIf { it.isNotEmpty() }

        var createdUser: FirebaseUser? = null
        var registrationCommitted = false
        return try {
            val authResult = firebaseAuth
                .createUserWithEmailAndPassword(syntheticEmail, password)
                .await()
            val firebaseUser = authResult.user
                ?: return RegisterOutcome.Error("Gagal membuat akun di Firebase Authentication.")
            createdUser = firebaseUser

            runCatching {
                val profileUpdate = UserProfileChangeRequest.Builder()
                    .setDisplayName(cleanUsername)
                    .build()
                firebaseUser.updateProfile(profileUpdate).await()
            }

            val tokenResult = firebaseUser.getIdToken(true).await()
            if (tokenResult.token.isNullOrBlank() || firebaseAuth.currentUser?.uid != firebaseUser.uid) {
                return RegisterOutcome.Error(
                    "Token sesi Firebase Authentication belum siap. Silakan coba daftar lagi."
                )
            }

            val uid = firebaseUser.uid
            val userProfilePayload = AccountRegistrationPayloads.buildUserProfilePayload(
                uid = uid,
                username = cleanUsername,
                usernameLower = usernameLower,
                contactEmail = cleanEmail,
                syntheticEmail = syntheticEmail
            )
            val accountRequestPayload = AccountRegistrationPayloads.buildAccountRequestPayload(
                uid = uid,
                username = cleanUsername,
                usernameLower = usernameLower,
                contactEmail = cleanEmail,
                syntheticEmail = syntheticEmail
            )
            val usernameIndexPayload = AccountRegistrationPayloads.buildUsernameIndexPayload(
                uid = uid,
                username = cleanUsername,
                usernameLower = usernameLower
            )

            val batch = db.batch()
            batch.set(db.collection("users").document(uid), userProfilePayload)
            batch.set(db.collection("account_requests").document(uid), accountRequestPayload)
            batch.set(db.collection("username_index").document(usernameLower), usernameIndexPayload)
            batch.commit().await()
            registrationCommitted = true

            // Catat audit log terpisah (best-effort) agar kegagalan audit tidak menggagalkan batch registrasi
            runCatching {
                db.collection("audit_logs")
                    .document(UUID.randomUUID().toString())
                    .set(
                        mapOf(
                            "action" to "REGISTER_ACCOUNT",
                            "actorUid" to uid,
                            "actorType" to "USER",
                            "targetUserId" to uid,
                            "targetUsername" to cleanUsername,
                            "details" to "Registrasi akun baru (status awal: PENDING, canLogin: false, role: user)",
                            "createdAt" to FieldValue.serverTimestamp()
                        )
                    )
                    .await()
            }

            RegisterOutcome.PendingApproval(
                username = cleanUsername,
                message = "Registrasi berhasil! Akun \"$cleanUsername\" berstatus PENDING dan sedang menunggu persetujuan admin."
            )
        } catch (e: CancellationException) {
            throw e
        } catch (e: FirebaseAuthUserCollisionException) {
            RegisterOutcome.Error("Username \"$cleanUsername\" sudah terdaftar. Silakan gunakan username lain.")
        } catch (e: FirebaseAuthException) {
            Log.w(ACCOUNT_AUTH_TAG, "FirebaseAuth register error: ${e.errorCode}")
            RegisterOutcome.Error(mapFirebaseAuthRegisterError(e, cleanUsername))
        } catch (e: FirebaseNetworkException) {
            RegisterOutcome.Error("Koneksi internet bermasalah saat mendaftar. Periksa jaringan lalu coba lagi.")
        } catch (e: FirebaseFirestoreException) {
            val uidForLog = createdUser?.uid ?: "unknown"
            handleFirestoreError(
                exception = e,
                operationType = OperationType.CREATE,
                path = "users/$uidForLog,account_requests/$uidForLog,username_index/$usernameLower"
            )
            Log.w(ACCOUNT_AUTH_TAG, "Firestore register batch error (${e.code}): ${e.message}")
            val userMsg = if (e.code == FirebaseFirestoreException.Code.PERMISSION_DENIED && createdUser != null) {
                diagnoseRegistrationPermissionDenied(
                    context = context,
                    db = db,
                    uid = createdUser.uid,
                    cleanUsername = cleanUsername,
                    usernameLower = usernameLower,
                    cleanEmail = cleanEmail,
                    syntheticEmail = syntheticEmail,
                    batchException = e
                )
            } else {
                mapRegistrationFirestoreErrorMessage(
                    code = e.code,
                    rawMessage = e.message,
                    username = cleanUsername
                )
            }
            RegisterOutcome.Error(userMsg)
        } catch (e: Exception) {
            Log.w(ACCOUNT_AUTH_TAG, "Register unexpected error: ${e.javaClass.simpleName}")
            RegisterOutcome.Error("Gagal mendaftarkan akun. Periksa koneksi internet Anda lalu coba lagi.")
        } finally {
            // Rollback akun Firebase Auth jika WriteBatch Firestore gagal atau dibatalkan agar tidak ada akun yatim,
            // lalu selalu signOut karena akun PENDING (canLogin = false) tidak boleh tetap login.
            withContext(NonCancellable) {
                if (!registrationCommitted && createdUser != null) {
                    val rollbackResult = runCatching {
                        createdUser.delete().await()
                    }
                    if (rollbackResult.isFailure) {
                        Log.e(
                            ACCOUNT_AUTH_TAG,
                            "Gagal rollback Auth user (${createdUser.uid}): ${rollbackResult.exceptionOrNull()?.message}"
                        )
                    }
                }
                runCatching { firebaseAuth.signOut() }
            }
        }
    }

    suspend fun loginWithUsername(
        context: Context,
        username: String,
        password: String
    ): LoginOutcome {
        val validationError = AccountInputValidator.validateLogin(username, password)
        if (validationError != null) {
            return LoginOutcome.Error(validationError)
        }

        val firebaseAuth = firebaseAuthOrNull(context)
            ?: return LoginOutcome.Error("Konfigurasi Firebase Auth belum terpasang pada build APK ini.")
        val db = resolveFirestore(context)
            ?: return LoginOutcome.Error("Konfigurasi Cloud Firestore belum terpasang pada build APK ini.")

        val cleanUsername = AccountInputValidator.normalizeUsername(username)
        val expectedUsernameLower = AccountInputValidator.normalizeUsernameLower(cleanUsername)
        val syntheticEmail = AccountInputValidator.toSyntheticAuthEmail(cleanUsername)

        return try {
            val authResult = firebaseAuth
                .signInWithEmailAndPassword(syntheticEmail, password)
                .await()
            val firebaseUser = authResult.user
                ?: return LoginOutcome.Error("Gagal memuat sesi pengguna dari Firebase Authentication.")

            val authEmailLower = firebaseUser.email?.trim()?.lowercase(Locale.ROOT)
            if (authEmailLower != null && authEmailLower != syntheticEmail) {
                withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                return LoginOutcome.Rejected(
                    message = "Identitas email internal Firebase Authentication tidak sesuai dengan username \"$cleanUsername\"."
                )
            }

            runCatching { firebaseUser.getIdToken(true).await() }

            val userDocSnap = try {
                db.collection("users")
                    .document(firebaseUser.uid)
                    .get(Source.SERVER)
                    .await()
            } catch (e: CancellationException) {
                throw e
            } catch (e: FirebaseFirestoreException) {
                withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                return when (e.code) {
                    FirebaseFirestoreException.Code.UNAVAILABLE ->
                        LoginOutcome.Error("Koneksi ke Firestore gagal. Periksa internet Anda untuk memverifikasi profil akun.")
                    FirebaseFirestoreException.Code.PERMISSION_DENIED ->
                        LoginOutcome.Error("Akses membaca profil users/{uid} ditolak oleh Firestore Security Rules.")
                    else ->
                        LoginOutcome.Error("Gagal memeriksa profil users (${e.code.name}).")
                }
            }

            var requestSnapshot: AccountDocSnapshot? = null
            try {
                requestSnapshot = db.collection("account_requests")
                    .document(firebaseUser.uid)
                    .get(Source.SERVER)
                    .await()
                    .toAccountDocSnapshot()
            } catch (e: CancellationException) {
                throw e
            } catch (e: FirebaseFirestoreException) {
                when (e.code) {
                    FirebaseFirestoreException.Code.PERMISSION_DENIED -> {
                        if (!userDocSnap.exists()) {
                            withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                            return LoginOutcome.Error("Akses verifikasi account_requests ditolak oleh Firestore Security Rules.")
                        }
                        requestSnapshot = null
                    }
                    FirebaseFirestoreException.Code.UNAVAILABLE -> {
                        withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                        return LoginOutcome.Error("Koneksi ke Firestore gagal. Periksa internet Anda untuk memverifikasi status akun.")
                    }
                    else -> {
                        withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                        return LoginOutcome.Error("Gagal memeriksa account_requests (${e.code.name}).")
                    }
                }
            }

            val indexSnapshot = try {
                val snap = db.collection("username_index")
                    .document(expectedUsernameLower)
                    .get(Source.SERVER)
                    .await()
                snap.toUsernameIndexSnapshot()
            } catch (e: CancellationException) {
                throw e
            } catch (e: FirebaseFirestoreException) {
                when (e.code) {
                    FirebaseFirestoreException.Code.PERMISSION_DENIED ->
                        UsernameIndexSnapshot(exists = false, permissionDenied = true)
                    FirebaseFirestoreException.Code.UNAVAILABLE -> {
                        withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                        return LoginOutcome.Error("Koneksi ke Firestore gagal. Periksa internet Anda untuk memverifikasi indeks username.")
                    }
                    else -> {
                        withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                        return LoginOutcome.Error("Gagal memeriksa username_index (${e.code.name}).")
                    }
                }
            }

            val evaluation = evaluateAccountAccessState(
                authUid = firebaseUser.uid,
                expectedUsernameLower = expectedUsernameLower,
                expectedAuthEmail = syntheticEmail,
                request = requestSnapshot,
                user = userDocSnap.toAccountDocSnapshot(),
                index = indexSnapshot
            )

            when (evaluation) {
                is AccountAccessEvaluation.Approved -> {
                    val approvedUsername = evaluation.username?.takeIf { it.isNotBlank() } ?: cleanUsername
                    if (firebaseUser.displayName != approvedUsername) {
                        runCatching {
                            val profileUpdate = UserProfileChangeRequest.Builder()
                                .setDisplayName(approvedUsername)
                                .build()
                            firebaseUser.updateProfile(profileUpdate).await()
                        }
                    }
                    LoginOutcome.Approved(
                        user = firebaseUser.toAuthUser(contactEmailOverride = evaluation.contactEmail).copy(
                            displayName = approvedUsername
                        ),
                        contactEmail = evaluation.contactEmail
                    )
                }
                is AccountAccessEvaluation.Pending -> {
                    withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                    LoginOutcome.Pending(evaluation.message)
                }
                is AccountAccessEvaluation.Rejected -> {
                    withContext(NonCancellable) { runCatching { firebaseAuth.signOut() } }
                    LoginOutcome.Rejected(
                        message = evaluation.message,
                        reason = evaluation.reason
                    )
                }
            }
        } catch (e: CancellationException) {
            throw e
        } catch (e: FirebaseAuthInvalidUserException) {
            val code = e.errorCode.uppercase(Locale.ROOT)
            if (code == "ERROR_USER_DISABLED") {
                LoginOutcome.Rejected("Akun kamu dinonaktifkan oleh administrator.")
            } else {
                LoginOutcome.Error("Akun dengan username tersebut tidak ditemukan.")
            }
        } catch (e: FirebaseAuthInvalidCredentialsException) {
            LoginOutcome.Error("Username atau password salah. Pastikan username dan password benar.")
        } catch (e: FirebaseTooManyRequestsException) {
            LoginOutcome.Error("Terlalu banyak percobaan login gagal. Coba lagi beberapa saat lagi.")
        } catch (e: FirebaseAuthException) {
            Log.w(ACCOUNT_AUTH_TAG, "FirebaseAuth login error: ${e.errorCode}")
            LoginOutcome.Error(mapFirebaseAuthLoginError(e))
        } catch (e: FirebaseNetworkException) {
            LoginOutcome.Error("Tidak ada koneksi internet. Periksa jaringan Anda lalu coba lagi.")
        } catch (e: Exception) {
            Log.w(ACCOUNT_AUTH_TAG, "Login failed: ${e.javaClass.simpleName}")
            LoginOutcome.Error("Login gagal: ${e.localizedMessage ?: "Periksa koneksi internet Anda lalu coba lagi."}")
        }
    }

    suspend fun verifyCurrentSessionApproved(
        context: Context,
        user: FirebaseUser
    ): SessionStatusCheck {
        try {
            user.getIdToken(true).await()
        } catch (e: CancellationException) {
            throw e
        } catch (_: FirebaseNetworkException) {
            // Perangkat offline; lanjut periksa server/cache Firestore
        } catch (_: FirebaseAuthInvalidUserException) {
            return SessionStatusCheck.Rejected("Sesi kamu tidak lagi berlaku. Silakan login kembali.")
        } catch (e: FirebaseAuthException) {
            val code = e.errorCode.uppercase(Locale.ROOT)
            if (code == "ERROR_USER_TOKEN_EXPIRED" ||
                code == "ERROR_USER_DISABLED" ||
                code == "ERROR_USER_NOT_FOUND" ||
                code == "ERROR_INVALID_USER_TOKEN"
            ) {
                return SessionStatusCheck.Rejected("Sesi kamu telah dicabut. Silakan login kembali.")
            }
        } catch (_: Exception) {
            // Lanjut ke pemeriksaan Firestore
        }

        val db = resolveFirestore(context) ?: return SessionStatusCheck.UnknownOffline
        val expectedUsernameLower = extractExpectedUsernameLower(user)
        val expectedAuthEmail = user.email?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
        return try {
            val userSnap = db.collection("users")
                .document(user.uid)
                .get(Source.SERVER)
                .await()
            val reqSnapshot = try {
                db.collection("account_requests")
                    .document(user.uid)
                    .get(Source.SERVER)
                    .await()
                    .toAccountDocSnapshot()
            } catch (e: CancellationException) {
                throw e
            } catch (e: FirebaseFirestoreException) {
                if (e.code == FirebaseFirestoreException.Code.PERMISSION_DENIED && userSnap.exists()) {
                    null
                } else {
                    throw e
                }
            }
            val indexSnap = expectedUsernameLower?.let { unameLower ->
                try {
                    db.collection("username_index")
                        .document(unameLower)
                        .get(Source.SERVER)
                        .await()
                        .toUsernameIndexSnapshot()
                } catch (e: CancellationException) {
                    throw e
                } catch (_: FirebaseFirestoreException) {
                    null
                }
            }
            evaluateAccountAccessState(
                authUid = user.uid,
                expectedUsernameLower = expectedUsernameLower,
                expectedAuthEmail = expectedAuthEmail,
                request = reqSnapshot,
                user = userSnap.toAccountDocSnapshot(),
                index = indexSnap
            ).toSessionStatusCheck()
        } catch (e: CancellationException) {
            throw e
        } catch (e: FirebaseFirestoreException) {
            if (e.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                SessionStatusCheck.Pending("Akun kamu belum terverifikasi atau akses ditolak.")
            } else {
                // Jika server tidak terjangkau (offline), cek cache lokal Firestore yang sudah tervalidasi
                val cachedReq = runCatching {
                    db.collection("account_requests")
                        .document(user.uid)
                        .get(Source.CACHE)
                        .await()
                }.getOrNull()
                val cachedUser = runCatching {
                    db.collection("users")
                        .document(user.uid)
                        .get(Source.CACHE)
                        .await()
                }.getOrNull()
                if ((cachedReq != null && cachedReq.exists()) || (cachedUser != null && cachedUser.exists())) {
                    evaluateAccountAccessState(
                        authUid = user.uid,
                        expectedUsernameLower = expectedUsernameLower,
                        expectedAuthEmail = expectedAuthEmail,
                        request = cachedReq?.toAccountDocSnapshot(),
                        user = cachedUser?.toAccountDocSnapshot(),
                        index = null
                    ).toSessionStatusCheck()
                } else {
                    SessionStatusCheck.UnknownOffline
                }
            }
        } catch (_: Exception) {
            SessionStatusCheck.UnknownOffline
        }
    }

    fun observeAccountStatus(
        context: Context,
        uid: String
    ): Flow<SessionStatusCheck> {
        val db = resolveFirestore(context) ?: return flowOf()
        val reqFlow = db.collection("account_requests")
            .document(uid)
            .snapshots(MetadataChanges.INCLUDE)
            .map<com.google.firebase.firestore.DocumentSnapshot, Result<com.google.firebase.firestore.DocumentSnapshot?>> {
                Result.success(it)
            }
            .catch { error ->
                if (error is CancellationException) throw error
                val fsError = generateSequence(error) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (fsError?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                    emit(Result.success(null))
                } else {
                    emit(Result.failure(error))
                }
            }
        val userFlow = db.collection("users")
            .document(uid)
            .snapshots(MetadataChanges.INCLUDE)
            .map<com.google.firebase.firestore.DocumentSnapshot, Result<com.google.firebase.firestore.DocumentSnapshot>> {
                Result.success(it)
            }
            .catch { error ->
                if (error is CancellationException) throw error
                emit(Result.failure(error))
            }
        return combine(reqFlow, userFlow) { reqRes, userRes ->
            val userErr = userRes.exceptionOrNull()
            if (userErr != null) {
                val userFsErr = generateSequence(userErr) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (userFsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                    throw userErr
                }
                return@combine SessionStatusCheck.UnknownOffline
            }
            val userSnap = userRes.getOrThrow()
            val reqErr = reqRes.exceptionOrNull()
            if (reqErr != null && !userSnap.exists()) {
                val reqFsErr = generateSequence(reqErr) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (reqFsErr?.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                    throw reqErr
                }
                return@combine SessionStatusCheck.UnknownOffline
            }
            val reqSnap = reqRes.getOrNull()
            val allFromCache = userSnap.metadata.isFromCache &&
                (reqSnap == null || reqSnap.metadata.isFromCache)
            if (!userSnap.exists() && (reqSnap == null || !reqSnap.exists()) && allFromCache) {
                null
            } else {
                val evaluation = evaluateAccountAccessState(
                    authUid = uid,
                    expectedUsernameLower = null,
                    expectedAuthEmail = null,
                    request = reqSnap?.toAccountDocSnapshot(),
                    user = userSnap.toAccountDocSnapshot(),
                    index = null
                )
                if (allFromCache && evaluation !is AccountAccessEvaluation.Approved) {
                    // Jangan pernah kick sesi aktif hanya dari cache lokal sebelum konfirmasi server tiba.
                    null
                } else {
                    evaluation.toSessionStatusCheck()
                }
            }
        }
            .mapNotNull { it }
            .catch { error ->
                if (error is CancellationException) throw error
                val fsError = generateSequence(error) { it.cause }
                    .filterIsInstance<FirebaseFirestoreException>()
                    .firstOrNull()
                if (fsError != null) {
                    handleFirestoreError(fsError, OperationType.GET, "account_requests/$uid,users/$uid")
                    if (fsError.code == FirebaseFirestoreException.Code.PERMISSION_DENIED) {
                        emit(
                            SessionStatusCheck.Rejected(
                                "Akses verifikasi akun ditolak oleh Firestore Security Rules atau dicabut oleh administrator."
                            )
                        )
                    }
                } else {
                    Log.w(ACCOUNT_AUTH_TAG, "Account status listener error: ${error.javaClass.simpleName}")
                }
            }
    }

    private fun extractExpectedUsernameLower(user: FirebaseUser): String? {
        val email = user.email?.trim()
        if (!email.isNullOrBlank() && email.endsWith(SYNTHETIC_INTERNAL_SUFFIX, ignoreCase = true)) {
            return email.substringBefore('@').trim().lowercase(Locale.ROOT).takeIf { it.isNotBlank() }
        }
        return user.displayName?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
    }

    internal fun readStrictBoolean(raw: Any?): Boolean? = when (raw) {
        is Boolean -> raw
        else -> null
    }

    private fun com.google.firebase.firestore.DocumentSnapshot.toAccountDocSnapshot(): AccountDocSnapshot =
        if (!exists()) {
            AccountDocSnapshot(exists = false)
        } else {
            val rawUserId = getString("userId")?.trim()?.takeIf { it.isNotBlank() }
            val rawUid = getString("uid")?.trim()?.takeIf { it.isNotBlank() }
            val rawCanLogin = get("canLogin")
            if (rawCanLogin != null && rawCanLogin !is Boolean) {
                Log.w(ACCOUNT_AUTH_TAG, "Field canLogin bertipe ${rawCanLogin.javaClass.simpleName}, bukan Boolean.")
            }
            val rawBlocked = get("blocked")
            if (rawBlocked != null && rawBlocked !is Boolean) {
                Log.w(ACCOUNT_AUTH_TAG, "Field blocked bertipe ${rawBlocked.javaClass.simpleName}, bukan Boolean.")
            }
            AccountDocSnapshot(
                exists = true,
                userId = rawUserId,
                uidField = rawUid,
                email = getString("email")?.trim()?.takeIf { it.isNotBlank() && it != "null" },
                username = getString("username")?.trim(),
                usernameLower = getString("usernameLower")?.trim(),
                status = getString("status")?.trim(),
                canLogin = readStrictBoolean(rawCanLogin),
                blocked = readStrictBoolean(rawBlocked),
                blockReason = getString("blockReason")?.trim() ?: getString("reason")?.trim(),
                rejectionReason = getString("rejectionReason")?.trim() ?: getString("reason")?.trim(),
                contactEmail = getString("contactEmail")?.trim()?.takeIf { it.isNotBlank() && it != "null" }
            )
        }

    private fun com.google.firebase.firestore.DocumentSnapshot.toUsernameIndexSnapshot(): UsernameIndexSnapshot =
        if (!exists()) {
            UsernameIndexSnapshot(exists = false)
        } else {
            val rawUserId = getString("userId")?.trim()?.takeIf { it.isNotBlank() }
            val rawUid = getString("uid")?.trim()?.takeIf { it.isNotBlank() }
            UsernameIndexSnapshot(
                exists = true,
                userId = rawUserId,
                uidField = rawUid,
                username = getString("username")?.trim(),
                usernameLower = getString("usernameLower")?.trim(),
                permissionDenied = false
            )
        }

    private fun AccountAccessEvaluation.toSessionStatusCheck(): SessionStatusCheck =
        when (this) {
            is AccountAccessEvaluation.Approved -> SessionStatusCheck.Approved(
                contactEmail = contactEmail,
                username = username
            )
            is AccountAccessEvaluation.Pending -> SessionStatusCheck.Pending(message)
            is AccountAccessEvaluation.Rejected -> {
                val combined = if (!reason.isNullOrBlank()) "$message ($reason)" else message
                SessionStatusCheck.Rejected(combined)
            }
        }

    internal fun evaluateAccountAccessState(
        authUid: String,
        expectedUsernameLower: String?,
        request: AccountDocSnapshot?,
        user: AccountDocSnapshot?,
        index: UsernameIndexSnapshot?,
        expectedAuthEmail: String? = null
    ): AccountAccessEvaluation {
        val reqExists = request?.exists == true
        val usrExists = user?.exists == true
        if (!reqExists && !usrExists) {
            return AccountAccessEvaluation.Rejected(
                message = "Data persetujuan akun tidak ditemukan. Silakan hubungi administrator."
            )
        }

        if (request?.exists == true) {
            val reqUserId = request.userId?.trim()?.takeIf { it.isNotBlank() }
            val reqUid = request.uidField?.trim()?.takeIf { it.isNotBlank() }
            if (reqUserId != null && reqUid != null && reqUserId != reqUid) {
                return AccountAccessEvaluation.Rejected(
                    message = "Konflik uid dan userId pada account_requests."
                )
            }
            val effectiveReqUid = reqUserId ?: reqUid
            if (!effectiveReqUid.isNullOrBlank() && effectiveReqUid != authUid) {
                return AccountAccessEvaluation.Rejected(
                    message = "UID pada account_requests tidak cocok dengan Firebase Authentication."
                )
            }
        }
        if (user?.exists == true) {
            val usrUserId = user.userId?.trim()?.takeIf { it.isNotBlank() }
            val usrUid = user.uidField?.trim()?.takeIf { it.isNotBlank() }
            if (usrUserId != null && usrUid != null && usrUserId != usrUid) {
                return AccountAccessEvaluation.Rejected(
                    message = "Konflik uid dan userId pada profil users."
                )
            }
            val effectiveUsrUid = usrUserId ?: usrUid
            if (!effectiveUsrUid.isNullOrBlank() && effectiveUsrUid != authUid) {
                return AccountAccessEvaluation.Rejected(
                    message = "UID pada profil users tidak cocok dengan Firebase Authentication."
                )
            }
        }
        if (index?.exists == true) {
            val idxUserId = index.userId?.trim()?.takeIf { it.isNotBlank() }
            val idxUid = index.uidField?.trim()?.takeIf { it.isNotBlank() }
            if (idxUserId != null && idxUid != null && idxUserId != idxUid) {
                return AccountAccessEvaluation.Rejected(
                    message = "Konflik uid dan userId pada username_index."
                )
            }
            val effectiveIdxUid = idxUserId ?: idxUid
            if (!effectiveIdxUid.isNullOrBlank() && effectiveIdxUid != authUid) {
                return AccountAccessEvaluation.Rejected(
                    message = "UID pada username_index tidak cocok dengan Firebase Authentication."
                )
            }
            val indexLower = index.usernameLower?.trim()?.lowercase(Locale.ROOT)
                ?: index.username?.trim()?.lowercase(Locale.ROOT)
            if (!expectedUsernameLower.isNullOrBlank() && !indexLower.isNullOrBlank() && indexLower != expectedUsernameLower) {
                return AccountAccessEvaluation.Rejected(
                    message = "Indeks username tidak sesuai dengan akun yang masuk."
                )
            }
        }

        val reqLower = request?.usernameLower?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
            ?: request?.username?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
        val usrLower = user?.usernameLower?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
            ?: user?.username?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
        if (!expectedUsernameLower.isNullOrBlank()) {
            if (reqLower != null && reqLower != expectedUsernameLower) {
                return AccountAccessEvaluation.Rejected(
                    message = "Username pada account_requests tidak cocok dengan akun yang masuk."
                )
            }
            if (usrLower != null && usrLower != expectedUsernameLower) {
                return AccountAccessEvaluation.Rejected(
                    message = "Username pada profil users tidak cocok dengan akun yang masuk."
                )
            }
        }

        val normalizedAuthEmail = expectedAuthEmail?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
        if (normalizedAuthEmail != null) {
            val usrEmailLower = user?.email?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
            if (usrEmailLower != null &&
                usrEmailLower.endsWith(SYNTHETIC_INTERNAL_SUFFIX, ignoreCase = true) &&
                usrEmailLower != normalizedAuthEmail
            ) {
                return AccountAccessEvaluation.Rejected(
                    message = "Email akun pada profil users tidak cocok dengan Firebase Authentication."
                )
            }
            val reqEmailLower = request?.email?.trim()?.lowercase(Locale.ROOT)?.takeIf { it.isNotBlank() }
            if (reqEmailLower != null &&
                reqEmailLower.endsWith(SYNTHETIC_INTERNAL_SUFFIX, ignoreCase = true) &&
                reqEmailLower != normalizedAuthEmail
            ) {
                return AccountAccessEvaluation.Rejected(
                    message = "Email akun pada account_requests tidak cocok dengan Firebase Authentication."
                )
            }
        }

        val reqStatus = request?.status?.trim()?.uppercase(Locale.ROOT)
        val usrStatus = user?.status?.trim()?.uppercase(Locale.ROOT)
        val isBlocked = request?.blocked == true ||
            user?.blocked == true ||
            reqStatus == "BLOCKED" ||
            usrStatus == "BLOCKED"

        val blockReason = request?.blockReason?.trim()?.takeIf { it.isNotBlank() }
            ?: user?.blockReason?.trim()?.takeIf { it.isNotBlank() }
        val rejectionReason = request?.rejectionReason?.trim()?.takeIf { it.isNotBlank() }
            ?: user?.rejectionReason?.trim()?.takeIf { it.isNotBlank() }

        if (isBlocked) {
            return AccountAccessEvaluation.Rejected(
                message = "Akun kamu diblokir oleh administrator.",
                reason = blockReason
            )
        }

        if (reqStatus == "REJECTED" || usrStatus == "REJECTED") {
            return AccountAccessEvaluation.Rejected(
                message = "Registrasi kamu ditolak",
                reason = rejectionReason
            )
        }

        val nonSyntheticProfileEmail = listOf(user?.email, request?.email)
            .firstNotNullOfOrNull { candidate ->
                candidate?.trim()?.takeIf {
                    it.isNotBlank() && it != "null" && !it.endsWith(SYNTHETIC_INTERNAL_SUFFIX, ignoreCase = true)
                }
            }
        val contactEmail = request?.contactEmail?.trim()?.takeIf { it.isNotBlank() && it != "null" }
            ?: user?.contactEmail?.trim()?.takeIf { it.isNotBlank() && it != "null" }
            ?: nonSyntheticProfileEmail
        val resolvedUsername = user?.username?.trim()?.takeIf { it.isNotBlank() }
            ?: request?.username?.trim()?.takeIf { it.isNotBlank() }
            ?: index?.username?.trim()?.takeIf { it.isNotBlank() }

        // Prioritaskan dokumen live users/{Firebase Authentication UID} saat sudah tersedia.
        if (usrExists) {
            when (usrStatus) {
                "APPROVED" -> {
                    return when (user?.canLogin) {
                        true -> AccountAccessEvaluation.Approved(
                            username = resolvedUsername,
                            contactEmail = contactEmail
                        )
                        false -> AccountAccessEvaluation.Rejected(
                            message = "Akses login akun belum diaktifkan oleh administrator (canLogin = false)."
                        )
                        null -> {
                            // Jika users.canLogin tidak diisi (null/legacy), cek account_requests bila ada.
                            if (reqExists && reqStatus == "APPROVED" && request?.canLogin == false) {
                                AccountAccessEvaluation.Rejected(
                                    message = "Akses login akun belum diaktifkan oleh administrator (canLogin = false)."
                                )
                            } else {
                                AccountAccessEvaluation.Rejected(
                                    message = "Akses login pada profil akun belum diaktifkan (canLogin = false)."
                                )
                            }
                        }
                    }
                }
                null, "", "PENDING" -> {
                    if (reqExists && reqStatus == "APPROVED") {
                        return if (request?.canLogin == false) {
                            AccountAccessEvaluation.Rejected(
                                message = "Akses login akun belum diaktifkan oleh administrator (canLogin = false)."
                            )
                        } else {
                            AccountAccessEvaluation.Approved(
                                username = resolvedUsername,
                                contactEmail = contactEmail
                            )
                        }
                    }
                    return AccountAccessEvaluation.Pending("Akun kamu masih menunggu verifikasi admin")
                }
                else -> {
                    return AccountAccessEvaluation.Rejected(
                        message = "Status akun tidak valid ($usrStatus). Hubungi administrator."
                    )
                }
            }
        }

        // Fallback jika hanya account_requests/{uid} yang tersedia
        return when (reqStatus) {
            null, "", "PENDING" ->
                AccountAccessEvaluation.Pending("Akun kamu masih menunggu verifikasi admin")
            "APPROVED" -> {
                if (request?.canLogin == false) {
                    AccountAccessEvaluation.Rejected(
                        message = "Akses login akun belum diaktifkan oleh administrator (canLogin = false)."
                    )
                } else {
                    AccountAccessEvaluation.Approved(
                        username = resolvedUsername,
                        contactEmail = contactEmail
                    )
                }
            }
            else ->
                AccountAccessEvaluation.Rejected(
                    message = "Status akun tidak valid ($reqStatus). Hubungi administrator."
                )
        }
    }

    suspend fun changeOwnPassword(
        context: Context,
        currentPassword: String,
        newPassword: String,
        confirmNewPassword: String
    ): Result<String> {
        val validationError = AccountInputValidator.validatePasswordChange(
            currentPassword = currentPassword,
            newPassword = newPassword,
            confirmNewPassword = confirmNewPassword
        )
        if (validationError != null) {
            return Result.failure(IllegalArgumentException(validationError))
        }

        val firebaseAuth = firebaseAuthOrNull(context)
            ?: return Result.failure(IllegalStateException("Firebase Auth belum terpasang."))
        val currentUser = firebaseAuth.currentUser
            ?: return Result.failure(IllegalStateException("Pengguna belum login."))
        val authEmail = currentUser.email?.trim()?.takeIf { it.isNotBlank() }
            ?: return Result.failure(IllegalStateException("Kredensial email internal akun tidak ditemukan."))

        return try {
            val credential = EmailAuthProvider.getCredential(authEmail, currentPassword)
            currentUser.reauthenticate(credential).await()
            currentUser.updatePassword(newPassword).await()

            resolveFirestore(context)?.let { db ->
                runCatching {
                    val username = currentUser.displayName?.trim()?.takeIf { it.isNotBlank() }
                    db.collection("audit_logs")
                        .document(UUID.randomUUID().toString())
                        .set(
                            buildMap<String, Any> {
                                put("action", "CHANGE_OWN_PASSWORD")
                                put("actorUid", currentUser.uid)
                                put("actorType", "USER")
                                put("targetUserId", currentUser.uid)
                                if (username != null) {
                                    put("targetUsername", username)
                                }
                                put("details", "Pengguna mengganti password akunnya sendiri melalui APK.")
                                put("createdAt", FieldValue.serverTimestamp())
                            }
                        )
                        .await()
                }
            }

            Result.success("Password berhasil diperbarui.")
        } catch (e: CancellationException) {
            throw e
        } catch (_: FirebaseAuthInvalidCredentialsException) {
            Result.failure(IllegalStateException("Password saat ini salah."))
        } catch (_: FirebaseNetworkException) {
            Result.failure(IllegalStateException("Tidak dapat mengganti password saat offline. Periksa koneksi internet."))
        } catch (e: FirebaseAuthException) {
            Result.failure(IllegalStateException("Gagal mengganti password (${e.errorCode})."))
        } catch (e: Exception) {
            Result.failure(IllegalStateException(e.localizedMessage ?: "Gagal mengganti password."))
        }
    }

    internal fun buildPasswordResetRequestPayload(
        cleanUsername: String,
        usernameLower: String,
        contactEmailOptional: String?,
        noteOptional: String?
    ): Map<String, Any> = buildMap {
        put("username", cleanUsername)
        put("usernameLower", usernameLower)
        contactEmailOptional?.trim()?.takeIf { it.isNotEmpty() }?.let {
            put("contactEmail", it)
        }
        noteOptional?.trim()?.takeIf { it.isNotEmpty() }?.let {
            put("note", it)
        }
        put("status", "OPEN")
        put("createdAt", FieldValue.serverTimestamp())
        put("updatedAt", FieldValue.serverTimestamp())
    }

    suspend fun submitPasswordResetRequest(
        context: Context,
        username: String,
        contactEmailOptional: String,
        noteOptional: String
    ): Result<String> {
        val validationError = AccountInputValidator.validatePasswordResetRequest(
            username = username,
            contactEmailOptional = contactEmailOptional,
            noteOptional = noteOptional
        )
        if (validationError != null) {
            return Result.failure(IllegalArgumentException(validationError))
        }

        val db = resolveFirestore(context)
            ?: return Result.failure(IllegalStateException("Cloud Firestore belum terkonfigurasi pada build ini."))

        val cleanUsername = AccountInputValidator.normalizeUsername(username)
        val usernameLower = AccountInputValidator.normalizeUsernameLower(cleanUsername)
        val requestId = UUID.randomUUID().toString()
        val payload = buildPasswordResetRequestPayload(
            cleanUsername = cleanUsername,
            usernameLower = usernameLower,
            contactEmailOptional = contactEmailOptional,
            noteOptional = noteOptional
        )

        return try {
            db.collection("password_reset_requests")
                .document(requestId)
                .set(payload)
                .await()
            Result.success(
                "Permintaan bantuan reset password untuk \"$cleanUsername\" telah dikirim ke antrean administrator."
            )
        } catch (e: CancellationException) {
            throw e
        } catch (_: FirebaseNetworkException) {
            Result.failure(IllegalStateException("Tidak dapat mengirim permintaan saat offline. Periksa koneksi internet."))
        } catch (e: FirebaseFirestoreException) {
            Result.failure(IllegalStateException("Gagal mengirim permintaan reset (${e.code.name})."))
        } catch (e: Exception) {
            Result.failure(IllegalStateException(e.localizedMessage ?: "Gagal mengirim permintaan reset password."))
        }
    }

    suspend fun deleteOwnAccount(
        context: Context,
        currentPassword: String,
        cloudCleanup: suspend (uid: String) -> Unit
    ): Result<Unit> {
        if (currentPassword.isEmpty()) {
            return Result.failure(IllegalArgumentException("Masukkan password saat ini untuk mengonfirmasi penghapusan akun."))
        }

        val firebaseAuth = firebaseAuthOrNull(context)
            ?: return Result.failure(IllegalStateException("Firebase Auth belum terkonfigurasi."))
        val currentUser = firebaseAuth.currentUser
            ?: return Result.failure(IllegalStateException("Pengguna belum login."))
        val db = resolveFirestore(context)
            ?: return Result.failure(IllegalStateException("Cloud Firestore belum terkonfigurasi."))
        val authEmail = currentUser.email?.trim()?.takeIf { it.isNotBlank() }
            ?: return Result.failure(IllegalStateException("Kredensial akun tidak valid."))

        return try {
            val uid = currentUser.uid
            // Re-autentikasi lebih dulu sebelum menghapus dokumen Firestore agar akun tidak tertinggal setengah terhapus
            val credential = EmailAuthProvider.getCredential(authEmail, currentPassword)
            currentUser.reauthenticate(credential).await()

            val requestSnap = runCatching {
                db.collection("account_requests").document(uid).get(Source.SERVER).await()
            }.getOrNull()
            val username = requestSnap?.getString("username")?.trim()?.takeIf { it.isNotBlank() }
                ?: currentUser.displayName?.trim()?.takeIf { it.isNotBlank() }
            val usernameLower = requestSnap?.getString("usernameLower")?.trim()?.takeIf { it.isNotBlank() }
                ?: username?.lowercase(Locale.ROOT)

            // Hapus subkoleksi users/{uid}/* dan profil users/{uid}
            cloudCleanup(uid)

            // Catat audit log secara best-effort agar pembatasan audit_logs pada rules terpadu tidak memblokir penghapusan akun
            runCatching {
                db.collection("audit_logs")
                    .document(UUID.randomUUID().toString())
                    .set(
                        buildMap<String, Any> {
                            put("action", "DELETE_OWN_ACCOUNT")
                            put("actorUid", uid)
                            put("actorType", "USER")
                            put("targetUserId", uid)
                            if (username != null) {
                                put("targetUsername", username)
                            }
                            put("details", "Pengguna menghapus akunnya sendiri beserta data cloud.")
                            put("createdAt", FieldValue.serverTimestamp())
                        }
                    )
                    .await()
            }

            // Hapus account_requests + username_index sebelum currentUser.delete()
            val batch = db.batch()
            batch.delete(db.collection("account_requests").document(uid))
            if (!usernameLower.isNullOrBlank()) {
                batch.delete(db.collection("username_index").document(usernameLower))
            }
            batch.commit().await()

            // Terakhir hapus kredensial di Firebase Authentication
            currentUser.delete().await()
            Result.success(Unit)
        } catch (e: CancellationException) {
            throw e
        } catch (_: FirebaseAuthInvalidCredentialsException) {
            Result.failure(IllegalStateException("Password konfirmasi salah."))
        } catch (_: FirebaseAuthRecentLoginRequiredException) {
            Result.failure(IllegalStateException("Sesi login sudah terlalu lama. Silakan logout lalu login ulang sebelum menghapus akun."))
        } catch (_: FirebaseNetworkException) {
            Result.failure(IllegalStateException("Gagal menghapus akun karena perangkat sedang offline."))
        } catch (e: Exception) {
            Log.w(ACCOUNT_AUTH_TAG, "Delete account failed: ${e.javaClass.simpleName}")
            Result.failure(IllegalStateException(e.localizedMessage ?: "Gagal menghapus akun dari Firebase."))
        }
    }

    suspend fun signOutCleanly(
        context: Context,
        beforeFirebaseSignOut: suspend () -> Unit
    ) {
        withContext(NonCancellable) {
            runCatching { beforeFirebaseSignOut() }
            firebaseAuthOrNull(context)?.signOut()
        }
    }

    private fun mapFirebaseAuthRegisterError(e: FirebaseAuthException, username: String): String =
        when (e.errorCode.uppercase(Locale.ROOT)) {
            "ERROR_EMAIL_ALREADY_IN_USE" ->
                "Username \"$username\" sudah terdaftar. Silakan gunakan username lain."
            "ERROR_WEAK_PASSWORD" ->
                "Password terlalu lemah. Gunakan minimal 6 karakter yang lebih kuat."
            "ERROR_OPERATION_NOT_ALLOWED" ->
                "Provider Email/Password belum diaktifkan di Firebase Console > Authentication."
            "ERROR_TOO_MANY_REQUESTS" ->
                "Terlalu banyak percobaan pendaftaran. Coba lagi nanti."
            else ->
                "Pendaftaran gagal (${e.errorCode})."
        }

    private fun mapFirebaseAuthLoginError(e: FirebaseAuthException): String =
        when (e.errorCode.uppercase(Locale.ROOT)) {
            "ERROR_USER_DISABLED" ->
                "Akun kamu dinonaktifkan oleh administrator."
            "ERROR_USER_NOT_FOUND", "ERROR_WRONG_PASSWORD", "ERROR_INVALID_CREDENTIAL" ->
                "Username atau password salah."
            "ERROR_OPERATION_NOT_ALLOWED" ->
                "Provider Email/Password belum diaktifkan di Firebase Console > Authentication."
            "ERROR_TOO_MANY_REQUESTS" ->
                "Terlalu banyak percobaan login. Silakan tunggu beberapa menit."
            else ->
                "Login gagal (${e.errorCode})."
        }

    internal data class RegistrationProbeResult(
        val allowed: Boolean,
        val errorCode: String? = null,
        val errorMessage: String? = null
    )

    private suspend fun probeSingleDocumentWrite(
        docRef: com.google.firebase.firestore.DocumentReference,
        payload: Map<String, Any>
    ): RegistrationProbeResult {
        return try {
            docRef.set(payload).await()
            withContext(NonCancellable) {
                runCatching { docRef.delete().await() }
            }
            RegistrationProbeResult(allowed = true)
        } catch (e: CancellationException) {
            throw e
        } catch (e: FirebaseFirestoreException) {
            RegistrationProbeResult(
                allowed = false,
                errorCode = e.code.name,
                errorMessage = e.message
            )
        } catch (e: Exception) {
            RegistrationProbeResult(
                allowed = false,
                errorCode = e.javaClass.simpleName,
                errorMessage = e.message
            )
        }
    }

    private suspend fun diagnoseRegistrationPermissionDenied(
        context: Context,
        db: FirebaseFirestore,
        uid: String,
        cleanUsername: String,
        usernameLower: String,
        cleanEmail: String?,
        syntheticEmail: String,
        batchException: FirebaseFirestoreException
    ): String {
        val dbId = resolveDatabaseId(context)
        val appCheckStatus = runCatching {
            val appCheckToken = FirebaseAppCheck.getInstance().getAppCheckToken(false).await()
            if (appCheckToken.token.isNotBlank()) "OK" else "EMPTY"
        }.getOrElse { err ->
            val msg = err.message.orEmpty()
            if (msg.contains("No AppCheckProvider", ignoreCase = true)) {
                "NONE(NoProvider)"
            } else {
                "ERR(${err.javaClass.simpleName}:${msg.take(60).ifBlank { "unknown" }})"
            }
        }

        val usersProbe = probeSingleDocumentWrite(
            docRef = db.collection("users").document(uid),
            payload = AccountRegistrationPayloads.buildUserProfilePayload(
                uid = uid,
                username = cleanUsername,
                usernameLower = usernameLower,
                contactEmail = cleanEmail,
                syntheticEmail = syntheticEmail
            )
        )
        val requestsProbe = probeSingleDocumentWrite(
            docRef = db.collection("account_requests").document(uid),
            payload = AccountRegistrationPayloads.buildAccountRequestPayload(
                uid = uid,
                username = cleanUsername,
                usernameLower = usernameLower,
                contactEmail = cleanEmail,
                syntheticEmail = syntheticEmail
            )
        )
        val indexProbe = probeSingleDocumentWrite(
            docRef = db.collection("username_index").document(usernameLower),
            payload = AccountRegistrationPayloads.buildUsernameIndexPayload(
                uid = uid,
                username = cleanUsername,
                usernameLower = usernameLower
            )
        )

        Log.e(
            ACCOUNT_AUTH_TAG,
            "Registration PERMISSION_DENIED diag | db=$dbId | uid=$uid | appCheck=$appCheckStatus | " +
                "users=${usersProbe.allowed}(${usersProbe.errorCode}:${usersProbe.errorMessage}) | " +
                "account_requests=${requestsProbe.allowed}(${requestsProbe.errorCode}:${requestsProbe.errorMessage}) | " +
                "username_index=${indexProbe.allowed}(${indexProbe.errorCode}:${indexProbe.errorMessage})"
        )

        return formatRegistrationDiagnosticError(
            username = cleanUsername,
            dbId = dbId,
            uid = uid,
            appCheckStatus = appCheckStatus,
            usersProbe = usersProbe,
            requestsProbe = requestsProbe,
            indexProbe = indexProbe,
            batchMessage = batchException.message
        )
    }

    internal fun formatRegistrationDiagnosticError(
        username: String,
        dbId: String,
        uid: String,
        appCheckStatus: String,
        usersProbe: RegistrationProbeResult,
        requestsProbe: RegistrationProbeResult,
        indexProbe: RegistrationProbeResult,
        batchMessage: String?
    ): String {
        val rawCombined = listOfNotNull(
            batchMessage,
            usersProbe.errorMessage,
            requestsProbe.errorMessage,
            indexProbe.errorMessage
        ).joinToString(" ").lowercase(Locale.ROOT)
        val isAppCheckRejection = rawCombined.contains("app check") ||
            rawCombined.contains("appcheck") ||
            appCheckStatus.startsWith("ERR")

        if (usersProbe.allowed && requestsProbe.allowed && !indexProbe.allowed &&
            indexProbe.errorCode == "PERMISSION_DENIED"
        ) {
            return "Username \"$username\" sudah digunakan oleh akun aktif atau terblokir pada username_index. " +
                "Silakan pilih username lain. [db=$dbId | uid=${uid.take(8)}...]"
        }

        val failedDocs = buildList {
            if (!usersProbe.allowed) add("users/{uid}(${usersProbe.errorCode ?: "DENIED"})")
            if (!requestsProbe.allowed) add("account_requests/{uid}(${requestsProbe.errorCode ?: "DENIED"})")
            if (!indexProbe.allowed) add("username_index($username:${indexProbe.errorCode ?: "DENIED"})")
        }

        if (failedDocs.size in 1..2) {
            val detail = listOfNotNull(
                usersProbe.errorMessage,
                requestsProbe.errorMessage,
                indexProbe.errorMessage,
                batchMessage
            ).firstOrNull()?.take(120).orEmpty()
            return "Pendaftaran ditolak oleh Firestore Security Rules pada dokumen: ${failedDocs.joinToString(", ")}. " +
                "[db=$dbId | uid=${uid.take(8)}... | appCheck=$appCheckStatus | $detail]"
        }

        if (isAppCheckRejection) {
            return "Pendaftaran ditolak oleh Firebase App Check ($appCheckStatus) pada database $dbId. " +
                "Pastikan token debug/release App Check terdaftar di Firebase Console. [uid=${uid.take(8)}...]"
        }

        val detail = batchMessage?.take(120).orEmpty()
        return "Pendaftaran ditolak oleh Firestore Security Rules pada seluruh batch " +
            "(users, account_requests, username_index). [db=$dbId | uid=${uid.take(8)}... | appCheck=$appCheckStatus | $detail]"
    }

    internal fun mapRegistrationFirestoreErrorMessage(
        code: FirebaseFirestoreException.Code,
        rawMessage: String?,
        username: String
    ): String = mapRegistrationFirestoreErrorCodeName(
        codeName = code.name,
        rawMessage = rawMessage,
        username = username
    )

    internal fun mapRegistrationFirestoreErrorCodeName(
        codeName: String,
        rawMessage: String?,
        username: String
    ): String {
        val normalizedMsg = rawMessage.orEmpty().lowercase(Locale.ROOT)
        return when {
            codeName == "ALREADY_EXISTS" ->
                "Username \"$username\" sudah digunakan. Pilih username lain."
            codeName == "PERMISSION_DENIED" &&
                (normalizedMsg.contains("app check") || normalizedMsg.contains("appcheck")) ->
                "Pendaftaran ditolak oleh Firebase App Check. Pastikan konfigurasi App Check untuk build ini aktif."
            codeName == "PERMISSION_DENIED" ->
                "Pendaftaran ditolak oleh Firestore Security Rules. Pastikan database dan rules sudah aktif."
            else ->
                "Gagal menyimpan data pendaftaran ke Firestore ($codeName)."
        }
    }
}
