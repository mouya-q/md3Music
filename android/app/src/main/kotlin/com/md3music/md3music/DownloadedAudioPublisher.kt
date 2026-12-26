package com.md3music.md3music

import android.Manifest
import android.content.ContentValues
import android.content.Context
import android.content.pm.PackageManager
import android.media.MediaScannerConnection
import android.net.Uri
import android.os.Build
import android.os.Environment
import android.provider.MediaStore
import android.webkit.MimeTypeMap
import androidx.core.content.ContextCompat
import java.io.File
import java.io.FileInputStream
import java.io.FileOutputStream

/**
 * Publishes completed audio downloads to the device music library.
 * Android 10+ uses MediaStore's pending-row flow; older releases use the
 * public Music directory and ask MediaScanner to index the completed file.
 */
object DownloadedAudioPublisher {
    fun publish(
        context: Context,
        sourcePath: String,
        requestedName: String,
        title: String,
        artist: String,
    ): Map<String, Any?> {
        val source = File(sourcePath)
        require(source.isFile && source.length() > 0L) { "下载文件不存在或为空" }

        val safeName = File(requestedName).name
            .replace(Regex("[\\\\/:*?\"<>|\\x00-\\x1F]"), "_")
            .ifBlank { "audio.mp3" }
        val extension = safeName.substringAfterLast('.', "").lowercase()
        val mimeType = MimeTypeMap.getSingleton()
            .getMimeTypeFromExtension(extension)
            ?.takeIf { it.startsWith("audio/") }
            ?: when (extension) {
                "flac" -> "audio/flac"
                "ogg", "opus" -> "audio/ogg"
                "wav" -> "audio/wav"
                "m4a", "aac" -> "audio/mp4"
                else -> "audio/mpeg"
            }

        return if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.Q) {
            publishWithMediaStore(context, source, safeName, title, artist, mimeType)
        } else {
            publishLegacy(context, source, safeName, mimeType)
        }
    }

    private fun publishWithMediaStore(
        context: Context,
        source: File,
        fileName: String,
        title: String,
        artist: String,
        mimeType: String,
    ): Map<String, Any?> {
        val values = ContentValues().apply {
            put(MediaStore.MediaColumns.DISPLAY_NAME, fileName)
            put(MediaStore.Audio.Media.TITLE, title)
            put(MediaStore.Audio.Media.ARTIST, artist)
            put(MediaStore.Audio.Media.ALBUM, "md3Music")
            put(MediaStore.Audio.Media.MIME_TYPE, mimeType)
            put(MediaStore.MediaColumns.RELATIVE_PATH, Environment.DIRECTORY_MUSIC + "/md3Music")
            put(MediaStore.Audio.Media.IS_MUSIC, 1)
            put(MediaStore.MediaColumns.IS_PENDING, 1)
        }

        val resolver = context.contentResolver
        val uri = resolver.insert(
            MediaStore.Audio.Media.getContentUri(MediaStore.VOLUME_EXTERNAL_PRIMARY),
            values,
        )
            ?: throw IllegalStateException("无法创建系统音乐库记录")
        try {
            val written = resolver.openOutputStream(uri, "w")?.use { output ->
                FileInputStream(source).use { input -> input.copyTo(output) }
            } ?: throw IllegalStateException("无法打开系统音乐库文件")
            check(written == source.length()) { "系统音乐库写入长度不完整" }
            val ready = ContentValues().apply {
                put(MediaStore.MediaColumns.IS_PENDING, 0)
            }
            check(resolver.update(uri, ready, null, null) == 1) {
                "无法发布系统音乐库记录"
            }
            return mapOf(
                "uri" to uri.toString(),
                "relativePath" to "Music/md3Music",
                "displayName" to fileName,
            )
        } catch (error: Exception) {
            runCatching { resolver.delete(uri, null, null) }
            throw error
        }
    }

    @Suppress("DEPRECATION")
    private fun publishLegacy(
        context: Context,
        source: File,
        fileName: String,
        mimeType: String,
    ): Map<String, Any?> {
        val granted = ContextCompat.checkSelfPermission(
            context,
            Manifest.permission.WRITE_EXTERNAL_STORAGE,
        ) == PackageManager.PERMISSION_GRANTED
        check(granted) { "需要存储权限才能保存到系统音乐库" }

        val directory = File(
            Environment.getExternalStoragePublicDirectory(Environment.DIRECTORY_MUSIC),
            "md3Music",
        )
        check(directory.exists() || directory.mkdirs()) { "无法创建 Music/md3Music 目录" }

        var target = File(directory, fileName)
        if (target.exists()) {
            val base = fileName.substringBeforeLast('.', fileName)
            val extension = fileName.substringAfterLast('.', "")
            var index = 1
            do {
                val suffix = if (extension.isEmpty()) "" else ".$extension"
                target = File(directory, "$base ($index)$suffix")
                index++
            } while (target.exists())
        }

        val temporary = File(directory, target.name + ".part")
        try {
            FileInputStream(source).use { input ->
                FileOutputStream(temporary).use { output -> input.copyTo(output) }
            }
            check(temporary.length() == source.length() && temporary.length() > 0L) {
                "保存到音乐目录时文件校验失败"
            }
            check(temporary.renameTo(target)) { "无法完成音乐文件写入" }
        } catch (error: Exception) {
            temporary.delete()
            throw error
        }

        MediaScannerConnection.scanFile(
            context,
            arrayOf(target.absolutePath),
            arrayOf(mimeType),
            null,
        )
        return mapOf(
            "uri" to Uri.fromFile(target).toString(),
            "relativePath" to "Music/md3Music",
            "displayName" to target.name,
        )
    }
}
