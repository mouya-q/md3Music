import 'dart:async';
import 'dart:convert';
import 'dart:io';

import 'package:dio/dio.dart';
import 'package:flutter/material.dart';
import 'package:path_provider/path_provider.dart';
import 'package:shared_preferences/shared_preferences.dart';

import '../../data/models/song.dart';
import '../../services/kugou_api/kugou_api_client.dart';
import '../../core/services/media_store_service.dart';

enum _DownloadState { queued, downloading, paused, completed, failed }

class _DownloadTask {
  _DownloadTask({
    required this.id,
    required this.title,
    required this.artist,
    required this.url,
    required this.fileName,
    required this.quality,
    required this.source,
    this.state = _DownloadState.queued,
    this.received = 0,
    this.total = 0,
    this.error,
    this.savedLocation,
  });

  final String id;
  final String title;
  final String artist;
  final String url;
  final String fileName;
  final String quality;
  final String source;
  _DownloadState state;
  int received;
  int total;
  String? error;
  String? savedLocation;

  Map<String, dynamic> toJson() => {
    'id': id, 'title': title, 'artist': artist, 'url': url,
    'fileName': fileName, 'quality': quality, 'source': source,
    'state': state.name, 'received': received, 'total': total,
    'error': error, 'savedLocation': savedLocation,
  };

  factory _DownloadTask.fromJson(Map<String, dynamic> json) => _DownloadTask(
    id: json['id'] as String,
    title: json['title'] as String? ?? '',
    artist: json['artist'] as String? ?? '',
    url: json['url'] as String,
    fileName: json['fileName'] as String,
    quality: json['quality'] as String? ?? '原始',
    source: json['source'] as String? ?? '',
    state: _DownloadState.values.firstWhere(
      (e) => e.name == json['state'],
      orElse: () => _DownloadState.queued,
    ),
    received: json['received'] as int? ?? 0,
    total: json['total'] as int? ?? 0,
    error: json['error'] as String?,
    savedLocation: json['savedLocation'] as String?,
  );
}

/// One queue for user-owned Kugou cloud files and openly licensed Internet
/// Archive recordings. It never resolves commercial catalogue playback URLs.
class _DownloadQueue {
  _DownloadQueue._();
  static final instance = _DownloadQueue._();
  static const _storageKey = 'md3_download_queue_v1';
  final Dio _dio = Dio(BaseOptions(
    connectTimeout: const Duration(seconds: 20),
    receiveTimeout: const Duration(minutes: 30),
    followRedirects: true,
    maxRedirects: 5,
  ));
  final List<_DownloadTask> tasks = [];
  final StreamController<void> changes = StreamController.broadcast();
  CancelToken? _activeToken;
  bool _running = false;
  bool _loaded = false;

  Future<Directory> get _directory async {
    final root = await getApplicationDocumentsDirectory();
    final dir = Directory('${root.path}/Downloads');
    if (!await dir.exists()) await dir.create(recursive: true);
    return dir;
  }

  Future<void> load() async {
    if (_loaded) return;
    _loaded = true;
    final prefs = await SharedPreferences.getInstance();
    final raw = prefs.getString(_storageKey);
    if (raw != null) {
      try {
        final list = (jsonDecode(raw) as List).cast<Map<String, dynamic>>();
        tasks.addAll(list.map(_DownloadTask.fromJson));
        for (final task in tasks) {
          if (task.state == _DownloadState.downloading) {
            task.state = _DownloadState.queued;
          }
        }
      } catch (_) {
        tasks.clear();
      }
    }
    changes.add(null);
    unawaited(_pump());
  }

  Future<void> _save() async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setString(_storageKey, jsonEncode(tasks.map((e) => e.toJson()).toList()));
    if (!changes.isClosed) changes.add(null);
  }

  String _safeName(String value) {
    final cleaned = value.replaceAll(RegExp(r'[\\/:*?"<>|\x00-\x1F]'), '_').trim();
    if (cleaned.isEmpty) return 'audio';
    return cleaned.length > 120 ? cleaned.substring(0, 120) : cleaned;
  }

  _DownloadTask? _findTask(String id) {
    for (final task in tasks) {
      if (task.id == id) return task;
    }
    return null;
  }

  Future<void> enqueue({
    required String title,
    required String artist,
    required String url,
    required String quality,
    required String source,
    String extension = 'mp3',
  }) async {
    if (!url.startsWith('https://')) throw Exception('只接受 HTTPS 下载地址');
    final name = _safeName('${artist.isEmpty ? '' : '$artist - '}$title');
    final id = DateTime.now().microsecondsSinceEpoch.toString();
    tasks.insert(0, _DownloadTask(
      id: id, title: title, artist: artist, url: url,
      fileName: '$name-${id.substring(id.length - 6)}.$extension', quality: quality, source: source,
    ));
    await _save();
    unawaited(_pump());
  }

  Future<void> pause(String id) async {
    final task = _findTask(id);
    if (task == null) return;
    if (task.state == _DownloadState.downloading) {
      _activeToken?.cancel('paused');
    } else if (task.state == _DownloadState.queued) {
      task.state = _DownloadState.paused;
      await _save();
    }
  }

  Future<void> resume(String id) async {
    final task = _findTask(id);
    if (task == null) return;
    if (task.state == _DownloadState.paused || task.state == _DownloadState.failed) {
      task.state = _DownloadState.queued;
      task.error = null;
      await _save();
      unawaited(_pump());
    }
  }

  Future<void> remove(String id) async {
    final task = _findTask(id);
    if (task == null) return;
    if (task.state == _DownloadState.downloading) _activeToken?.cancel('removed');
    tasks.removeWhere((e) => e.id == id);
    await _save();
    final dir = await _directory;
    final partial = File('${dir.path}/${task.fileName}.part');
    if (await partial.exists()) await partial.delete();
  }

  Future<void> _pump() async {
    if (_running) return;
    _running = true;
    try {
      while (true) {
        final task = tasks.where((e) => e.state == _DownloadState.queued).isEmpty ? null : tasks.firstWhere((e) => e.state == _DownloadState.queued);
        if (task == null) break;
        await _download(task);
      }
    } finally {
      _running = false;
      if (tasks.any((task) => task.state == _DownloadState.queued)) {
        unawaited(_pump());
      }
    }
  }

  Future<void> _download(_DownloadTask task) async {
    final dir = await _directory;
    final partial = File('${dir.path}/${task.fileName}.part');
    final target = File('${dir.path}/${task.fileName}');
    _activeToken = CancelToken();
    task.state = _DownloadState.downloading;
    task.error = null;
    await _save();
    try {
      var offset = await partial.exists() ? await partial.length() : 0;
      final response = await _dio.get<ResponseBody>(
        task.url,
        cancelToken: _activeToken,
        options: Options(
          responseType: ResponseType.stream,
          headers: offset > 0 ? {'Range': 'bytes=$offset-'} : null,
          validateStatus: (code) => code != null && (code == 200 || code == 206),
        ),
      );
      final status = response.statusCode ?? 0;
      if (offset > 0 && status != 206) {
        if (await partial.exists()) await partial.delete();
        offset = 0;
        task.received = 0;
      } else {
        task.received = offset;
      }
      final contentLength = int.tryParse(response.headers.value(Headers.contentLengthHeader) ?? '');
      task.total = contentLength == null ? 0 : contentLength + offset;
      final sink = await partial.open(mode: offset > 0 ? FileMode.append : FileMode.write);
      try {
        await for (final chunk in response.data!.stream) {
          if (_activeToken?.isCancelled ?? false) break;
          await sink.writeFrom(chunk);
          task.received += chunk.length;
          if (task.received % (256 * 1024) < chunk.length) await _save();
        }
      } finally {
        await sink.flush();
        await sink.close();
      }
      if (_activeToken?.isCancelled ?? false) {
        task.state = _DownloadState.paused;
      } else {
        if (task.total > 0 && task.received != task.total) {
          throw HttpException(
            '下载数据长度不完整，临时文件已保留，请重试',
          );
        }
        if (await target.exists()) await target.delete();
        await partial.rename(target.path);
        task.received = await target.length();
        task.total = task.received;
        try {
          final published = await MediaStoreService.publishDownloadedAudio(
            filePath: target.path,
            fileName: task.fileName,
            title: task.title,
            artist: task.artist,
          );
          if (published == null) {
            task.savedLocation = '应用私有目录/Downloads';
          } else {
            task.savedLocation = published['relativePath']?.toString() ?? 'Music/md3Music';
            await target.delete();
          }
        } catch (error) {
          task.savedLocation = '应用私有目录/Downloads';
          task.error = '系统音乐库保存失败，文件保留在应用目录：$error';
        }
        task.state = _DownloadState.completed;
      }
    } on DioException catch (e) {
      if (CancelToken.isCancel(e)) {
        task.state = _DownloadState.paused;
      } else {
        if (e.response?.statusCode == 416) {
          if (await partial.exists()) await partial.delete();
          task.received = 0;
          task.total = 0;
          task.error = '续传位置已失效，临时文件已重置，请重试';
        } else {
          task.error = e.message ?? '网络请求失败';
        }
        task.state = _DownloadState.failed;
      }
    } catch (e) {
      task.state = _DownloadState.failed;
      task.error = e.toString();
    } finally {
      _activeToken = null;
      await _save();
    }
  }
}

class DownloadsPage extends StatefulWidget {
  const DownloadsPage({super.key, this.initialCloudSong, this.initialQuery});

  final Song? initialCloudSong;
  final String? initialQuery;

  @override
  State<DownloadsPage> createState() => _DownloadsPageState();
}

class _DownloadsPageState extends State<DownloadsPage> {
  final _queue = _DownloadQueue.instance;
  final _search = TextEditingController();
  final _dio = Dio();
  List<Map<String, dynamic>> _results = [];
  bool _searching = false;
  bool _cloudPrompted = false;
  String? _message;

  @override
  void initState() {
    super.initState();
    _search.text = widget.initialQuery ?? '';
    _queue.load().then((_) {
      if (mounted) setState(() {});
      final song = widget.initialCloudSong;
      if (song != null && !_cloudPrompted) {
        _cloudPrompted = true;
        WidgetsBinding.instance.addPostFrameCallback((_) => _downloadCloud(song));
      } else if (_search.text.trim().isNotEmpty) {
        searchArchive();
      }
    });
  }

  @override
  void dispose() {
    _search.dispose();
    _dio.close(force: true);
    super.dispose();
  }

  Future<void> _downloadCloud(Song song) async {
    try {
      final api = KugouApiClient();
      final result = await api.getUserCloudUrl(
        song.id,
        albumId: song.albumId,
        name: song.title,
        albumAudioId: song.albumAudioId,
      );
      final data = result?['data'];
      dynamic raw = data is Map ? data['url'] : null;
      if (raw is List) raw = raw.isEmpty ? null : raw.first;
      if (raw is! String || raw.isEmpty) throw Exception('无法获取云盘原文件地址，请确认已登录且歌曲属于自己的云盘');
      final uri = Uri.parse(raw);
      final ext = uri.pathSegments.isEmpty ? 'mp3' : uri.pathSegments.last.split('.').last.toLowerCase();
      await _queue.enqueue(
        title: song.title, artist: song.artist, url: raw,
        quality: '原始文件', source: '酷狗个人云盘', extension: RegExp(r'^[a-z0-9]{2,5}$').hasMatch(ext) ? ext : 'mp3',
      );
      if (mounted) setState(() => _message = '已加入下载队列，保留云盘原始音质');
    } catch (e) {
      if (mounted) setState(() => _message = e.toString().replaceFirst('Exception: ', ''));
    }
  }

  Future<void> searchArchive() async {
    final query = _search.text.trim();
    if (query.isEmpty) return;
    setState(() { _searching = true; _message = null; });
    try {
      final response = await _dio.get(
        'https://archive.org/advancedsearch.php',
        queryParameters: {
          'q': 'mediatype:audio AND (title:"$query" OR creator:"$query") AND licenseurl:*',
          'fl[]': ['identifier', 'title', 'creator', 'licenseurl'],
          'rows': 30,
          'page': 1,
          'output': 'json',
        },
      );
      final docs = (response.data['response']?['docs'] as List? ?? const []);
      final accepted = docs.where((item) => _isOpenLicense(item['licenseurl']?.toString() ?? '')).cast<Map>().map((item) => Map<String, dynamic>.from(item)).toList();
      if (mounted) setState(() { _results = accepted; _message = accepted.isEmpty ? '没有找到可确认开放许可的录音' : null; });
    } catch (e) {
      if (mounted) setState(() => _message = '搜索失败：$e');
    } finally {
      if (mounted) setState(() => _searching = false);
    }
  }

  bool _isOpenLicense(String url) {
    final value = url.toLowerCase();
    return value.contains('creativecommons.org/publicdomain/zero') ||
        value.contains('creativecommons.org/publicdomain/mark') ||
        value.contains('creativecommons.org/licenses/by/') ||
        value.contains('creativecommons.org/licenses/by-sa/');
  }


  num? _metadataNumber(dynamic value) {
    if (value == null) return null;
    final match = RegExp(r'\d+(?:\.\d+)?').firstMatch(value.toString());
    return match == null ? null : num.tryParse(match.group(0)!);
  }

  String _archiveQualityLabel(Map file) {
    final values = <String>[];
    final format = file['format']?.toString().trim();
    if (format != null && format.isNotEmpty) values.add(format);

    final rawBitrate = _metadataNumber(file['bitrate']);
    if (rawBitrate != null && rawBitrate > 0) {
      final unit = file['bitrate']?.toString().toLowerCase() ?? '';
      final kbps = unit.contains('mbps')
          ? rawBitrate * 1000
          : rawBitrate > 1000 ? rawBitrate / 1000 : rawBitrate;
      values.add('${kbps.round()} kbps');
    }

    final rawSampleRate = _metadataNumber(
      file['sample_rate'] ?? file['samplerate'],
    );
    if (rawSampleRate != null && rawSampleRate > 0) {
      final unit = (file['sample_rate'] ?? file['samplerate'])
              ?.toString()
              .toLowerCase() ??
          '';
      final khz = unit.contains('khz') ? rawSampleRate : rawSampleRate / 1000;
      values.add('${khz.toStringAsFixed(1)} kHz');
    }

    final bitDepth = _metadataNumber(
      file['bits_per_sample'] ?? file['bitdepth'],
    );
    if (bitDepth != null && bitDepth > 0) values.add('${bitDepth.round()} bit');

    if (values.length == 1) values.add('编码参数未提供');
    return values.isEmpty ? '音质参数未知' : values.join(' · ');
  }

  String _archiveFileSize(Map file) {
    final size = int.tryParse(file['size']?.toString() ?? '');
    return size == null || size <= 0 ? '大小未知' : _formatBytes(size);
  }

  Future<void> _chooseArchiveFile(Map<String, dynamic> item) async {
    final id = item['identifier']?.toString() ?? '';
    if (id.isEmpty) return;
    try {
      final response = await _dio.get('https://archive.org/metadata/$id');
      final metadata = response.data as Map<String, dynamic>;
      final license = metadata['metadata']?['licenseurl']?.toString() ?? item['licenseurl']?.toString() ?? '';
      if (!_isOpenLicense(license)) throw Exception('该录音没有可确认的开放许可');
      final files = (metadata['files'] as List? ?? const []).cast<Map>();
      final audio = files.where((f) {
        final name = f['name']?.toString().toLowerCase() ?? '';
        final format = f['format']?.toString().toLowerCase() ?? '';
        return !name.contains('_meta') && (format.contains('mp3') || format.contains('flac') || format.contains('ogg'));
      }).toList();
      if (audio.isEmpty) throw Exception('此录音没有可下载的 MP3、FLAC 或 OGG 文件');
      if (!mounted) return;
      final selected = await showModalBottomSheet<Map>(
        context: context,
        showDragHandle: true,
        builder: (ctx) => SafeArea(
          child: ListView(
            shrinkWrap: true,
            children: [
              Padding(padding: const EdgeInsets.fromLTRB(20, 8, 20, 12), child: Text('选择音质与格式', style: Theme.of(ctx).textTheme.titleLarge)),
              for (final file in audio)
                ListTile(
                  leading: const Icon(Icons.audio_file_outlined),
                  title: Text(file['name']?.toString() ?? 'Audio'),
                  subtitle: Text('${_archiveQualityLabel(file)} · ${_archiveFileSize(file)}'),
                  onTap: () => Navigator.pop(ctx, file),
                ),
            ],
          ),
        ),
      );
      if (selected == null) return;
      final fileName = selected['name'].toString();
      final encodedName = fileName.split('/').map(Uri.encodeComponent).join('/');
      final ext = fileName.split('.').last.toLowerCase();
      final title = item['title']?.toString() ?? id;
      final creator = item['creator']?.toString() ?? '';
      await _queue.enqueue(
        title: title, artist: creator,
        url: 'https://archive.org/download/$id/$encodedName',
        quality: _archiveQualityLabel(selected),
        source: 'Internet Archive · $license',
        extension: ext,
      );
      if (mounted) setState(() => _message = '已加入下载队列');
    } catch (e) {
      if (mounted) setState(() => _message = e.toString().replaceFirst('Exception: ', ''));
    }
  }

  String _formatBytes(int value) {
    if (value < 1024) return '$value B';
    if (value < 1024 * 1024) return '${(value / 1024).toStringAsFixed(1)} KB';
    return '${(value / (1024 * 1024)).toStringAsFixed(1)} MB';
  }

  @override
  Widget build(BuildContext context) {
    final theme = Theme.of(context);
    return Scaffold(
      appBar: AppBar(title: const Text('下载管理')),
      body: StreamBuilder<void>(
        stream: _queue.changes.stream,
        builder: (context, _) => ListView(
          padding: const EdgeInsets.fromLTRB(16, 8, 16, 32),
          children: [
            Text('开放版权音源', style: theme.textTheme.titleMedium),
            const SizedBox(height: 8),
            TextField(
              controller: _search,
              textInputAction: TextInputAction.search,
              onSubmitted: (_) => searchArchive(),
              decoration: InputDecoration(
                hintText: '搜索 Internet Archive 音乐',
                prefixIcon: const Icon(Icons.search),
                suffixIcon: IconButton(
                  onPressed: _searching ? null : searchArchive,
                  icon: _searching ? const SizedBox.square(dimension: 18, child: CircularProgressIndicator(strokeWidth: 2)) : const Icon(Icons.arrow_forward),
                ),
                border: const OutlineInputBorder(),
              ),
            ),
            if (_message != null) Padding(padding: const EdgeInsets.symmetric(vertical: 8), child: Text(_message!, style: theme.textTheme.bodySmall)),
            for (final item in _results)
              ListTile(
                contentPadding: EdgeInsets.zero,
                leading: const Icon(Icons.library_music_outlined),
                title: Text(item['title']?.toString() ?? '未知录音', maxLines: 1, overflow: TextOverflow.ellipsis),
                subtitle: Text('${item['creator'] ?? '未知作者'} · 开放许可', maxLines: 1, overflow: TextOverflow.ellipsis),
                trailing: const Icon(Icons.download_outlined),
                onTap: () => _chooseArchiveFile(item),
              ),
            const SizedBox(height: 20),
            Row(children: [
              Expanded(child: Text('下载队列', style: theme.textTheme.titleMedium)),
              Text('${_queue.tasks.where((t) => t.state == _DownloadState.completed).length} 已完成', style: theme.textTheme.labelMedium),
            ]),
            if (_queue.tasks.isEmpty)
              const Padding(padding: EdgeInsets.symmetric(vertical: 28), child: Center(child: Text('暂无下载任务'))),
            for (final task in _queue.tasks)
              Card(
                child: Padding(
                  padding: const EdgeInsets.all(12),
                  child: Column(crossAxisAlignment: CrossAxisAlignment.start, children: [
                    Text(task.title, style: theme.textTheme.titleSmall, maxLines: 1, overflow: TextOverflow.ellipsis),
                    Text('${task.artist} · ${task.quality}', style: theme.textTheme.bodySmall, maxLines: 1, overflow: TextOverflow.ellipsis),
                    const SizedBox(height: 8),
                    if (task.state == _DownloadState.downloading || task.state == _DownloadState.completed)
                      LinearProgressIndicator(value: task.total > 0 ? (task.received / task.total).clamp(0.0, 1.0).toDouble() : null),
                    const SizedBox(height: 4),
                    Row(children: [
                      Expanded(child: Text(
                        task.state == _DownloadState.completed ? '已保存 · ${_formatBytes(task.received)} · ${task.savedLocation ?? '位置未知'}' :
                        task.state == _DownloadState.downloading ? '${_formatBytes(task.received)} / ${task.total > 0 ? _formatBytes(task.total) : '计算中'}' :
                        task.state == _DownloadState.paused ? '已暂停' :
                        task.state == _DownloadState.failed ? '失败：${task.error ?? '未知错误'}' : '等待中',
                        style: theme.textTheme.bodySmall,
                      )),
                      if (task.state == _DownloadState.queued || task.state == _DownloadState.downloading)
                        IconButton(onPressed: () => _queue.pause(task.id), icon: const Icon(Icons.pause_circle_outline)),
                      if (task.state == _DownloadState.paused || task.state == _DownloadState.failed)
                        IconButton(onPressed: () => _queue.resume(task.id), icon: const Icon(Icons.play_circle_outline)),
                      IconButton(onPressed: () => _queue.remove(task.id), icon: const Icon(Icons.delete_outline)),
                    ]),
                    if (task.error != null)
                      Padding(
                        padding: const EdgeInsets.only(top: 4),
                        child: Text(
                          task.error!,
                          style: theme.textTheme.bodySmall?.copyWith(
                            color: theme.colorScheme.error,
                          ),
                        ),
                      ),
                    Text('${task.source} · ${task.fileName}', style: theme.textTheme.labelSmall, maxLines: 1, overflow: TextOverflow.ellipsis),
                  ]),
                ),
              ),
            const SizedBox(height: 8),
            Text('下载在应用进程运行期间执行；进程被系统回收后，重新打开应用会从临时文件续传。当前版本尚未接入系统级后台下载服务。', style: theme.textTheme.bodySmall?.copyWith(color: theme.colorScheme.onSurfaceVariant)),
            const SizedBox(height: 6),
            Text('酷狗云盘歌曲：从歌曲列表的「更多 → 下载管理」进入后，会下载你自己云盘中的原始文件。商业曲库播放地址不会作为下载源。', style: theme.textTheme.bodySmall?.copyWith(color: theme.colorScheme.onSurfaceVariant)),
          ],
        ),
      ),
    );
  }
}
