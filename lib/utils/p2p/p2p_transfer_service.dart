// Bubbl: direct phone-to-phone file transfer over a WebRTC data channel.
// The Matrix chat is only used to exchange the small connection messages.
// The file itself never touches a server.

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:connectivity_plus/connectivity_plus.dart';
import 'package:file_selector/file_selector.dart';
import 'package:flutter/foundation.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart' as rtc;
import 'package:matrix/matrix.dart';
import 'package:path_provider/path_provider.dart';
import 'package:shared_preferences/shared_preferences.dart';

import 'package:fluffychat/utils/p2p/web_save_target.dart';

enum P2PPhase { idle, queued, waiting, connecting, transferring, done, failed }

class P2PTransferState {
  final P2PPhase phase;
  final int bytes;
  final int total;
  final String? message;
  final String? savedPath;

  const P2PTransferState(
    this.phase, {
    this.bytes = 0,
    this.total = 0,
    this.message,
    this.savedPath,
  });
}

class P2PFileInfo {
  final String id;
  final String name;
  final int size;

  /// The device that offered the file (used for chats with yourself).
  final String? dev;

  const P2PFileInfo(this.id, this.name, this.size, [this.dev]);

  static P2PFileInfo? fromEvent(Event event) {
    final raw = event.content[P2PTransferService.contentKey];
    if (raw is! Map) return null;
    final id = raw['id'];
    final name = raw['name'];
    final size = raw['size'];
    if (id is! String || name is! String || size is! int) return null;
    final dev = raw['dev'];
    return P2PFileInfo(id, name, size, dev is String ? dev : null);
  }
}

/// True if this event was sent by this very device. In a normal chat every
/// event from your own account counts as yours, as before. Only in a chat
/// where you are the only member (Personal notes) is an event from another
/// device of yours treated as coming from someone else.
bool p2pSentByThisDevice(Event event) {
  final client = event.room.client;
  if (event.senderId != client.userID) return false;
  final joined = event.room.summary.mJoinedMemberCount ?? 99;
  if (joined > 1) return true;
  final raw = event.content[P2PTransferService.contentKey];
  final dev = raw is Map ? raw['dev'] : event.content['dev'];
  return dev is! String || dev == client.deviceID;
}

String p2pFormatBytes(int bytes) {
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  var value = bytes.toDouble();
  var unit = 0;
  while (value >= 1024 && unit < units.length - 1) {
    value /= 1024;
    unit++;
  }
  final text = unit == 0 ? value.toStringAsFixed(0) : value.toStringAsFixed(1);
  return '$text ${units[unit]}';
}

class _Offered {
  final String roomId;
  final XFile file;
  final String name;
  final int size;
  final int offeredAt;

  _Offered(this.roomId, this.file, this.name, this.size, {int? offeredAt})
    : offeredAt = offeredAt ?? DateTime.now().millisecondsSinceEpoch;
}

class _Pending {
  final String roomId;
  final String eventId;
  final String transferId;
  final int firstSeen;
  int attempts;
  int nextAt;

  _Pending({
    required this.roomId,
    required this.eventId,
    required this.transferId,
    required this.firstSeen,
    required this.nextAt,
    this.attempts = 0,
  });

  Map<String, Object> toJson() => {
    'r': roomId,
    'e': eventId,
    't': transferId,
    'f': firstSeen,
    'a': attempts,
    'n': nextAt,
  };

  static _Pending? fromJson(Object? raw) {
    if (raw is! Map) return null;
    final r = raw['r'];
    final e = raw['e'];
    final t = raw['t'];
    final f = raw['f'];
    final a = raw['a'];
    final n = raw['n'];
    if (r is! String || e is! String || t is! String) return null;
    if (f is! int || a is! int || n is! int) return null;
    return _Pending(
      roomId: r,
      eventId: e,
      transferId: t,
      firstSeen: f,
      attempts: a,
      nextAt: n,
    );
  }
}

class _Session {
  final String id;
  final String transferId;
  final Room room;
  final bool isSender;

  rtc.RTCPeerConnection? pc;
  rtc.RTCDataChannel? dc;
  Timer? timeout;
  bool closed = false;
  bool finished = false;
  bool started = false;
  String? eventId;

  // Receiver side
  IOSink? sink;
  File? file;
  WebSaveTarget? webTarget; // web only
  String name = 'file';
  int total = 0;
  int received = 0;
  int lastReported = 0;
  Future<void> chain = Future.value();

  _Session({
    required this.id,
    required this.transferId,
    required this.room,
    required this.isSender,
  });
}

class P2PTransferService {
  static const String signalType = 'im.bubbl.p2p.signal';
  static const String contentKey = 'im.bubbl.p2p';

  static const int _chunkSize = 16 * 1024;
  static const int _maxBuffered = 1024 * 1024;
  static const Duration _connectTimeout = Duration(seconds: 30);

  // Automatic downloads: retry after 1, 2, 5, 15 and then every 60 minutes.
  static const List<int> _backoffMinutes = [1, 2, 5, 15, 60];
  static const Duration _giveUpAfter = Duration(days: 3);
  static const String _pendingKey = 'bubbl_p2p_pending_v1';
  static const String _doneKey = 'bubbl_p2p_done_v1';

  static const Map<String, dynamic> _iceConfig = {
    'iceServers': [
      {'urls': 'stun:stun.l.google.com:19302'},
      {'urls': 'stun:stun1.l.google.com:19302'},
    ],
    'sdpSemantics': 'unified-plan',
  };

  static final Map<Client, P2PTransferService> _services = {};

  static void attach(Client client) {
    _services.putIfAbsent(client, () => P2PTransferService._(client));
  }

  static P2PTransferService? of(Client client) => _services[client];

  final Client client;
  final Map<String, _Offered> _offered = {};
  final Map<String, _Session> _sessions = {};
  final Map<String, ValueNotifier<P2PTransferState>> _states = {};
  final Map<String, _Pending> _pending = {};
  final List<String> _done = [];
  SharedPreferences? _prefs;
  bool _ticking = false;

  P2PTransferService._(this.client) {
    client.onTimelineEvent.stream.listen(_onEvent);
    unawaited(_init());
  }

  String get _pendingPrefsKey => '${_pendingKey}_${client.clientName}';
  String get _donePrefsKey => '${_doneKey}_${client.clientName}';
  String get _offersPrefsKey => 'bubbl_p2p_offers_v1_${client.clientName}';

  static const Duration _offerLifetime = Duration(days: 14);

  /// Sender: remember which files are on offer, so they survive a restart.
  void _saveOffers() {
    if (kIsWeb) return; // a browser tab cannot keep files across reloads
    final prefs = _prefs;
    if (prefs == null) return;
    final cutoff = DateTime.now().millisecondsSinceEpoch -
        _offerLifetime.inMilliseconds;
    _offered.removeWhere((_, o) => o.offeredAt < cutoff);
    prefs.setStringList(
      _offersPrefsKey,
      _offered.entries
          .where((e) => e.value.file.path.isNotEmpty)
          .map(
            (e) => jsonEncode({
              'id': e.key,
              'roomId': e.value.roomId,
              'path': e.value.file.path,
              'name': e.value.name,
              'size': e.value.size,
              'at': e.value.offeredAt,
            }),
          )
          .toList(),
    );
  }

  void _loadOffers(SharedPreferences prefs) {
    if (kIsWeb) return;
    final cutoff = DateTime.now().millisecondsSinceEpoch -
        _offerLifetime.inMilliseconds;
    for (final raw in prefs.getStringList(_offersPrefsKey) ?? const <String>[]) {
      try {
        final m = jsonDecode(raw);
        if (m is! Map) continue;
        final id = m['id'] as String;
        final path = m['path'] as String;
        final at = (m['at'] as num).toInt();
        if (at < cutoff || !File(path).existsSync()) continue;
        final size = (m['size'] as num).toInt();
        final name = m['name'] as String;
        _offered[id] = _Offered(
          m['roomId'] as String,
          XFile(path, name: name),
          name,
          size,
          offeredAt: at,
        );
        _setState(
          id,
          P2PTransferState(
            P2PPhase.waiting,
            total: size,
            message: 'Waiting for the other person to download.',
          ),
        );
      } catch (_) {}
    }
  }

  Future<void> _init() async {
    try {
      final prefs = await SharedPreferences.getInstance();
      _prefs = prefs;
      for (final raw
          in prefs.getStringList(_pendingPrefsKey) ?? const <String>[]) {
        try {
          final p = _Pending.fromJson(jsonDecode(raw));
          if (p == null) continue;
          _pending[p.eventId] = p;
          _setState(
            p.transferId,
            const P2PTransferState(
              P2PPhase.queued,
              message: 'Will download automatically on Wi-Fi.',
            ),
          );
        } catch (_) {}
      }
      _done.addAll(prefs.getStringList(_donePrefsKey) ?? const <String>[]);
      _loadOffers(prefs);
      _saveOffers();
    } catch (e) {
      Logs().w('[Bubbl P2P] Could not load pending downloads: $e');
    }
    Timer.periodic(const Duration(seconds: 30), (_) => _tick());
    unawaited(_tick());
  }

  void _save() {
    final prefs = _prefs;
    if (prefs == null) return;
    if (_done.length > 300) _done.removeRange(0, _done.length - 300);
    prefs.setStringList(
      _pendingPrefsKey,
      _pending.values.map((p) => jsonEncode(p.toJson())).toList(),
    );
    prefs.setStringList(_donePrefsKey, _done);
  }

  Future<bool> _onWifi() async {
    try {
      final results = await Connectivity().checkConnectivity();
      return results.contains(ConnectivityResult.wifi) ||
          results.contains(ConnectivityResult.ethernet);
    } catch (_) {
      return true;
    }
  }

  /// Receiver: remember a new file card so it downloads by itself.
  void _enqueue(Event event, P2PFileInfo info) {
    // In a browser the save dialog needs a tap, so no automatic downloads.
    if (kIsWeb) return;
    // Only chats with one other person download automatically, so a stranger
    // in a big group cannot fill your phone.
    final joined = event.room.summary.mJoinedMemberCount ?? 99;
    if (!event.room.isDirectChat && joined > 2) return;
    final eventId = event.eventId;
    if (_pending.containsKey(eventId) || _done.contains(eventId)) return;
    if (DateTime.now().difference(event.originServerTs) > _giveUpAfter) return;
    if (stateFor(info.id).value.phase != P2PPhase.idle) return;
    _pending[eventId] = _Pending(
      roomId: event.room.id,
      eventId: eventId,
      transferId: info.id,
      firstSeen: DateTime.now().millisecondsSinceEpoch,
      nextAt: DateTime.now().millisecondsSinceEpoch,
    );
    _setState(
      info.id,
      P2PTransferState(
        P2PPhase.queued,
        total: info.size,
        message: 'Will download automatically on Wi-Fi.',
      ),
    );
    _save();
    unawaited(_tick());
  }

  /// Starts the next due automatic download, one at a time, on Wi-Fi only.
  /// Catches file cards that arrived while the app was asleep.
  void _scanLastEvents() {
    try {
      for (final room in client.rooms) {
        final last = room.lastEvent;
        if (last == null || p2pSentByThisDevice(last)) continue;
        if (last.type != EventTypes.Message) continue;
        final info = P2PFileInfo.fromEvent(last);
        if (info != null) _enqueue(last, info);
      }
    } catch (e) {
      Logs().w('[Bubbl P2P] Scan for new files failed: $e');
    }
  }

  Future<void> _tick() async {
    if (_ticking) return;
    _scanLastEvents();
    if (_pending.isEmpty) return;
    _ticking = true;
    try {
      if (_sessions.values.any((s) => !s.isSender)) return;
      final now = DateTime.now().millisecondsSinceEpoch;
      _Pending? next;
      for (final p in List<_Pending>.of(_pending.values)) {
        if (now - p.firstSeen > _giveUpAfter.inMilliseconds) {
          _pending.remove(p.eventId);
          _setState(
            p.transferId,
            const P2PTransferState(
              P2PPhase.failed,
              message: 'The sender was not online for 3 days. Tap Try again.',
            ),
          );
          _save();
          continue;
        }
        if (p.nextAt <= now) {
          next = p;
          break;
        }
      }
      if (next == null) return;
      if (!await _onWifi()) return;
      final room = client.getRoomById(RoomId(next.roomId));
      if (room == null) {
        _pending.remove(next.eventId);
        _save();
        return;
      }
      final event = await room.getEventById(EventId(next.eventId));
      if (event == null) {
        next.nextAt = now + const Duration(minutes: 5).inMilliseconds;
        return;
      }
      await startReceive(event);
    } catch (e) {
      Logs().w('[Bubbl P2P] Automatic download check failed: $e');
    } finally {
      _ticking = false;
    }
  }

  /// Returns true if the download will be retried automatically.
  bool _scheduleRetry(_Session session) {
    final eventId = session.eventId;
    final pending = eventId == null ? null : _pending[eventId];
    if (pending == null) return false;
    final index = pending.attempts < _backoffMinutes.length
        ? pending.attempts
        : _backoffMinutes.length - 1;
    pending.attempts++;
    pending.nextAt =
        DateTime.now().millisecondsSinceEpoch +
        Duration(minutes: _backoffMinutes[index]).inMilliseconds;
    _save();
    return true;
  }

  void _markDone(_Session session) {
    final eventId = session.eventId;
    if (eventId == null) return;
    _pending.remove(eventId);
    _done.add(eventId);
    _save();
  }

  ValueNotifier<P2PTransferState> stateFor(String transferId) =>
      _states.putIfAbsent(
        transferId,
        () => ValueNotifier(const P2PTransferState(P2PPhase.idle)),
      );

  bool hasOffer(String transferId) => _offered.containsKey(transferId);

  void _setState(String id, P2PTransferState state) {
    stateFor(id).value = state;
  }

  static String _randomId() {
    final rng = Random.secure();
    final bytes = List<int>.generate(12, (_) => rng.nextInt(256));
    return bytes.map((b) => b.toRadixString(16).padLeft(2, '0')).join();
  }

  static String? _str(Map<String, Object?> map, String key) {
    final value = map[key];
    return value is String ? value : null;
  }

  Future<void> _signal(Room room, Map<String, dynamic> content) async {
    final deviceId = client.deviceID;
    await room.sendEvent(
      {...content, if (deviceId != null) 'dev': deviceId},
      type: signalType,
      displayPendingEvent: false,
    );
  }

  // ---------------------------------------------------------------------
  // Sender: offer a file in a chat
  // ---------------------------------------------------------------------

  Future<void> offerFile(Room room, XFile file) async {
    final id = _randomId();
    final size = await file.length();
    final name = file.name;
    _offered[id] = _Offered(room.id, file, name, size);
    _saveOffers();
    _setState(
      id,
      P2PTransferState(
        P2PPhase.waiting,
        total: size,
        message: 'Waiting for the other person to download. Keep Bubbl open.',
      ),
    );
    await room.sendEvent({
      'msgtype': MessageTypes.Text,
      'body': '📎 $name (${p2pFormatBytes(size)}) - sent directly with Bubbl',
      contentKey: {
        'id': id,
        'name': name,
        'size': size,
        if (client.deviceID != null) 'dev': client.deviceID,
      },
    });
  }

  // ---------------------------------------------------------------------
  // Receiver: tap "Download" on a file card
  // ---------------------------------------------------------------------

  Future<void> startReceive(Event event) async {
    final info = P2PFileInfo.fromEvent(event);
    if (info == null) return;
    final phase = stateFor(info.id).value.phase;
    if (phase == P2PPhase.waiting ||
        phase == P2PPhase.connecting ||
        phase == P2PPhase.transferring) {
      return;
    }
    // Web: ask where to save first, while the tap on "Download" is still fresh.
    WebSaveTarget? webTarget;
    if (kIsWeb) {
      try {
        webTarget = await WebSaveTarget.prepare(info.name, info.size);
      } catch (e) {
        _setState(
          info.id,
          P2PTransferState(
            P2PPhase.failed,
            total: info.size,
            message: e is StateError ? e.message : 'Could not start saving: $e',
          ),
        );
        return;
      }
      if (webTarget == null) return; // the save dialog was closed
    }
    final sid = _randomId();
    final session = _Session(
      id: sid,
      transferId: info.id,
      room: event.room,
      isSender: false,
    )
      ..total = info.size
      ..eventId = event.eventId
      ..webTarget = webTarget;
    _sessions[sid] = session;
    _setState(
      info.id,
      P2PTransferState(
        P2PPhase.waiting,
        total: info.size,
        message: 'Asking the sender...',
      ),
    );
    session.timeout = Timer(
      _connectTimeout,
      () => _fail(
        session,
        'The sender is offline or Bubbl is closed on their phone. '
        'Try again when they are online.',
      ),
    );
    try {
      await _signal(event.room, {'t': 'request', 'id': info.id, 'sid': sid});
    } catch (e) {
      _fail(session, 'Could not reach the chat server: $e');
    }
  }

  // ---------------------------------------------------------------------
  // Incoming connection messages
  // ---------------------------------------------------------------------

  void _onEvent(Event event) {
    if (p2pSentByThisDevice(event)) return;
    if (event.type == EventTypes.Message) {
      final info = P2PFileInfo.fromEvent(event);
      if (info != null) _enqueue(event, info);
      return;
    }
    if (event.type != signalType) return;
    if (DateTime.now().difference(event.originServerTs) >
        const Duration(minutes: 2)) {
      return;
    }
    final c = event.content;
    final type = _str(c, 't');
    final transferId = _str(c, 'id');
    final sid = _str(c, 'sid');
    if (type == null || transferId == null || sid == null) return;
    switch (type) {
      case 'request':
        _onRequest(event, transferId, sid);
        break;
      case 'offer':
        _onOffer(event, transferId, sid);
        break;
      case 'answer':
        _onAnswer(event, sid);
        break;
    }
  }

  Future<void> _onRequest(Event event, String transferId, String sid) async {
    final offered = _offered[transferId];
    if (offered == null || offered.roomId != event.room.id) return;
    if (_sessions.containsKey(sid)) return;
    final session = _Session(
      id: sid,
      transferId: transferId,
      room: event.room,
      isSender: true,
    );
    _sessions[sid] = session;
    _setState(
      transferId,
      P2PTransferState(
        P2PPhase.connecting,
        total: offered.size,
        message: 'Connecting...',
      ),
    );
    try {
      final pc = await rtc.createPeerConnection(_iceConfig);
      session.pc = pc;
      pc.onConnectionState = (state) => _onConnectionState(session, state);
      final dc = await pc.createDataChannel('file', rtc.RTCDataChannelInit());
      session.dc = dc;
      // The receiver says "ready" once it is listening, then we send.
      dc.onMessage = (message) {
        if (message.isBinary || session.started) return;
        try {
          final data = jsonDecode(message.text);
          if (data is Map && data['type'] == 'ready') {
            session.started = true;
            _sendFile(session, offered);
          }
        } catch (_) {}
      };

      final gathered = Completer<void>();
      pc.onIceGatheringState = (state) {
        if (state == rtc.RTCIceGatheringState.RTCIceGatheringStateComplete &&
            !gathered.isCompleted) {
          gathered.complete();
        }
      };
      final offer = await pc.createOffer();
      await pc.setLocalDescription(offer);
      await gathered.future.timeout(
        const Duration(seconds: 5),
        onTimeout: () {},
      );
      final local = await pc.getLocalDescription();
      await _signal(event.room, {
        't': 'offer',
        'id': transferId,
        'sid': sid,
        'sdp': local?.sdp ?? offer.sdp,
        'sdpType': local?.type ?? offer.type,
      });
      session.timeout = Timer(
        _connectTimeout,
        () => _fail(session, 'The other phone did not connect in time.'),
      );
    } catch (e) {
      _fail(session, 'Could not start the connection: $e');
    }
  }

  Future<void> _onOffer(Event event, String transferId, String sid) async {
    final session = _sessions[sid];
    if (session == null || session.isSender || session.closed) return;
    final sdp = _str(event.content, 'sdp');
    final sdpType = _str(event.content, 'sdpType');
    if (sdp == null || sdpType == null) return;
    session.timeout?.cancel();
    _setState(
      transferId,
      P2PTransferState(
        P2PPhase.connecting,
        total: session.total,
        message: 'Connecting...',
      ),
    );
    session.timeout = Timer(
      _connectTimeout,
      () => _fail(session, 'Could not connect directly to the sender.'),
    );
    try {
      final pc = await rtc.createPeerConnection(_iceConfig);
      session.pc = pc;
      pc.onConnectionState = (state) => _onConnectionState(session, state);
      pc.onDataChannel = (channel) {
        session.dc = channel;
        channel.onMessage = (message) {
          session.chain = session.chain.then(
            (_) => _onReceiverMessage(session, message),
          );
        };
        channel.send(rtc.RTCDataChannelMessage(jsonEncode({'type': 'ready'})));
      };
      await pc.setRemoteDescription(rtc.RTCSessionDescription(sdp, sdpType));
      final gathered = Completer<void>();
      pc.onIceGatheringState = (state) {
        if (state == rtc.RTCIceGatheringState.RTCIceGatheringStateComplete &&
            !gathered.isCompleted) {
          gathered.complete();
        }
      };
      final answer = await pc.createAnswer();
      await pc.setLocalDescription(answer);
      await gathered.future.timeout(
        const Duration(seconds: 5),
        onTimeout: () {},
      );
      final local = await pc.getLocalDescription();
      await _signal(event.room, {
        't': 'answer',
        'id': transferId,
        'sid': sid,
        'sdp': local?.sdp ?? answer.sdp,
        'sdpType': local?.type ?? answer.type,
      });
    } catch (e) {
      _fail(session, 'Could not connect: $e');
    }
  }

  Future<void> _onAnswer(Event event, String sid) async {
    final session = _sessions[sid];
    if (session == null || !session.isSender || session.closed) return;
    final sdp = _str(event.content, 'sdp');
    final sdpType = _str(event.content, 'sdpType');
    final pc = session.pc;
    if (sdp == null || sdpType == null || pc == null) return;
    try {
      await pc.setRemoteDescription(rtc.RTCSessionDescription(sdp, sdpType));
    } catch (e) {
      _fail(session, 'Could not connect: $e');
    }
  }

  void _onConnectionState(_Session session, rtc.RTCPeerConnectionState state) {
    if (session.finished || session.closed) return;
    if (state ==
            rtc.RTCPeerConnectionState.RTCPeerConnectionStateFailed ||
        state == rtc.RTCPeerConnectionState.RTCPeerConnectionStateClosed) {
      _fail(
        session,
        'The direct connection failed. Some mobile networks block direct '
        'connections. Try the same Wi-Fi, or try again.',
      );
    }
  }

  // ---------------------------------------------------------------------
  // Sending the bytes
  // ---------------------------------------------------------------------

  Future<void> _sendFile(_Session session, _Offered offered) async {
    final dc = session.dc;
    if (dc == null || session.closed) return;
    session.timeout?.cancel();
    try {
      final size = await offered.file.length();
      await dc.send(
        rtc.RTCDataChannelMessage(
          jsonEncode({'type': 'meta', 'name': offered.name, 'size': size}),
        ),
      );
      _setState(
        session.transferId,
        P2PTransferState(
          P2PPhase.transferring,
          total: size,
          message: 'Sending...',
        ),
      );
      var sent = 0;
      var sinceCheck = 0;
      var lastReport = 0;
      final source =
          kIsWeb ? webReadChunks(offered.file) : offered.file.openRead();
      await for (final data in source) {
        for (var i = 0; i < data.length; i += _chunkSize) {
          if (session.closed) return;
          final end = min(i + _chunkSize, data.length);
          if (sinceCheck >= 8) {
            sinceCheck = 0;
            while ((await dc.getBufferedAmount()) > _maxBuffered) {
              if (session.closed) return;
              await Future.delayed(const Duration(milliseconds: 10));
            }
          }
          final chunk = Uint8List.sublistView(data, i, end);
          await dc.send(
            rtc.RTCDataChannelMessage.fromBinary(
              // Web: a plain copy, so the browser sends exactly this piece.
              kIsWeb ? Uint8List.fromList(chunk) : chunk,
            ),
          );
          sinceCheck++;
          sent += end - i;
          if (sent - lastReport >= 256 * 1024 || sent == size) {
            lastReport = sent;
            _setState(
              session.transferId,
              P2PTransferState(
                P2PPhase.transferring,
                bytes: sent,
                total: size,
                message: 'Sending...',
              ),
            );
          }
        }
      }
      // Let the buffer drain before announcing the end.
      final drainDeadline = DateTime.now().add(const Duration(minutes: 2));
      while ((await dc.getBufferedAmount()) > 0) {
        if (session.closed || DateTime.now().isAfter(drainDeadline)) break;
        await Future.delayed(const Duration(milliseconds: 20));
      }
      await dc.send(rtc.RTCDataChannelMessage(jsonEncode({'type': 'done'})));
      session.finished = true;
      _setState(
        session.transferId,
        P2PTransferState(
          P2PPhase.done,
          bytes: size,
          total: size,
          message: 'Sent',
        ),
      );
      Future.delayed(const Duration(seconds: 3), () => _close(session));
    } catch (e) {
      _fail(session, 'Sending stopped: $e');
    }
  }

  // ---------------------------------------------------------------------
  // Receiving the bytes
  // ---------------------------------------------------------------------

  Future<void> _onReceiverMessage(
    _Session session,
    rtc.RTCDataChannelMessage message,
  ) async {
    if (session.closed || session.finished) return;
    try {
      if (!message.isBinary) {
        final data = jsonDecode(message.text);
        if (data is! Map) return;
        if (data['type'] == 'meta') {
          session.timeout?.cancel();
          final name = data['name'];
          final size = data['size'];
          session.name = name is String ? name : 'file';
          session.total = size is int ? size : session.total;
          if (kIsWeb) {
            if (session.webTarget == null) {
              _fail(session, 'No place to save the file was chosen.');
              return;
            }
          } else {
            final dir = await getApplicationDocumentsDirectory();
            final folder = Directory('${dir.path}/Bubbl received');
            await folder.create(recursive: true);
            final safe = _safeName(session.name);
            final file = File(
              '${folder.path}/${DateTime.now().millisecondsSinceEpoch}_$safe',
            );
            session.file = file;
            session.sink = file.openWrite();
          }
          _setState(
            session.transferId,
            P2PTransferState(
              P2PPhase.transferring,
              total: session.total,
              message: 'Receiving...',
            ),
          );
        } else if (data['type'] == 'done') {
          await session.sink?.flush();
          await session.sink?.close();
          session.sink = null;
          if (kIsWeb && session.received != session.total) {
            final target = session.webTarget;
            session.webTarget = null;
            await target?.abort();
          }
          if (session.received != session.total) {
            _fail(
              session,
              'The file arrived incomplete '
              '(${p2pFormatBytes(session.received)} of '
              '${p2pFormatBytes(session.total)}). Try again.',
            );
            return;
          }
          String? savedPath = session.file?.path;
          if (kIsWeb) {
            final target = session.webTarget;
            session.webTarget = null;
            savedPath = await target?.finish();
          }
          session.finished = true;
          _markDone(session);
          _setState(
            session.transferId,
            P2PTransferState(
              P2PPhase.done,
              bytes: session.received,
              total: session.total,
              message: 'Received',
              savedPath: savedPath,
            ),
          );
          Future.delayed(const Duration(seconds: 2), () => _close(session));
        }
        return;
      }
      final bytes = message.binary;
      if (kIsWeb) {
        final target = session.webTarget;
        if (target == null) return;
        await target.write(bytes);
      } else {
        final sink = session.sink;
        if (sink == null) return;
        sink.add(bytes);
      }
      session.received += bytes.length;
      if (session.received - session.lastReported >= 256 * 1024) {
        session.lastReported = session.received;
        _setState(
          session.transferId,
          P2PTransferState(
            P2PPhase.transferring,
            bytes: session.received,
            total: session.total,
            message: 'Receiving...',
          ),
        );
      }
    } catch (e) {
      _fail(session, 'Receiving stopped: $e');
    }
  }

  static String _safeName(String name) {
    var safe = name.replaceAll(RegExp(r'[\\/:*?"<>|\x00-\x1f]'), '_');
    safe = safe.replaceAll(RegExp(r'^\.+'), '_');
    if (safe.isEmpty) safe = 'file';
    if (safe.length > 120) {
      final dot = safe.lastIndexOf('.');
      final ext = dot > 0 && safe.length - dot <= 10 ? safe.substring(dot) : '';
      safe = safe.substring(0, 100) + ext;
    }
    return safe;
  }

  // ---------------------------------------------------------------------
  // Cleanup
  // ---------------------------------------------------------------------

  void _fail(_Session session, String message) {
    if (session.closed || session.finished) return;
    Logs().w('[Bubbl P2P] ${session.transferId}: $message');
    final isSender = session.isSender;
    final total = session.total;
    final willRetry = !isSender && _scheduleRetry(session);
    _setState(
      session.transferId,
      P2PTransferState(
        P2PPhase.failed,
        total: total,
        message: willRetry
            ? '$message Bubbl will retry automatically.'
            : message,
      ),
    );
    _close(session);
    // A sender can be asked again, so keep the file offered.
    if (isSender && _offered.containsKey(session.transferId)) {
      Future.delayed(const Duration(seconds: 4), () {
        final state = stateFor(session.transferId).value;
        if (state.phase == P2PPhase.failed) {
          _setState(
            session.transferId,
            P2PTransferState(
              P2PPhase.waiting,
              total: _offered[session.transferId]?.size ?? 0,
              message:
                  'Waiting for the other person to download. Keep Bubbl open.',
            ),
          );
        }
      });
    }
  }

  void _close(_Session session) {
    if (session.closed) return;
    session.closed = true;
    session.timeout?.cancel();
    _sessions.remove(session.id);
    final sink = session.sink;
    session.sink = null;
    if (sink != null) {
      sink.close().catchError((_) {});
    }
    final webTarget = session.webTarget;
    session.webTarget = null;
    if (webTarget != null) {
      webTarget.abort().catchError((_) {});
    }
    try {
      session.dc?.close();
    } catch (_) {}
    try {
      session.pc?.close();
    } catch (_) {}
  }
}
