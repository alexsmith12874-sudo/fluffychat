// Bubbl: direct phone-to-phone file transfer over a WebRTC data channel.
// The Matrix chat is only used to exchange the small connection messages.
// The file itself never touches a server.

import 'dart:async';
import 'dart:convert';
import 'dart:io';
import 'dart:math';
import 'dart:typed_data';

import 'package:file_selector/file_selector.dart';
import 'package:flutter/foundation.dart';
import 'package:flutter_webrtc/flutter_webrtc.dart' as rtc;
import 'package:matrix/matrix.dart';
import 'package:path_provider/path_provider.dart';

enum P2PPhase { idle, waiting, connecting, transferring, done, failed }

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

  const P2PFileInfo(this.id, this.name, this.size);

  static P2PFileInfo? fromEvent(Event event) {
    final raw = event.content[P2PTransferService.contentKey];
    if (raw is! Map) return null;
    final id = raw['id'];
    final name = raw['name'];
    final size = raw['size'];
    if (id is! String || name is! String || size is! int) return null;
    return P2PFileInfo(id, name, size);
  }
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
  final Room room;
  final XFile file;
  final String name;
  final int size;

  _Offered(this.room, this.file, this.name, this.size);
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

  // Receiver side
  IOSink? sink;
  File? file;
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

  static const Map<String, dynamic> _iceConfig = {
    'iceServers': [
      {'urls': 'stun:stun.l.google.com:19302'},
      {'urls': 'stun:stun1.l.google.com:19302'},
    ],
    'sdpSemantics': 'unified-plan',
  };

  static final Map<Client, P2PTransferService> _services = {};

  static void attach(Client client) {
    if (kIsWeb) return;
    _services.putIfAbsent(client, () => P2PTransferService._(client));
  }

  static P2PTransferService? of(Client client) => _services[client];

  final Client client;
  final Map<String, _Offered> _offered = {};
  final Map<String, _Session> _sessions = {};
  final Map<String, ValueNotifier<P2PTransferState>> _states = {};

  P2PTransferService._(this.client) {
    client.onTimelineEvent.stream.listen(_onEvent);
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
    await room.sendEvent(
      content,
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
    _offered[id] = _Offered(room, file, name, size);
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
      contentKey: {'id': id, 'name': name, 'size': size},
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
    final sid = _randomId();
    final session = _Session(
      id: sid,
      transferId: info.id,
      room: event.room,
      isSender: false,
    )..total = info.size;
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
    if (event.type != signalType) return;
    if (event.senderId == client.userID) return;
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
    if (offered == null || offered.room.id != event.room.id) return;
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
      await for (final data in offered.file.openRead()) {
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
          await dc.send(
            rtc.RTCDataChannelMessage.fromBinary(
              Uint8List.sublistView(data, i, end),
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
          final dir = await getApplicationDocumentsDirectory();
          final folder = Directory('${dir.path}/Bubbl received');
          await folder.create(recursive: true);
          final safe = _safeName(session.name);
          final file = File(
            '${folder.path}/${DateTime.now().millisecondsSinceEpoch}_$safe',
          );
          session.file = file;
          session.sink = file.openWrite();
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
          if (session.received != session.total) {
            _fail(
              session,
              'The file arrived incomplete '
              '(${p2pFormatBytes(session.received)} of '
              '${p2pFormatBytes(session.total)}). Try again.',
            );
            return;
          }
          session.finished = true;
          _setState(
            session.transferId,
            P2PTransferState(
              P2PPhase.done,
              bytes: session.received,
              total: session.total,
              message: 'Received',
              savedPath: session.file?.path,
            ),
          );
          Future.delayed(const Duration(seconds: 2), () => _close(session));
        }
        return;
      }
      final sink = session.sink;
      if (sink == null) return;
      final bytes = message.binary;
      sink.add(bytes);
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
    _setState(
      session.transferId,
      P2PTransferState(
        P2PPhase.failed,
        total: total,
        message: message,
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
    try {
      session.dc?.close();
    } catch (_) {}
    try {
      session.pc?.close();
    } catch (_) {}
  }
}
