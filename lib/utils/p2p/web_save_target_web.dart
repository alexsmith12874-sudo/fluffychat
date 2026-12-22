// Bubbl: saving a received file in the browser.
//
// Chrome and Edge can write straight to a file the person picks, so even very
// large files never sit in memory. Other browsers collect the data and start a
// normal download at the end, which is limited by memory.

import 'dart:async';
import 'dart:js_interop';
import 'dart:js_interop_unsafe';
import 'dart:math';
import 'dart:typed_data';

import 'package:file_selector/file_selector.dart' show XFile;
import 'package:universal_html/html.dart' as html;

/// Reads a file the person picked in the browser, a few MB at a time, so a
/// big video is never held in memory all at once.
Stream<Uint8List> webReadChunks(XFile file) async* {
  final path = file.path;
  if (!path.startsWith('blob:')) {
    // Not a browser file handle, use the normal reader.
    yield* file.openRead();
    return;
  }
  final request = await html.HttpRequest.request(path, responseType: 'blob');
  final blob = request.response as html.Blob;
  const slice = 2 * 1024 * 1024;
  for (var start = 0; start < blob.size; start += slice) {
    final end = min(start + slice, blob.size);
    yield await _readSlice(blob.slice(start, end));
  }
}

Future<Uint8List> _readSlice(html.Blob part) {
  final reader = html.FileReader();
  final done = Completer<Uint8List>();
  reader.onLoadEnd.first.then((_) {
    final result = reader.result;
    if (done.isCompleted) return;
    if (result is Uint8List) {
      done.complete(result);
    } else if (result is ByteBuffer) {
      done.complete(result.asUint8List());
    } else {
      done.completeError('Could not read the file.');
    }
  });
  reader.onError.first.then((_) {
    if (!done.isCompleted) done.completeError('Could not read the file.');
  });
  reader.readAsArrayBuffer(part);
  return done.future;
}

abstract class WebSaveTarget {
  /// Files above this size are refused where streaming to disk is missing.
  static const int memoryLimit = 1024 * 1024 * 1024;

  /// Must be called straight from the tap on "Download", because the browser
  /// only shows the save dialog in response to a tap.
  /// Returns null if the person closed the save dialog.
  static Future<WebSaveTarget?> prepare(String name, int size) async {
    if (globalContext.has('showSaveFilePicker')) {
      try {
        final options = <String, Object?>{'suggestedName': name}.jsify();
        final handle = await globalContext
            .callMethod<JSPromise<JSObject>>('showSaveFilePicker'.toJS, options)
            .toDart;
        final writable = await handle
            .callMethod<JSPromise<JSObject>>('createWritable'.toJS)
            .toDart;
        final savedName = (handle.getProperty<JSString?>('name'.toJS))?.toDart;
        return _StreamTarget(writable, savedName ?? name);
      } catch (e) {
        if (e.toString().contains('AbortError')) return null;
        rethrow;
      }
    }
    if (size > memoryLimit) {
      throw StateError(
        'This browser can only receive files up to 1 GB. '
        'Use Chrome or Edge on a computer for bigger files.',
      );
    }
    return _MemoryTarget(name);
  }

  Future<void> write(Uint8List bytes);

  /// Finishes the file and returns a short text for the file card.
  Future<String> finish();

  Future<void> abort();
}

class _StreamTarget implements WebSaveTarget {
  final JSObject _writable;
  final String _name;
  bool _done = false;

  _StreamTarget(this._writable, this._name);

  @override
  Future<void> write(Uint8List bytes) async {
    await _writable.callMethod<JSPromise<JSAny?>>('write'.toJS, bytes.toJS).toDart;
  }

  @override
  Future<String> finish() async {
    _done = true;
    await _writable.callMethod<JSPromise<JSAny?>>('close'.toJS).toDart;
    return 'Saved as $_name in the place you chose.';
  }

  @override
  Future<void> abort() async {
    if (_done) return;
    _done = true;
    try {
      await _writable.callMethod<JSPromise<JSAny?>>('abort'.toJS).toDart;
    } catch (_) {}
  }
}

class _MemoryTarget implements WebSaveTarget {
  static const int _packSize = 8 * 1024 * 1024;

  final String _name;
  final List<Object> _parts = [];
  final List<Uint8List> _chunks = [];
  int _chunkBytes = 0;
  bool _done = false;

  _MemoryTarget(this._name);

  @override
  Future<void> write(Uint8List bytes) async {
    if (_done) return;
    _chunks.add(bytes);
    _chunkBytes += bytes.length;
    if (_chunkBytes >= _packSize) _pack();
  }

  // Packing small pieces into a browser Blob lets the browser keep the data
  // outside the page's own memory where it can.
  void _pack() {
    if (_chunks.isEmpty) return;
    _parts.add(html.Blob(List<Object>.of(_chunks)));
    _chunks.clear();
    _chunkBytes = 0;
  }

  @override
  Future<String> finish() async {
    _done = true;
    _pack();
    final blob = html.Blob(_parts, 'application/octet-stream');
    final url = html.Url.createObjectUrlFromBlob(blob);
    final link = html.AnchorElement(href: url)..download = _name;
    html.document.body?.append(link);
    link.click();
    link.remove();
    Future.delayed(
      const Duration(minutes: 2),
      () => html.Url.revokeObjectUrl(url),
    );
    _parts.clear();
    return 'Saved to your Downloads folder as $_name.';
  }

  @override
  Future<void> abort() async {
    _done = true;
    _parts.clear();
    _chunks.clear();
    _chunkBytes = 0;
  }
}
