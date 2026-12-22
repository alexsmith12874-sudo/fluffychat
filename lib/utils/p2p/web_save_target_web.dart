// Bubbl: saving a received file in the browser.
//
// Chrome and Edge can write straight to a file the person picks, so even very
// large files never sit in memory. Other browsers collect the data and start a
// normal download at the end, which is limited by memory.

import 'dart:js_interop';
import 'dart:js_interop_unsafe';
import 'dart:typed_data';

import 'package:universal_html/html.dart' as html;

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
