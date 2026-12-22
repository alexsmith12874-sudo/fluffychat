// Bubbl: stub used on phones and desktop. Saving through the browser is only
// needed on the web, see web_save_target_web.dart.

import 'dart:typed_data';

import 'package:file_selector/file_selector.dart' show XFile;

/// Outside the browser files are read the normal way.
Stream<Uint8List> webReadChunks(XFile file) => file.openRead();

abstract class WebSaveTarget {
  /// Not available outside the browser.
  static Future<WebSaveTarget?> prepare(String name, int size) async {
    throw UnsupportedError('Saving through the browser is web only.');
  }

  Future<void> write(Uint8List bytes);

  /// Finishes the file and returns a short text for the file card.
  Future<String> finish();

  Future<void> abort();
}
