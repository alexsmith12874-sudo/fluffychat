// Bubbl: the chat card for a file that is sent directly phone-to-phone.

import 'dart:io';

import 'package:fluffychat/utils/p2p/p2p_transfer_service.dart';
import 'package:fluffychat/utils/platform_infos.dart';
import 'package:flutter/foundation.dart';
import 'package:material_ui/material_ui.dart';
import 'package:matrix/matrix.dart';
import 'package:share_plus/share_plus.dart';
import 'package:url_launcher/url_launcher.dart';

class P2PFileCard extends StatelessWidget {
  final Event event;
  final Color textColor;

  const P2PFileCard({super.key, required this.event, required this.textColor});

  @override
  Widget build(BuildContext context) {
    final info = P2PFileInfo.fromEvent(event);
    if (info == null) {
      return Padding(
        padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 8),
        child: Text(event.body, style: TextStyle(color: textColor)),
      );
    }
    final service = P2PTransferService.of(event.room.client);
    final isMine = event.senderId == event.room.client.userID;

    return Padding(
      padding: const EdgeInsets.all(12),
      child: ConstrainedBox(
        constraints: const BoxConstraints(minWidth: 220, maxWidth: 320),
        child: service == null
            ? _header(info, 'Direct transfer is not available on this device.')
            : ValueListenableBuilder<P2PTransferState>(
                valueListenable: service.stateFor(info.id),
                builder: (context, state, _) =>
                    _body(context, service, info, state, isMine),
              ),
      ),
    );
  }

  Widget _header(P2PFileInfo info, String? subtitle) {
    return Row(
      children: [
        Icon(Icons.insert_drive_file_outlined, color: textColor, size: 36),
        const SizedBox(width: 12),
        Expanded(
          child: Column(
            crossAxisAlignment: CrossAxisAlignment.start,
            children: [
              Text(
                info.name,
                maxLines: 2,
                overflow: TextOverflow.ellipsis,
                style: TextStyle(color: textColor, fontWeight: FontWeight.bold),
              ),
              Text(
                p2pFormatBytes(info.size),
                style: TextStyle(color: textColor.withAlpha(200)),
              ),
              if (subtitle != null)
                Padding(
                  padding: const EdgeInsets.only(top: 4),
                  child: Text(
                    subtitle,
                    style: TextStyle(
                      color: textColor.withAlpha(200),
                      fontSize: 12,
                    ),
                  ),
                ),
            ],
          ),
        ),
      ],
    );
  }

  Widget _body(
    BuildContext context,
    P2PTransferService service,
    P2PFileInfo info,
    P2PTransferState state,
    bool isMine,
  ) {
    final progress = state.total > 0 ? state.bytes / state.total : null;
    final busy =
        state.phase == P2PPhase.connecting ||
        state.phase == P2PPhase.transferring;

    final children = <Widget>[
      _header(info, 'Sent directly, not stored on any server'),
      const SizedBox(height: 8),
    ];

    if (state.phase == P2PPhase.transferring ||
        state.phase == P2PPhase.connecting) {
      children.add(
        LinearProgressIndicator(
          value: state.phase == P2PPhase.transferring ? progress : null,
        ),
      );
      children.add(const SizedBox(height: 4));
      children.add(
        Text(
          state.phase == P2PPhase.transferring
              ? '${state.message ?? ''} ${p2pFormatBytes(state.bytes)} '
                    'of ${p2pFormatBytes(state.total)}'
              : state.message ?? 'Connecting...',
          style: TextStyle(color: textColor, fontSize: 12),
        ),
      );
    } else if (state.phase == P2PPhase.failed ||
        state.phase == P2PPhase.queued) {
      children.add(
        Text(
          state.message ?? 'Transfer failed',
          style: TextStyle(color: textColor, fontSize: 12),
        ),
      );
    } else if (state.phase == P2PPhase.done && state.savedPath != null) {
      children.add(
        Text(
          kIsWeb ? 'Received. ${state.savedPath}' : 'Received. Saved inside Bubbl.',
          style: TextStyle(color: textColor, fontSize: 12),
        ),
      );
    } else if (state.phase == P2PPhase.done) {
      children.add(
        Text('Sent.', style: TextStyle(color: textColor, fontSize: 12)),
      );
    }

    if (isMine) {
      if (!service.hasOffer(info.id) && state.phase == P2PPhase.idle) {
        children.add(
          Text(
            'This file is no longer available because Bubbl was restarted. '
            'Send it again.',
            style: TextStyle(color: textColor, fontSize: 12),
          ),
        );
      } else if (state.phase == P2PPhase.waiting) {
        children.add(
          Text(
            state.message ?? 'Waiting for the other person...',
            style: TextStyle(color: textColor, fontSize: 12),
          ),
        );
      }
    } else {
      if (state.phase == P2PPhase.done && state.savedPath != null) {
        final savedPath = state.savedPath!;
        if (kIsWeb) {
          // The browser already saved the file, nothing more to show.
        } else if (PlatformInfos.isDesktop) {
          // The phone share sheet does not exist on desktop.
          children.add(
            Padding(
              padding: const EdgeInsets.only(top: 8),
              child: Wrap(
                children: [
                  TextButton.icon(
                    icon: const Icon(Icons.open_in_new_outlined),
                    label: const Text('Open'),
                    onPressed: () => launchUrl(Uri.file(savedPath)),
                  ),
                  TextButton.icon(
                    icon: const Icon(Icons.folder_open_outlined),
                    label: const Text('Show in folder'),
                    onPressed: () => _showInFolder(savedPath),
                  ),
                ],
              ),
            ),
          );
        } else {
          children.add(
            Padding(
              padding: const EdgeInsets.only(top: 8),
              child: TextButton.icon(
                icon: const Icon(Icons.ios_share_outlined),
                label: const Text('Save or open'),
                onPressed: () => SharePlus.instance.share(
                  ShareParams(files: [XFile(savedPath)]),
                ),
              ),
            ),
          );
        }
      } else if (!busy && state.phase != P2PPhase.waiting) {
        children.add(
          Padding(
            padding: const EdgeInsets.only(top: 8),
            child: TextButton.icon(
              icon: const Icon(Icons.download_outlined),
              label: Text(
                state.phase == P2PPhase.failed
                    ? 'Try again'
                    : state.phase == P2PPhase.queued
                    ? 'Download now'
                    : 'Download',
              ),
              onPressed: () => service.startReceive(event),
            ),
          ),
        );
      } else if (state.phase == P2PPhase.waiting) {
        children.add(
          Text(
            state.message ?? 'Asking the sender...',
            style: TextStyle(color: textColor, fontSize: 12),
          ),
        );
      }
    }

    return Column(
      crossAxisAlignment: CrossAxisAlignment.start,
      mainAxisSize: MainAxisSize.min,
      children: children,
    );
  }
}

/// Desktop: open the folder that holds a received file and select the file.
Future<void> _showInFolder(String path) async {
  try {
    if (PlatformInfos.isWindows) {
      await Process.run('explorer.exe', ['/select,${path.replaceAll('/', '\\')}']);
    } else if (PlatformInfos.isMacOS) {
      await Process.run('open', ['-R', path]);
    } else {
      await launchUrl(Uri.file(File(path).parent.path));
    }
  } catch (_) {}
}
