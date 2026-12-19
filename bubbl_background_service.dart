// Bubbl: keeps the app connected in the background on Android so the other
// person can download a file from this phone (and this phone can receive
// files) without Bubbl being open on screen.

import 'package:fluffychat/utils/platform_infos.dart';
import 'package:flutter_foreground_task/flutter_foreground_task.dart';
import 'package:matrix/matrix.dart';
import 'package:shared_preferences/shared_preferences.dart';

abstract class BubblBackgroundService {
  /// True while the long-running background service is running.
  static bool active = false;

  static bool _starting = false;
  static const String _askedKey = 'bubbl_background_asked_v1';

  static Future<void> start() async {
    if (!PlatformInfos.isAndroid || active || _starting) return;
    _starting = true;
    try {
      FlutterForegroundTask.init(
        androidNotificationOptions: AndroidNotificationOptions(
          channelId: 'bubbl_connected',
          channelName: 'Bubbl connection',
          channelDescription:
              'Keeps Bubbl connected so files can be sent and received.',
          onlyAlertOnce: true,
          playSound: false,
          enableVibration: false,
          priority: NotificationPriority.LOW,
        ),
        iosNotificationOptions: const IOSNotificationOptions(
          showNotification: false,
          playSound: false,
        ),
        foregroundTaskOptions: ForegroundTaskOptions(
          eventAction: ForegroundTaskEventAction.nothing(),
          allowWakeLock: true,
          allowWifiLock: true,
        ),
      );

      final permission =
          await FlutterForegroundTask.checkNotificationPermission();
      if (permission != NotificationPermission.granted) {
        await FlutterForegroundTask.requestNotificationPermission();
      }

      // Ask once to be exempt from battery optimization, otherwise some
      // phones stop the connection after a while.
      final prefs = await SharedPreferences.getInstance();
      if (!(prefs.getBool(_askedKey) ?? false)) {
        await prefs.setBool(_askedKey, true);
        if (!await FlutterForegroundTask.isIgnoringBatteryOptimizations) {
          await FlutterForegroundTask.requestIgnoreBatteryOptimization();
        }
      }

      // A short-lived service may already be running (started for a push
      // message). Replace it with the long-running one.
      if (await FlutterForegroundTask.isRunningService) {
        await FlutterForegroundTask.stopService();
      }
      final result = await FlutterForegroundTask.startService(
        serviceTypes: [ForegroundServiceTypes.remoteMessaging],
        notificationTitle: 'Bubbl is connected',
        notificationText: 'Ready to send and receive files',
        notificationIcon: NotificationIcon(metaDataName: 'ic_launcher'),
      );
      active = result is ServiceRequestSuccess;
      Logs().i('[Bubbl] Background service started: $active ($result)');
    } catch (e, s) {
      Logs().w('[Bubbl] Unable to start the background service', e, s);
    } finally {
      _starting = false;
    }
  }
}
