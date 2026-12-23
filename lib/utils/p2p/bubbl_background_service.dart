// Bubbl: keeps the app connected in the background on Android so the other
// person can download a file from this phone (and this phone can receive
// files) without Bubbl being open on screen.

import 'dart:async';

import 'package:fluffychat/utils/platform_infos.dart';
import 'package:flutter_foreground_task/flutter_foreground_task.dart';
import 'package:matrix/matrix.dart';
import 'package:shared_preferences/shared_preferences.dart';

abstract class BubblBackgroundService {
  /// True while the long-running background service is running.
  static bool active = false;

  /// Master switch for the background service.
  static const bool enabled = true;

  /// Switched off while we capture the real crash with adb.
  static const bool useCrashGuard = false;

  static bool _starting = false;

  /// Last reason the service could not start (null if none).
  static String? lastError;
  static const String _crashKey = 'bubbl_background_crashed_v1';
  static const String _askedKey = 'bubbl_background_asked_v1';

  static Future<void> start() async {
    if (!enabled || !PlatformInfos.isAndroid || _starting) return;
    _starting = true;
    try {
      // The phone can stop the service while the app itself stays alive. So
      // "active" is not trusted on its own: only skip if it really runs.
      if (active) {
        try {
          if (await FlutterForegroundTask.isRunningService) return;
        } catch (_) {
          return;
        }
        Logs().w('[Bubbl] Background service was stopped, starting it again');
        active = false;
      }
      // Crash guard: if the previous start never survived 10 seconds, the
      // phone probably killed the app because of the service. Stay off so
      // the app keeps opening.
      final guard = await SharedPreferences.getInstance();
      if (useCrashGuard && (guard.getBool(_crashKey) ?? false)) {
        lastError = 'Disabled after a crash on the previous start';
        Logs().w('[Bubbl] Background service disabled by crash guard');
        return;
      }
      await guard.setBool(_crashKey, true);
      Timer(const Duration(seconds: 10), () async {
        try {
          (await SharedPreferences.getInstance()).remove(_crashKey);
        } catch (_) {}
      });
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

      // Notification permission first: Android hides the service
      // notification if the permission is missing when the service starts.
      try {
        final permission =
            await FlutterForegroundTask.checkNotificationPermission();
        if (permission != NotificationPermission.granted) {
          await FlutterForegroundTask.requestNotificationPermission().timeout(
            const Duration(seconds: 45),
          );
        }
      } catch (e, s) {
        Logs().w('[Bubbl] Notification permission request failed', e, s);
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
        notificationIcon: const NotificationIcon(
          metaDataName: 'com.bubbl.chat.notification_icon',
        ),
      );
      active = result is ServiceRequestSuccess;
      Logs().i('[Bubbl] Background service started: $active ($result)');
      if (!active && result is ServiceRequestFailure) {
        lastError = result.error.toString();
      }
      // Ask for permissions after the service is up, without blocking it.
      _askPermissions();
    } catch (e, s) {
      lastError = e.toString();
      Logs().w('[Bubbl] Unable to start the background service', e, s);
    } finally {
      _starting = false;
    }
  }

  static Future<void> _askPermissions() async {
    try {
      final prefs = await SharedPreferences.getInstance();
      if (!(prefs.getBool(_askedKey) ?? false)) {
        await prefs.setBool(_askedKey, true);
        if (!await FlutterForegroundTask.isIgnoringBatteryOptimizations) {
          await FlutterForegroundTask.requestIgnoreBatteryOptimization();
        }
      }
    } catch (e, s) {
      Logs().w('[Bubbl] Permission request failed', e, s);
    }
  }
}
