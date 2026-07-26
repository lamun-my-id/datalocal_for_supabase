// ignore_for_file: prefer_initializing_formals

import 'dart:async';
import 'dart:convert';
import 'dart:typed_data';

import 'package:collection/collection.dart';
import 'package:datalocal/datalocal.dart';

import 'datalocal_supabase_source.dart';
import 'datalocal_supabase_sync.dart';

/// Materializes Supabase rows into a DataLocal map collection.
final class DataLocalSupabaseAdapter {
  /// Creates a Supabase adapter.
  DataLocalSupabaseAdapter({
    required DataLocalCollection<Map<String, Object?>> localCollection,
    required DataLocalSupabaseSource source,
    required String primaryKey,
  }) : _local = localCollection,
       _source = source,
       _primaryKey = primaryKey;

  static const _equality = DeepCollectionEquality();

  final DataLocalCollection<Map<String, Object?>> _local;
  final DataLocalSupabaseSource _source;
  final String _primaryKey;
  StreamSubscription<List<Map<String, Object?>>>? _subscription;
  Future<void> _pending = Future<void>.value();

  /// Whether a Supabase Realtime subscription is active.
  bool get isWatching => _subscription != null;

  /// Pulls and upserts the current remote rows.
  ///
  /// Rows absent from the response are retained because a custom source may
  /// represent a filtered or paginated query.
  Future<DataLocalSupabaseSyncReport> pull() async =>
      _reconcile(await _source.fetch(), deleteMissing: false);

  /// Starts serialized Realtime snapshot reconciliation.
  ///
  /// Set [deleteMissing] to false when the source emits partial snapshots.
  Stream<DataLocalSupabaseSyncReport> watch({bool deleteMissing = true}) {
    if (_subscription != null) {
      throw StateError('Supabase synchronization is already active.');
    }
    final controller = StreamController<DataLocalSupabaseSyncReport>();
    _subscription = _source.watch().listen(
      (rows) {
        _pending = _pending
            .then((_) async {
              final report = await _reconcile(
                rows,
                deleteMissing: deleteMissing,
              );
              if (!controller.isClosed) controller.add(report);
            })
            .catchError((Object error, StackTrace stackTrace) {
              if (!controller.isClosed) controller.addError(error, stackTrace);
            });
      },
      onError: controller.addError,
      onDone: controller.close,
    );
    controller.onCancel = stop;
    return controller.stream;
  }

  /// Stops Realtime synchronization and drains accepted snapshots.
  Future<void> stop() async {
    final subscription = _subscription;
    _subscription = null;
    await subscription?.cancel();
    await _pending;
  }

  Future<DataLocalSupabaseSyncReport> _reconcile(
    List<Map<String, Object?>> rows, {
    required bool deleteMissing,
  }) async {
    final remote = <String, Map<String, Object?>>{};
    for (final row in rows) {
      final id = row[_primaryKey];
      if (id == null || id.toString().isEmpty) {
        throw StateError('Supabase row has no non-empty $_primaryKey value.');
      }
      remote[id.toString()] = _normalizeMap(row);
    }

    final localSnapshot = await _local.query().get();
    final local = <String, DataLocalDocument<Map<String, Object?>>>{
      for (final document in localSnapshot.documents) document.id: document,
    };
    var inserted = 0;
    var updated = 0;
    var deleted = 0;

    for (final entry in remote.entries) {
      final current = local[entry.key];
      if (current == null) {
        await _local.insert(entry.value, id: entry.key);
        inserted++;
      } else if (!_equality.equals(current.data, entry.value)) {
        await _local.replace(
          entry.key,
          entry.value,
          expectedRevision: current.revision,
        );
        updated++;
      }
    }

    if (deleteMissing) {
      for (final entry in local.entries) {
        if (!remote.containsKey(entry.key)) {
          await _local.delete(
            entry.key,
            expectedRevision: entry.value.revision,
          );
          deleted++;
        }
      }
    }

    return DataLocalSupabaseSyncReport(
      inserted: inserted,
      updated: updated,
      deleted: deleted,
    );
  }

  Map<String, Object?> _normalizeMap(Map<String, Object?> value) =>
      <String, Object?>{
        for (final entry in value.entries) entry.key: _normalize(entry.value),
      };

  Object? _normalize(Object? value) {
    if (value is DateTime) return value.toUtc().toIso8601String();
    if (value is Uint8List) return base64Encode(value);
    if (value is Map) {
      return <String, Object?>{
        for (final entry in value.entries)
          entry.key.toString(): _normalize(entry.value),
      };
    }
    if (value is Iterable) {
      return value.map(_normalize).toList(growable: false);
    }
    return value;
  }
}
