import 'package:supabase_flutter/supabase_flutter.dart';

/// Remote row source consumed by [DataLocalSupabaseAdapter].
abstract interface class DataLocalSupabaseSource {
  /// Fetches the current remote materialized view.
  Future<List<Map<String, Object?>>> fetch();

  /// Emits complete snapshots of the remote materialized view.
  Stream<List<Map<String, Object?>>> watch();
}

/// Supabase table and Realtime implementation of [DataLocalSupabaseSource].
final class DataLocalSupabaseTableSource implements DataLocalSupabaseSource {
  /// Creates a source for [table].
  const DataLocalSupabaseTableSource({
    required this.client,
    required this.table,
    required this.primaryKey,
  });

  /// Supabase client, including a non-default or test client when required.
  final SupabaseClient client;

  /// PostgreSQL table exposed by Supabase.
  final String table;

  /// Primary-key column used by Supabase Realtime.
  final String primaryKey;

  @override
  Future<List<Map<String, Object?>>> fetch() async {
    final rows = await client.from(table).select();
    return rows
        .map<Map<String, Object?>>((row) => Map<String, Object?>.from(row))
        .toList(growable: false);
  }

  @override
  Stream<List<Map<String, Object?>>> watch() => client
      .from(table)
      .stream(primaryKey: <String>[primaryKey])
      .map(
        (rows) => rows
            .map<Map<String, Object?>>((row) => Map<String, Object?>.from(row))
            .toList(growable: false),
      );
}
