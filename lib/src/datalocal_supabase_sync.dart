/// Result of reconciling a Supabase snapshot with a local collection.
final class DataLocalSupabaseSyncReport {
  /// Creates a synchronization report.
  const DataLocalSupabaseSyncReport({
    this.inserted = 0,
    this.updated = 0,
    this.deleted = 0,
  });

  /// Number of locally inserted rows.
  final int inserted;

  /// Number of locally updated rows.
  final int updated;

  /// Number of locally deleted rows.
  final int deleted;

  /// Total number of local mutations.
  int get changed => inserted + updated + deleted;
}
