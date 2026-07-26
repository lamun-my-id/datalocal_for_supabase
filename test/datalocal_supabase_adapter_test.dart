import 'dart:async';

import 'package:datalocal/datalocal.dart';
import 'package:datalocal_for_supabase/datalocal_for_supabase.dart';
import 'package:flutter_test/flutter_test.dart';

void main() {
  late DataLocalDatabase database;
  late DataLocalCollection<Map<String, Object?>> products;
  late _FakeSource source;
  late DataLocalSupabaseAdapter adapter;

  setUp(() async {
    database = await DataLocalDatabase.open(
      name: 'supabase-adapter-test',
      storage: DataLocalMemoryStorage(),
    );
    products = database.mapCollection('products');
    source = _FakeSource();
    adapter = DataLocalSupabaseAdapter(
      localCollection: products,
      source: source,
      primaryKey: 'id',
    );
  });

  tearDown(() async {
    await adapter.stop();
    await source.close();
    await database.close();
  });

  test(
    'pull upserts rows, skips unchanged values, and retains extras',
    () async {
      await products.insert(<String, Object?>{
        'id': 'local',
        'name': 'Local',
      }, id: 'local');
      source.rows = <Map<String, Object?>>[
        <String, Object?>{'id': 1, 'name': 'Remote'},
      ];

      final first = await adapter.pull();
      expect(first.inserted, 1);
      expect(await products.get('local'), isNotNull);
      expect((await products.require('1')).data['name'], 'Remote');

      final unchanged = await adapter.pull();
      expect(unchanged.changed, 0);

      source.rows = <Map<String, Object?>>[
        <String, Object?>{'id': 1, 'name': 'Updated'},
      ];
      final updated = await adapter.pull();
      expect(updated.updated, 1);
      expect((await products.require('1')).data['name'], 'Updated');
    },
  );

  test('watch reconciles complete snapshots including deletions', () async {
    final reports = <DataLocalSupabaseSyncReport>[];
    final subscription = adapter.watch().listen(reports.add);

    source.emit(<Map<String, Object?>>[
      <String, Object?>{'id': 'one', 'value': 1},
      <String, Object?>{'id': 'two', 'value': 2},
    ]);
    await _eventually(() async => await products.query().count() == 2);

    source.emit(<Map<String, Object?>>[
      <String, Object?>{'id': 'one', 'value': 3},
    ]);
    await _eventually(
      () async =>
          await products.query().count() == 1 &&
          (await products.get('one'))?.data['value'] == 3,
    );

    expect(reports.fold<int>(0, (total, report) => total + report.inserted), 2);
    expect(reports.fold<int>(0, (total, report) => total + report.updated), 1);
    expect(reports.fold<int>(0, (total, report) => total + report.deleted), 1);

    await subscription.cancel();
  });

  test('rejects a row without its configured primary key', () async {
    source.rows = <Map<String, Object?>>[
      <String, Object?>{'name': 'Missing ID'},
    ];
    await expectLater(adapter.pull(), throwsStateError);
  });
}

final class _FakeSource implements DataLocalSupabaseSource {
  final _controller = StreamController<List<Map<String, Object?>>>.broadcast();
  List<Map<String, Object?>> rows = <Map<String, Object?>>[];

  @override
  Future<List<Map<String, Object?>>> fetch() async => rows;

  @override
  Stream<List<Map<String, Object?>>> watch() => _controller.stream;

  void emit(List<Map<String, Object?>> value) => _controller.add(value);

  Future<void> close() => _controller.close();
}

Future<void> _eventually(Future<bool> Function() predicate) async {
  for (var attempt = 0; attempt < 100; attempt++) {
    if (await predicate()) return;
    await Future<void>.delayed(const Duration(milliseconds: 10));
  }
  fail('Condition was not met before timeout.');
}
