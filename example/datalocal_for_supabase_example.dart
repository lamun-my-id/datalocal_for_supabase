import 'package:datalocal/datalocal.dart';
import 'package:datalocal_for_supabase/datalocal_for_supabase.dart';
import 'package:supabase_flutter/supabase_flutter.dart';

Future<void> startProductCache() async {
  final database = await DataLocalDatabase.open(
    name: 'my_app',
    storage: DataLocalSharedPreferencesAsyncStorage(),
  );
  final products = database.mapCollection('products');
  final source = DataLocalSupabaseTableSource(
    client: Supabase.instance.client,
    table: 'products',
    primaryKey: 'id',
  );
  final sync = DataLocalSupabaseAdapter(
    localCollection: products,
    source: source,
    primaryKey: 'id',
  );

  await sync.pull();
  sync.watch();
}
