## Embedded Reader build

Build this package separately with `--no-default-features`. Use a dedicated
Cargo invocation. Features unify across dependents in a combined graph.
The public reader, owned cache and cancellation token remain available.

```
use pgdatalake_core::{ReaderCache, published_reader::ReadCancellation};
let cache = ReaderCache::new(1024, 0);
let stop = ReadCancellation::default();
```

The following host capabilities must be absent from this build.

```compile_fail
use pgdatalake_core::ffi;
```

```compile_fail
use pgdatalake_core::writer;
```

```compile_fail
use pgdatalake_core::catalog::commit;
```

```compile_fail
use pgdatalake_core::storage::StorageIo;
let put = StorageIo::put_bytes;
```

```compile_fail
use pgdatalake_core::catalog::rest::RestCatalog;
let create = RestCatalog::create_namespace;
```

```compile_fail
use pgdatalake_core::catalog::rest::RestCatalog;
let create = RestCatalog::create_table;
```

```compile_fail
use pgdatalake_core::puffin::encode_deletion_vector;
```
