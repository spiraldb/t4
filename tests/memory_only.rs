use std::sync::Arc;

use bytes::Bytes;
use object_store::ObjectStoreExt;
use object_store::memory::InMemory;
use object_store::path::Path;
use t4::T4Caching;
use t4::policy::{Admit, FixedPlacementPolicy};

const BLOCK: u64 = 1 << 20;

#[test]
fn memory_only_cache_reuses_its_single_block() {
    pollster::block_on(async {
        let store = Arc::new(InMemory::new());
        let path = Path::from("frames");
        let mut data = vec![1; BLOCK as usize];
        data.extend_from_slice(b"tail");
        store.put(&path, data.into()).await.unwrap();

        let cache = T4Caching::builder(store)
            .with_memory_capacity(BLOCK)
            .build()
            .unwrap();
        let file = cache.open(&path).await.unwrap();
        let first = 17..23;
        let last = BLOCK..BLOCK + 4;
        assert_eq!(file.read(first.clone(), None).await.unwrap(), &[1; 6][..]);
        assert_eq!(file.try_read_memory(first.clone()).unwrap(), &[1; 6][..]);

        assert_eq!(file.read(last.clone(), None).await.unwrap(), "tail");
        assert!(file.try_read_memory(first.clone()).is_none());
        assert_eq!(file.try_read_memory(last).unwrap(), "tail");
        assert_eq!(file.read(first, None).await.unwrap(), &[1; 6][..]);
    });
}

#[test]
fn a_disk_admission_without_a_disk_serves_the_read_uncached() {
    pollster::block_on(async {
        let store = Arc::new(InMemory::new());
        let path = Path::from("frames");
        store
            .put(&path, Bytes::from_static(b"data").into())
            .await
            .unwrap();
        let cache = T4Caching::builder(store)
            .with_memory_capacity(BLOCK)
            .with_placement_policy(|sizes| {
                assert_eq!(sizes.disk_chunks(), None);
                FixedPlacementPolicy::new(sizes, Admit::Disk)
            })
            .build()
            .unwrap();
        let file = cache.open(&path).await.unwrap();
        assert_eq!(file.read(0..4, None).await.unwrap(), "data");
        assert!(file.try_read_memory(0..4).is_none());
    });
}
