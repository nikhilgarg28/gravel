use bytes::Bytes;
use gravel::{DBOptions, GravelError, ShardOptions, ShardedDB, Table, WriteBatch};
use tokio::sync::oneshot;

#[tokio::test]
async fn shard_endpoints_route_validate_and_drain() {
    let dir = tempfile::tempdir().unwrap();
    let mut opts = ShardOptions::new(DBOptions::new(dir.path().into(), 4, 1 << 20, 1), 2);
    opts.shards = 8;
    opts.queue_depth = 1;
    let db = ShardedDB::open(opts).await.unwrap();
    let key = Bytes::from("channel");
    let shard = db.shard_for(&key);
    assert!(db.shard(8).is_err());
    let client = db.shard(shard).unwrap();
    let wrong = db.shard((shard + 2) % 8).unwrap(); // different shard on same owner
    let (tx, rx) = oneshot::channel();
    assert!(matches!(
        wrong.send_get(key.clone(), 1, tx).await,
        Err(GravelError::WrongShard)
    ));
    assert!(rx.await.is_err());
    let absent = key.clone();
    assert!(matches!(
        wrong
            .read_on_owner(async move |r| r.get(&absent, 0).await)
            .await,
        Err(GravelError::WrongShard)
    ));
    let bad = key.clone();
    assert!(matches!(
        wrong
            .read_on_owner(async move |r| r.get_many(&[(bad, 0)]).await)
            .await,
        Err(GravelError::WrongShard)
    ));
    assert!(db.run_stats(shard).await.unwrap().is_empty());
    let mut b = WriteBatch::new();
    b.set(key.clone(), 1, Bytes::from_static(&[2]), None);
    b.set(key.clone(), 2, Bytes::from("result"), None);
    db.update(b).await.unwrap();
    db.flush().await.unwrap();
    let lookup = key.clone();
    let value = client
        .read_on_owner(async move |r| {
            assert_eq!(
                std::thread::current().name().unwrap(),
                format!("gravel-{}", shard % 2)
            );
            let next = r.get(&lookup, 1).await?.unwrap()[0] as u64;
            assert_eq!(r.scan(&lookup, 1, next, None).await?.len(), 2);
            r.get(&lookup, next).await
        })
        .await
        .unwrap();
    assert_eq!(value, Some(Bytes::from("result")));
    let failure = client
        .read_on_owner::<(), _>(async |_| panic!("failed callback"))
        .await;
    assert!(
        failure
            .unwrap_err()
            .to_string()
            .contains("callback panicked")
    );
    let mut replies = Vec::new();
    for i in 0..32 {
        let (tx, rx) = oneshot::channel();
        client.send_get(key.clone(), 2, tx).await.unwrap();
        if i % 2 == 0 {
            replies.push(rx);
        }
    }
    db.close().await.unwrap();
    for rx in replies {
        assert_eq!(rx.await.unwrap().unwrap(), Some(Bytes::from("result")));
    }
}
