use super::*;

fn frame(entries: &[(Bytes, u64, u64, Value)]) -> (Group, Bytes) {
    let mut payload = Vec::new();
    write(&mut payload, entries, 0, true).unwrap();
    let mut out = Vec::from((payload.len() as u32).to_le_bytes());
    out.extend_from_slice(&crc32fast::hash(&payload).to_le_bytes());
    out.extend_from_slice(&payload);
    let g = Group {
        header: GroupHeader {
            l2_offset: 0,
            count_and_layout: entries.len() as u8,
            frame_bytes: out.len().to_le_bytes()[..3].try_into().unwrap(),
        },
        fps: [0; 28],
    };
    (g, out.into())
}

#[test]
fn simple_and_general_lookup_agree_including_tag_collisions() {
    for mixed in [false, true] {
        let mut entries = Vec::new();
        let mut specialized = 0;
        for i in 0..28u8 {
            let len = if mixed { i as usize * 3 } else { 64 };
            let key = Bytes::from(vec![i; 32]);
            entries.push((
                key.clone(),
                0,
                0,
                Value::Data {
                    expiry: None,
                    bytes: Bytes::from(vec![i; len]),
                },
            ));
            let (g, map) = frame(&entries);
            let p = payload(&map, &g).unwrap();
            let n = entries.len();
            let (meta, _) = sections(p, n, 0).unwrap();
            if Simple::parse(meta, n).unwrap().is_some() {
                specialized += 1;
            }
            let lanes = 1 | (1 << (2 * i));
            for (q, ord) in [(&key, 0), (&key, 1), (&Bytes::from_static(b"absent"), 0)] {
                let fast = get(&map, &g, lanes, q, ord).unwrap();
                let slow = lookup(BlockView::open(p, n, 0).unwrap(), &map, lanes, q, ord).unwrap();
                assert_eq!(fast.as_ref().map(value), slow.as_ref().map(value));
            }
        }
        assert!(specialized > 0);
        let (g, map) = frame(&entries);
        let (meta, _) = sections(payload(&map, &g).unwrap(), 28, 0).unwrap();
        assert!(Simple::parse(meta, 28).unwrap().is_some());
        // Both checks must still fire, even when the requested ordinal differs.
        for pos in [14, map.len() - 1] {
            let mut damaged = map.to_vec();
            damaged[pos] ^= 1;
            assert!(get(&damaged.into(), &g, 1 << 54, &entries[27].0, 1).is_err());
        }
    }
}

#[test]
fn simple_lookup_checks_endpoints_and_rejects_trailing_metadata() {
    let mut meta = vec![1, 0, 0, 65, 1, 32];
    meta.resize(6 + 4 * 2, 0);
    meta.extend([65, 32, 73, 1, 96]);
    let simple = Simple::parse(&meta, 2).unwrap().unwrap();
    let map = Bytes::from(vec![0; 191]);
    assert!(simple.lookup(&map, &map, 1, &Bytes::new(), 0).is_err());
    meta.push(0);
    assert!(Simple::parse(&meta, 2).is_err());
    assert!(Simple::parse(&meta[..10], 2).is_err());
}
