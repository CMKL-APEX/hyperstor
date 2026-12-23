use super::*;

fn op(id: &str, work: Work, created_ms: u64) -> Op {
    Op::new(id.into(), work, "t".into(), "who".into(), None, created_ms)
}

fn purge(id: &str, created_ms: u64) -> Op {
    op(
        id,
        Work::Purge {
            volume: u128::MAX - 7,
            epoch: Some(3),
        },
        created_ms,
    )
}

/// Both kinds of rows, each test run on each.
fn each(test: impl Fn(Arc<Ops>)) {
    test(Arc::new(Ops::in_memory()));
    let dir = tempfile::tempdir().unwrap();
    test(Arc::new(Ops::replicated(Arc::new(
        Db::create(dir.path().join("map.redb")).unwrap(),
    ))));
}

fn ids(v: Vec<Op>) -> Vec<String> {
    v.into_iter().map(|o| o.meta.id).collect()
}

/// Operations started in the same second list by their milliseconds, not
/// by their random ids; rows from before I474 by their seconds.
#[test]
fn the_same_second_lists_newest_first() {
    each(|ops| {
        ops.begin(&purge("f0", 1_000_100)).unwrap();
        ops.begin(&op("0f", Work::DeletePool { pool: 1 }, 1_000_900))
            .unwrap();
        let old = decode_flat(
            br#"{"id":"old","work":{"kind":"deletepool","pool":2},"target":"pool 2","state":"done","done":1,"total":1,"message":"","started_unix":999,"finished_unix":999,"created_by":"t"}"#,
        )
        .unwrap();
        ops.begin(&old).unwrap();
        assert_eq!(ids(ops.list().unwrap()), ["0f", "f0", "old"]);
    });
}

#[test]
fn operations_are_kept_listed_and_pruned() {
    each(|ops| {
        let now = glidex_ops::now_ms();
        ops.begin(&purge("a", now - 10_000)).unwrap();
        let mut b = op("b", Work::Flatten { volume: 1 << 100 }, now - 5_000);
        b.finish(State::Done, "", now - 4_000);
        ops.begin(&b).unwrap();
        let mut old = op("old", Work::DeletePool { pool: 3 }, now - 9 * 86_400_000);
        old.finish(State::Done, "", now - 8 * 86_400_000);
        ops.begin(&old).unwrap();
        assert_eq!(ids(ops.list().unwrap()), ["b", "a", "old"], "newest first");
        let u = ops.update("a", |o| {
            o.status.total = 1;
            o.finish(State::Done, "purged", now);
        });
        assert_eq!(u.unwrap().unwrap().status.done, 1);
        assert!(ops.running().unwrap().is_empty());
        assert!(ops.update("none", |_| {}).unwrap().is_none());
        assert_eq!(ops.prune().unwrap(), 1, "finished more than a week ago");
        assert!(ops.get("old").unwrap().is_none());
        // What a row holds survives encoding, every kind.
        for (i, work) in [
            Work::Drain {
                node: 2,
                devices: vec![2000],
                pgs: vec![(1, 4)],
            },
            Work::RemoveDevice {
                device: 3001,
                pgs: vec![(1, 4), (0, 2)],
            },
            Work::Flatten { volume: 1 << 100 },
            Work::DeletePool { pool: 3 },
            Work::Copy {
                volume: 1 << 100,
                epoch: Some(3),
                pool: 2,
                new_id: 7 << 90,
                name: "c".into(),
            },
            Work::Move {
                volume: 1 << 100,
                pool: 2,
            },
            Work::Scrub {
                pool: 1,
                pgs: vec![3],
                deep: true,
                since: 5,
            },
            Work::MoveProject {
                project: 4,
                from: 1,
                to: 2,
            },
        ]
        .into_iter()
        .enumerate()
        {
            let mut c = op(&format!("k{i}"), work, now);
            c.meta.scope = Some(9);
            ops.begin(&c).unwrap();
            assert_eq!(ops.get(&c.meta.id).unwrap().unwrap(), c);
        }
    });
}

/// A cancel is asked through the spec (D5) and ended by the runner; a
/// progress report racing it never undoes it, and the end stands (I472).
#[test]
fn a_cancel_is_never_undone() {
    each(|ops| {
        for round in 0..20u64 {
            let id = format!("r{round}");
            ops.begin(&op(
                &id,
                Work::Move {
                    volume: round.into(),
                    pool: 1,
                },
                glidex_ops::now_ms(),
            ))
            .unwrap();
            let runner = {
                let (ops, id) = (ops.clone(), id.clone());
                std::thread::spawn(move || {
                    for n in 0..50 {
                        ops.update(&id, |o| {
                            if o.running() {
                                o.status.done = n;
                            }
                        })
                        .unwrap();
                    }
                    ops.update(&id, |o| {
                        let now = glidex_ops::now_ms();
                        if o.cancelling() {
                            o.finish(State::Cancelled, "cancelled", now);
                        } else {
                            o.finish(State::Done, "moved", now);
                        }
                    })
                    .unwrap()
                    .unwrap()
                })
            };
            let cancel = {
                let (ops, id) = (ops.clone(), id.clone());
                std::thread::spawn(move || {
                    std::thread::sleep(std::time::Duration::from_micros(200 * round));
                    ops.cancel(&id, "alice").unwrap().unwrap()
                })
            };
            let (ended, asked) = (runner.join().unwrap(), cancel.join().unwrap());
            let last = ops.get(&id).unwrap().unwrap();
            assert_ne!(last.status.state, State::Running, "round {round}");
            assert_eq!(ended.status.state, last.status.state, "round {round}");
            if asked.running() {
                assert_eq!(last.status.state, State::Cancelled, "round {round}");
            }
        }
    });
}

/// Starts at random, several at once, of a few kinds on a few targets,
/// with operations ending between them, against a model: at most one
/// operation runs for each kind of work, a start meeting it answers it,
/// and any other starts a new one (I472).
#[test]
fn a_retried_start_answers_the_running_operation() {
    each(|ops| {
        use std::collections::HashMap;
        let mut seed: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut rand = move |n: u64| {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed % n
        };
        let mut model: HashMap<String, String> = HashMap::new();
        let key = |w: &Work| match w {
            Work::Drain { node, .. } => format!("drain {node}"),
            Work::Scrub {
                pool, pgs, deep, ..
            } => format!("scrub {pool} {pgs:?} {deep}"),
            w => serde_json::to_string(w).unwrap(),
        };
        let mut next = 0;
        for _ in 0..200 {
            if rand(4) == 0 && !model.is_empty() {
                let k = model
                    .keys()
                    .nth(rand(model.len() as u64) as usize)
                    .unwrap()
                    .clone();
                let id = model.remove(&k).unwrap();
                let s = [State::Done, State::Failed, State::Cancelled][rand(3) as usize];
                ops.update(&id, |o| {
                    o.finish(s, "", glidex_ops::now_ms());
                })
                .unwrap()
                .unwrap();
                continue;
            }
            let work = match rand(4) {
                0 => Work::Flatten {
                    volume: rand(3) as u128,
                },
                1 => Work::Drain {
                    node: rand(2) as u32,
                    devices: vec![],
                    pgs: vec![(0, rand(9) as u32)],
                },
                2 => Work::Scrub {
                    pool: rand(2) as u32,
                    pgs: [vec![], vec![3]][rand(2) as usize].clone(),
                    deep: rand(2) == 0,
                    since: rand(1000),
                },
                _ => Work::Purge {
                    volume: rand(2) as u128,
                    epoch: [None, Some(1)][rand(2) as usize],
                },
            };
            let n = 1 + rand(4) as usize;
            let starts: Vec<_> = (0..n)
                .map(|_| {
                    next += 1;
                    let o = op(&format!("s{next}"), work.clone(), glidex_ops::now_ms());
                    let ops = ops.clone();
                    std::thread::spawn(move || ops.begin(&o).unwrap())
                })
                .collect();
            let got: Vec<(Op, bool)> = starts.into_iter().map(|t| t.join().unwrap()).collect();
            let k = key(&work);
            let new: Vec<&Op> = got.iter().filter(|(_, n)| *n).map(|(o, _)| o).collect();
            match model.get(&k) {
                Some(id) => assert!(new.is_empty(), "{k} runs as {id}: none new"),
                None => {
                    assert_eq!(new.len(), 1, "{k}: one new");
                    model.insert(k.clone(), new[0].meta.id.clone());
                }
            }
            for (o, _) in &got {
                assert_eq!(
                    &o.meta.id, &model[&k],
                    "{k}: every caller has the running one"
                );
            }
            assert_eq!(ops.running().unwrap().len(), model.len());
        }
    });
}

/// During a roll (I474): a map service member from before reads every row
/// through its flat fields, and a row it writes back, flat only, is read
/// as an operation again.
#[test]
fn members_from_before_read_every_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = Arc::new(Db::create(dir.path().join("map.redb")).unwrap());
    let ops = Ops::replicated(db.clone());
    let mut d = op(
        "d",
        Work::Drain {
            node: 2,
            devices: vec![2000, 2001],
            pgs: vec![(1, 4)],
        },
        1_700_000_000_123,
    );
    d.meta.scope = Some(5);
    d.status.total = 1;
    ops.begin(&d).unwrap();
    ops.cancel("d", "alice").unwrap();
    let row = || -> Vec<u8> {
        use redb::ReadableTable as _;
        let txn = db.begin_read().unwrap();
        let t = txn
            .open_table(glidex_raftstore::store::definition::<MapSchema>(
                Table::Operations,
            ))
            .unwrap();
        t.get("d").unwrap().unwrap().value().to_vec()
    };
    // What the release before reads: its own row type, unknown fields
    // ignored.
    let flat: Flat = serde_json::from_slice(&row()).unwrap();
    assert_eq!(flat, Flat::of(&ops.get("d").unwrap().unwrap()));
    assert_eq!(
        (flat.state, flat.total, flat.started_unix, flat.tenant),
        (State::Running, 1, 1_700_000_000, Some(5))
    );
    // It ends the operation and writes it back flat: read again, the
    // cancel it didn't know of gone with it.
    let ended = Flat {
        state: State::Done,
        done: 1,
        finished_unix: 1_700_000_100,
        message: "node 2 drained".into(),
        ..flat
    };
    db.write(
        Origin::Leader,
        |tx| -> Result<(), glidex_raftstore::store::StoreError> {
            tx.open_table(glidex_raftstore::store::definition::<MapSchema>(
                Table::Operations,
            ))?
            .insert("d", &serde_json::to_vec(&ended).unwrap())?;
            Ok(())
        },
    )
    .unwrap();
    let back = ops.get("d").unwrap().unwrap();
    assert_eq!(back.status.state, State::Done);
    assert_eq!(
        (back.status.done, back.status.finished_ms),
        (1, 1_700_000_100_000)
    );
    assert_eq!(back.meta.created_ms, 1_700_000_000_123);
    assert!(back.spec.cancel.is_none());
}

/// An undo's rate (D566) is kept in its row, and a row from before it
/// reads as one without; a pool has one undo, whatever its rate.
#[test]
fn an_undo_keeps_its_rate_and_rows_from_before_read() {
    let slow = Work::DedupUndo {
        pool: 1,
        rate_mib: Some(4),
    };
    let row = serde_json::to_string(&slow).unwrap();
    assert!(row.contains("\"rate_mib\":4"), "{row}");
    assert_eq!(serde_json::from_str::<Work>(&row).unwrap(), slow);
    let before: Work = serde_json::from_str(r#"{"kind":"dedupundo","pool":1}"#).unwrap();
    assert_eq!(
        before,
        Work::DedupUndo {
            pool: 1,
            rate_mib: None
        }
    );
    assert!(
        !serde_json::to_string(&before)
            .unwrap()
            .contains("rate_mib")
    );
    assert!(slow.same(&before), "one undo a pool");
    assert!(!slow.same(&Work::DedupUndo {
        pool: 2,
        rate_mib: Some(4)
    }));
}
