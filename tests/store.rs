use fjell_core::{Collection, Reader, Store, copy_verified};
use fjell_lib_mongodb::MongoStore;
use fjell_store_codec::StoreCodec;
use fjell_types::{Error, Item, loads};
use mongodb::{
    IndexModel,
    bson::{Document, doc, oid::ObjectId},
    options::{ClientOptions, IndexOptions, ServerAddress},
    sync::{Client, Collection as Docs},
};
use serde_json::json;
use std::sync::{Arc, Barrier};
use std::time::Duration;

struct Lab(Docs<Document>);
impl Drop for Lab {
    fn drop(&mut self) {
        self.0.drop().run().expect("lab cleanup");
    }
}
fn lab() -> Lab {
    let mut opts = ClientOptions::parse(
        std::env::var("FJELL_MONGO_URL").expect("local FJELL_MONGO_URL required"),
    )
    .run()
    .unwrap();
    assert!(
        matches!(opts.hosts.as_slice(),[ServerAddress::Tcp{host,..}] if matches!(host.as_str(),"127.0.0.1"|"::1"|"localhost"))
    );
    opts.direct_connection = Some(true);
    opts.server_selection_timeout = Some(Duration::from_secs(5));
    Lab(Client::with_options(opts)
        .unwrap()
        .database("fjell_test")
        .collection(&format!("t_{}", ObjectId::new().to_hex())))
}
fn store(db: &Docs<Document>) -> MongoStore {
    MongoStore::new(db.clone(), codec("trial"))
}
fn rows() -> Vec<Item> {
    loads(include_str!("../fixtures/ledger-items.json")).unwrap()
}
fn codec(s: &str) -> StoreCodec {
    StoreCodec::new(
        &serde_json::from_str(include_str!("../fixtures/ledger.json")).unwrap(),
        s,
    )
    .unwrap()
}
#[test]
fn store_contract() {
    let lab = lab();
    let s = lab.0.clone();
    let mut a = store(&s);
    let mut b = MongoStore::new(s.clone(), codec("TRIAL"));
    let rows = rows();
    let entry = &rows[2];
    let k = entry.key();
    let next = entry.with_field("category", json!("adjustment")).unwrap();
    assert_eq!(a.get(k).unwrap(), None);
    for row in &rows {
        a.create(row).unwrap();
        assert_eq!(a.get(row.key()).unwrap().as_ref(), Some(row));
        assert_eq!(b.get(row.key()).unwrap(), None);
    }
    assert!(matches!(a.create(&next), Err(Error::Duplicate)));
    assert!(copy_verified(&mut a, &mut b, k).unwrap());
    assert!(!copy_verified(&mut a, &mut b, k).unwrap());
    assert!(matches!(a.replace(entry, &rows[3]), Err(Error::Invalid(_))));
    assert!(
        a.replace(entry, &entry.with_field("extra", json!(true)).unwrap())
            .is_err()
    );
    assert_eq!(a.get(k).unwrap().as_ref(), Some(entry));
    a.replace(entry, &next).unwrap();
    assert!(matches!(a.remove(entry), Err(Error::Conflict)));
    assert!(matches!(a.replace(entry, &next), Err(Error::Conflict)));
    assert_eq!(a.get(k).unwrap().as_ref(), Some(&next));
    assert_eq!(b.get(k).unwrap().as_ref(), Some(entry));
    a.remove(&next).unwrap();
    assert_eq!(a.get(k).unwrap(), None);
    assert!(matches!(a.replace(&next, entry), Err(Error::Conflict)));
    assert!(matches!(a.remove(entry), Err(Error::Conflict)));
}

#[test]
fn concurrent_create_and_compare() {
    let lab = lab();
    let s = lab.0.clone();
    let mut previous: Option<Item> = None;
    for phase in 0..2 {
        let barrier = Arc::new(Barrier::new(6));
        let workers: Vec<_> = (0..6)
            .map(|i| {
                let (s, b, p) = (s.clone(), barrier.clone(), previous.clone());
                std::thread::spawn(move || {
                    b.wait();
                    let mut db = store(&s);
                    let next = rows()[2]
                        .with_field("category", json!(format!("{phase}-{i}")))
                        .unwrap();
                    let result = match &p {
                        None => db.create(&next),
                        Some(prev) => db.replace(prev, &next),
                    };
                    match result {
                        Ok(()) => Some(next),
                        Err(Error::Duplicate) if phase == 0 => None,
                        Err(Error::Conflict) if phase == 1 => None,
                        _ => panic!("unexpected write result"),
                    }
                })
            })
            .collect();
        let winners: Vec<_> = workers
            .into_iter()
            .filter_map(|w| w.join().unwrap())
            .collect();
        assert_eq!(winners.len(), 1);
        previous = store(&s).get(rows()[2].key()).unwrap();
        assert_eq!(previous.as_ref(), winners.first());
    }
}

#[test]
fn indexed_direct_children() {
    let lab = lab();
    let mut a = store(&lab.0);
    let mut b = MongoStore::new(lab.0.clone(), codec("TRIAL"));
    a.initialize().unwrap();
    a.initialize().unwrap();
    assert!(
        lab.0
            .list_index_names()
            .run()
            .unwrap()
            .iter()
            .any(|i| i == "fjell_children_s1")
    );
    let rows = rows();
    for item in rows.iter().rev() {
        a.create(item).unwrap();
    }
    b.create(&rows[2]).unwrap();
    let parent = Some(rows[1].key());
    assert_eq!(a.children("account", None, 50, 0).unwrap(), &rows[..1]);
    assert_eq!(a.children("entry", parent, 50, 0).unwrap(), &rows[2..4]);
    assert_eq!(a.children("entry", parent, 1, 1).unwrap(), &rows[3..4]);
    assert!(a.children("entry", parent, 1, 2).unwrap().is_empty());
    assert!(
        a.children(
            "entry",
            Some(&rows[0].key().child("statement", "else").unwrap()),
            50,
            0
        )
        .unwrap()
        .is_empty()
    );
    assert!(a.children("entry", None, 50, 0).is_err());
    assert!(a.children("entry", Some(rows[0].key()), 50, 0).is_err());
    assert!(a.children("entry", parent, 0, 0).is_err());
    assert!(a.children("entry", parent, 1, 1_000_001).is_err());
    assert_eq!(
        lab.0
            .count_documents(doc! {"item.refs.merchant.key.pk":"m-9"})
            .run()
            .unwrap(),
        3
    );
}

#[test]
fn reject_misplaced_or_damaged_records() {
    let lab = lab();
    let mut a = store(&lab.0);
    let rows = rows();
    let entry = &rows[2];
    a.create(entry).unwrap();
    let query = doc! {"_id":codec("trial").address(entry.key()).unwrap()};
    let original = lab.0.find_one(query.clone()).run().unwrap().unwrap();
    for patch in [
        doc! {"space":"wrong"},
        doc! {"owner":"wrong"},
        doc! {"token":"bad"},
        doc! {"kind":"wrong"},
        doc! {"extra":true},
        doc! {"generation":"wrong"},
        doc! {"item":{"amountMinor":1.25}},
        doc! {"item":mongodb::bson::to_document(rows[3].data()).unwrap()},
    ] {
        let mut raw = original.clone();
        raw.extend(patch);
        lab.0.replace_one(query.clone(), &raw).run().unwrap();
        assert!(a.get(entry.key()).is_err());
        assert!(a.remove(entry).is_err());
        assert!(a.replace(entry, entry).is_err());
        assert_eq!(lab.0.find_one(query.clone()).run().unwrap().unwrap(), raw);
    }
    assert!(a.children("entry", Some(rows[1].key()), 50, 0).is_err());
}

#[test]
fn integers_and_unrelated_unique_index() {
    let lab = lab();
    let mut a = store(&lab.0);
    let rows = rows();
    let entry = &rows[2];
    let huge = entry
        .with_field("amountMinor", json!(9007199254740991i64))
        .unwrap();
    let unique = IndexModel::builder()
        .keys(doc! {"item.currency":1})
        .options(IndexOptions::builder().unique(true).build())
        .build();
    lab.0.create_index(unique).run().unwrap();
    a.create(&huge).unwrap();
    assert_eq!(a.get(entry.key()).unwrap().as_ref(), Some(&huge));
    assert_eq!(
        lab.0
            .count_documents(doc! {"item.amountMinor":{"$type":"long"}})
            .run()
            .unwrap(),
        1
    );
    assert!(matches!(a.create(&rows[3]), Err(Error::Backend(_, _))));
    a.replace(&huge, entry).unwrap();
    assert_eq!(a.get(entry.key()).unwrap().as_ref(), Some(entry));
}
