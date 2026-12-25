//! Native BSON documents and conditional writes for full portable Items.
#![forbid(unsafe_code)]
use fjell_core::{Collection, Reader, Store};
use fjell_store_codec::{Packet, StoreCodec};
use fjell_types::{Error, Item, Key, Result, check};
use fjell_validation::same_identity;
use mongodb::{
    IndexModel,
    bson::{Bson, Document, doc, oid::ObjectId, to_document},
    error::{ErrorKind, WriteFailure},
    options::{Collation, IndexOptions, ReadPreference, SelectionCriteria, WriteConcern},
    sync::Collection as MongoCollection,
};

fn backend(e: mongodb::error::Error) -> Error {
    Error::Backend("MongoDB", Box::new(e))
}
fn invalid<T>(_: T) -> Error {
    Error::Invalid("invalid MongoDB document")
}
fn simple() -> Collation {
    Collation::builder().locale("simple".to_owned()).build()
}
fn primary() -> SelectionCriteria {
    SelectionCriteria::ReadPreference(ReadPreference::Primary)
}
fn coordinates(p: &Packet) -> Document {
    doc! {"_id":&p.address,"space":&p.space,"kind":&p.kind,"token":&p.token,"owner":&p.owner}
}
fn record(p: &Packet) -> Result<Document> {
    let mut d = coordinates(p);
    d.insert("generation", ObjectId::new());
    d.insert("item", to_document(p.item.data()).map_err(invalid)?);
    Ok(d)
}

// Accept only scalar JSON values and the signed integer representations
// used by the supported drivers. Never interpret arbitrary Extended JSON.
fn plain(b: &Bson, depth: usize) -> bool {
    if depth > 64 {
        return false;
    }
    match b {
        Bson::String(_) | Bson::Boolean(_) | Bson::Null | Bson::Int32(_) | Bson::Int64(_) => true,
        Bson::Array(a) => a.iter().all(|v| plain(v, depth + 1)),
        Bson::Document(d) => d.values().all(|v| plain(v, depth + 1)),
        _ => false,
    }
}

pub struct MongoStore {
    collection: MongoCollection<Document>,
    codec: StoreCodec,
}
impl MongoStore {
    pub fn new(collection: MongoCollection<Document>, codec: StoreCodec) -> Self {
        Self { collection, codec }
    }
    /// Explicit opt-in DDL, only for an approved collection.
    pub fn initialize(&self) -> Result<()> {
        let opts = IndexOptions::builder()
            .name("fjell_children_s1".to_owned())
            .collation(simple())
            .build();
        let index = IndexModel::builder()
            .keys(doc! {"space":1,"kind":1,"owner":1,"token":1})
            .options(opts)
            .build();
        self.collection
            .create_index(index)
            .write_concern(WriteConcern::majority())
            .run()
            .map_err(backend)?;
        Ok(())
    }
    fn lookup(&self, address: &str) -> Result<Option<Document>> {
        self.collection
            .find_one(doc! {"_id":address})
            .collation(simple())
            .selection_criteria(primary())
            .run()
            .map_err(backend)
    }
    fn decode(&self, d: &Document) -> Result<Packet> {
        check(
            d.len() == 7 && d.get_object_id("generation").is_ok(),
            "invalid document shape",
        )?;
        let value = d.get("item").ok_or_else(|| invalid(()))?;
        check(plain(value, 0), "invalid BSON scalar")?;
        let item = Item::new(serde_json::to_value(value).map_err(invalid)?)?;
        let p = self.codec.pack(&item)?;
        check(
            coordinates(&p).iter().all(|(k, v)| d.get(k) == Some(v)),
            "inconsistent document",
        )?;
        Ok(p)
    }
    fn predicate(&self, expected: &Item) -> Result<Document> {
        let p = self.codec.pack(expected)?;
        let mut d = self.lookup(&p.address)?.ok_or(Error::Conflict)?;
        if self.decode(&d)?.body != p.body {
            return Err(Error::Conflict);
        }
        // Compare the generation and the exact original BSON order at mutation time.
        let item = d.remove("item").ok_or_else(|| invalid(()))?;
        d.insert("item", doc! {"$eq":item});
        Ok(d)
    }
}
impl Reader for MongoStore {
    fn get(&mut self, key: &Key) -> Result<Option<Item>> {
        let address = self.codec.address(key)?;
        self.lookup(&address)?
            .map(|d| {
                let p = self.decode(&d)?;
                check(p.address == address, "wrong address")?;
                Ok(p.item)
            })
            .transpose()
    }
}
impl Store for MongoStore {
    fn create(&mut self, item: &Item) -> Result<()> {
        let p = self.codec.pack(item)?;
        match self
            .collection
            .insert_one(record(&p)?)
            .write_concern(WriteConcern::majority())
            .run()
        {
            Ok(_) => Ok(()),
            Err(e) => {
                let duplicate = matches!(e.kind.as_ref(),ErrorKind::Write(WriteFailure::WriteError(w)) if w.code==11000);
                if duplicate && self.lookup(&p.address)?.is_some() {
                    Err(Error::Duplicate)
                } else {
                    Err(backend(e))
                }
            }
        }
    }
    fn replace(&mut self, expected: &Item, replacement: &Item) -> Result<()> {
        same_identity(expected, replacement)?;
        let next = record(&self.codec.pack(replacement)?)?;
        let result = self
            .collection
            .replace_one(self.predicate(expected)?, next)
            .collation(simple())
            .write_concern(WriteConcern::majority())
            .run()
            .map_err(backend)?;
        if result.matched_count == 1 {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }
    fn remove(&mut self, expected: &Item) -> Result<()> {
        let result = self
            .collection
            .delete_one(self.predicate(expected)?)
            .collation(simple())
            .write_concern(WriteConcern::majority())
            .run()
            .map_err(backend)?;
        if result.deleted_count == 1 {
            Ok(())
        } else {
            Err(Error::Conflict)
        }
    }
}
impl Collection for MongoStore {
    fn children(
        &mut self,
        kt: &str,
        parent: Option<&Key>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<Item>> {
        let owner = self.codec.group(kt, parent, limit, offset)?;
        let filter = doc! {"space":self.codec.space(),"kind":kt,"owner":&owner};
        let cursor = self
            .collection
            .find(filter)
            .collation(simple())
            .selection_criteria(primary())
            .sort(doc! {"token":1})
            .skip(offset as u64)
            .limit(limit as i64)
            .run()
            .map_err(backend)?;
        cursor
            .map(|row| {
                let p = self.decode(&row.map_err(backend)?)?;
                check(p.owner == owner && p.kind == kt, "wrong group")?;
                Ok(p.item)
            })
            .collect()
    }
}
