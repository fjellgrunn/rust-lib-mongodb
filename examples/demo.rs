use fjell_core::{Collection, Store};
use fjell_lib_mongodb::MongoStore;
use fjell_store_codec::StoreCodec;
use fjell_types::loads;
use mongodb::{
    bson::oid::ObjectId,
    options::{ClientOptions, ServerAddress},
    sync::Client,
};
use serde_json::json;
use std::time::Duration;
fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut options = ClientOptions::parse(std::env::var("FJELL_MONGO_URL")?).run()?;
    if !matches!(options.hosts.as_slice(),[ServerAddress::Tcp{host,..}] if matches!(host.as_str(),"127.0.0.1"|"::1"|"localhost"))
    {
        return Err("Use an isolated local MongoDB server".into());
    }
    options.direct_connection = Some(true);
    options.server_selection_timeout = Some(Duration::from_secs(5));
    let codec = StoreCodec::new(
        &serde_json::from_str(include_str!("../fixtures/cup.json"))?,
        "demo",
    )?;
    let rows = codec.snapshot(&loads(include_str!("../fixtures/cup-items.json"))?)?;
    let season = rows
        .iter()
        .find(|r| r.key().kt() == "season")
        .ok_or("missing season")?;
    let db = Client::with_options(options)?
        .database("fjell_test")
        .collection(&format!("demo_{}", ObjectId::new().to_hex()));
    let mut store = MongoStore::new(db.clone(), codec);
    let result = (|| -> fjell_types::Result<()> {
        store.initialize()?;
        for r in &rows {
            store.create(r)?;
        }
        let roster = store.children("registration", Some(season.key()), 50, 0)?;
        let shirts: Vec<_> = roster.iter().map(|r| &r.data()["shirt"]).collect();
        println!("{}", json!({"season":season.key().pk(),"shirts":shirts}));
        Ok(())
    })();
    db.drop().run()?;
    result?;
    Ok(())
}
