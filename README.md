# fjell-lib-mongodb · Rust

Use a MongoDB collection for conditional writes and point reads. Page through direct children by full parent key and child kind.

[Source release 0.1.0](https://github.com/fjellgrunn/rust-lib-mongodb/tree/b254b20370e0614f7366bd2e2b98f822489117bc) · [Tests](tests) · [Integration checks](docs/playbooks.md)

## Read direct children

Select entries by kind and the entire parent token. Sort by complete identity before applying a page limit. With entry `0` under each of two accounts, a page for account `A` must exclude the entry under `B`.

**Public API** · `MongoStore`

## Install in an application

Use Rust 1.89 or later with Git. Add this line under `[dependencies]` in `Cargo.toml`.

```toml
fjell-lib-mongodb = { git = "https://github.com/fjellgrunn/rust-lib-mongodb", rev = "b254b20370e0614f7366bd2e2b98f822489117bc" }
```

[API reference](https://getfjell.com/lib-mongodb.html?language=rust) · [Diagram](https://getfjell.com/diagrams.html?language=rust#flow-lib-mongodb) · [Dependencies](https://getfjell.com/architecture.html?language=rust#part-lib-mongodb)

## Run the example

This is a v0.1.0 source project. Start in a clean checkout with Rust 1.89+ with Cargo.
Use an isolated local MongoDB server with permission to create and drop test collections in `fjell_test`. CI uses MongoDB 8. The example runs on a disposable collection named with a random suffix. It removes that collection when finished.

```sh
export FJELL_MONGO_URL=mongodb://127.0.0.1:27017
cargo run --locked --example demo
```

The direct-child page returns four field values in key order, 7, 1, 9 and 4. It includes historical records under the selected parent.

<details>
<summary>Sample application · fixture values and source</summary>

The first team’s 2026 season returns shirts 7, 1, 9 and 4 in token order. This page includes historical registrations, including ones that have ended.

```rust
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
```

</details>

## When to use it

Use this collection for primary and contained Items, direct-child pages, insert-only creates and conditional whole-document replacements and removals. The application supplies permissions and lifecycle policy. Calling initialize creates the direct-child index explicitly.

If writes must update multiple records atomically, design the application transaction with the driver. If a point lookup with expiry is sufficient, consider Redis. For aggregates over a frozen export, use a reporting store.

## Document layout

| Field | Purpose |
| --- | --- |
| `_id` | [Store Codec](https://github.com/fjellgrunn/rust-store-codec) address for one scope and typed key |
| `space` | Domain, version and authorized scope |
| `kind` · `owner` · `token` | Indexed coordinate, immediate-parent token and complete typed identity |
| `generation` | Fresh BSON ObjectId for each successful write |
| `item` | Full native document with `key`, `events`, declared scalar fields and independent reference keys |

Use an application-owned collection with simple binary collation, default driver BSON codecs, and ordinary acknowledged writes. The adapter requests primary reads, majority writes and simple read and mutation comparisons. Initialize the compound index once with a migration identity, then remove index management from ordinary runtime work. A child query constrains `space`, `kind` and `owner` and sorts by `token`. Offset pages may shift across concurrent changes. A primary listing uses a null or absent parent. Valid limits are 1–1000 at offsets 0–1,000,000.

`create` inserts. An occupied address raises a duplicate. A different unique constraint error is propagated. `replace` and `remove` compare the full logical snapshot, then match the generation and original BSON in a single conditional mutation. This second check closes the race between the read and the mutation. A body that changed and returned to the expected values **before** that read compares equal. Carry a domain revision when every intervening edit matters.

Use a new collection for this layout. If a collection already has documents, stage a verified import in a separate collection. Use one database connection pool per application lifecycle outside the standalone demo. Keep identifiers and body data out of error reports. Authorize all reads and mutations, including references to other Items. No parent creation, cascade or multi-document transaction is implicit.

## Verify a change

```sh
export FJELL_MONGO_URL=mongodb://127.0.0.1:27017
cargo fmt --check && cargo clippy --locked --all-targets -- -D warnings
cargo test --locked && cargo run --locked --example demo && cargo package --locked --list
```

Use the pinned revisions in this repository. See the [playbooks](docs/playbooks.md)
for failure cases and the [Apache 2.0 license](LICENSE) for terms.
