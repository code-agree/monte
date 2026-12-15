//! Live-vs-replay packet-by-packet hash equivalence regression tests.
//!
//! Feeds identical market data streams through both the historical replay path
//! and the live NATS wire envelope path (`encode_envelope_payload` ->
//! `parse_market_data_envelope`), asserting bit-for-bit equality of
//! `(timestamp_ns, top-N book hash, signal snapshot hash)` at every `packetEnd`.

use anyhow::{Context, Result};
use crc32fast::Hasher;
use monte_config::StrategyConfig;
use monte_core::{InstrumentId, Side, SignalId, Timestamp};
use monte_engine::{
    BookSnapshot, LevelUpdate, MarketDataEngine, MarketDataPacket, MarketDataUpdate,
    MarketDataUpdatePayload, PublicTradeUpdate,
};
use monte_feed::{BookUpdate, Feed, FeedBookLevel, MultiLevelBookUpdate, TradeUpdate};
use monte_market_data::live_consume::parse_market_data_envelope;
use monte_market_data::live_publish::{
    LiveBookLevel, LiveEnvelopeMeta, LiveMarketDataUpdate, encode_envelope_payload,
    live_updates_from_market_data_updates,
};
use monte_market_data::replay::{HistoricalMarketDataReader, HistoricalReplayRun};
use monte_signals::SignalRegistry;
use std::collections::BTreeMap;
use std::path::PathBuf;

const TOP_N_LEVELS: usize = 10;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct PacketEndDigest {
    timestamp_ns: Timestamp,
    book_top_n_hash: u32,
    signal_snapshot_hash: u32,
}

fn fixture_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("tests/fixtures/market_data")
}

fn build_engine(config: &StrategyConfig) -> Result<MarketDataEngine> {
    Ok(MarketDataEngine::from_signal_configs_and_feeds(
        &config.signals,
        &config.feeds,
        &SignalRegistry::with_builtins(),
    )?)
}

fn canonical_f64_bits(value: f64) -> u64 {
    if value == 0.0 {
        0.0f64.to_bits()
    } else if value.is_nan() {
        f64::NAN.to_bits()
    } else {
        value.to_bits()
    }
}

fn hash_feed_top_n(hasher: &mut Hasher, feed: &Feed, top_n: usize) {
    hasher.update(feed.instrument().as_str().as_bytes());
    hasher.update(&[0]);
    for level in feed.buy_book().levels().iter().take(top_n) {
        hasher.update(&canonical_f64_bits(level.price).to_le_bytes());
        hasher.update(&canonical_f64_bits(level.quantity()).to_le_bytes());
    }
    hasher.update(&[1]);
    for level in feed.sell_book().levels().iter().take(top_n) {
        hasher.update(&canonical_f64_bits(level.price).to_le_bytes());
        hasher.update(&canonical_f64_bits(level.quantity()).to_le_bytes());
    }
}

fn packet_end_digest(
    engine: &MarketDataEngine,
    timestamp_ns: Timestamp,
    instruments: &[InstrumentId],
    signal_ids: &[SignalId],
) -> PacketEndDigest {
    let mut book_hasher = Hasher::new();
    for instrument in instruments {
        let feed = engine
            .feeds
            .get(instrument)
            .expect("configured instrument feed exists");
        hash_feed_top_n(&mut book_hasher, feed, TOP_N_LEVELS);
    }

    let mut signal_hasher = Hasher::new();
    let snapshots = engine.signal_snapshots_for(signal_ids.iter());
    for (id, snapshot) in snapshots {
        signal_hasher.update(id.as_str().as_bytes());
        signal_hasher.update(&[u8::from(snapshot.is_valid)]);
        signal_hasher.update(format!("{:?}", snapshot.value).as_bytes());
    }

    PacketEndDigest {
        timestamp_ns,
        book_top_n_hash: book_hasher.finalize(),
        signal_snapshot_hash: signal_hasher.finalize(),
    }
}

fn step_engine_and_digest(
    engine: &mut MarketDataEngine,
    packet: MarketDataPacket,
    instruments: &[InstrumentId],
    signal_ids: &[SignalId],
) -> PacketEndDigest {
    let timestamp_ns = packet.timestamp();
    let _ = engine.on_packet_signal_notifications(packet);
    let _ = engine.on_before_end_of_packet();
    let digest = packet_end_digest(engine, timestamp_ns, instruments, signal_ids);
    let _ = engine.on_after_packet();
    digest
}

fn split_exchange_and_symbol(instrument: &InstrumentId) -> (&str, &str) {
    instrument
        .as_str()
        .split_once('.')
        .expect("instrument id has EXCHANGE.SYMBOL format")
}

#[test]
fn live_wire_and_replay_produce_identical_packet_end_digests_on_recorded_fixtures() -> Result<()> {
    let init_ns = 1_780_477_200_000_000_000;
    let end_ns = 1_780_480_198_000_000_000;

    let config = StrategyConfig::from_json(
        r#"{
            "actors": [],
            "signals": [
                {
                    "id": "Midpoint:coinbase",
                    "type": "Midpoint",
                    "instrument": "COINBASE.MONUSD"
                },
                {
                    "id": "Microprice:coinbase",
                    "type": "Microprice",
                    "instrument": "COINBASE.MONUSD",
                    "exclude_own_orders": true
                },
                {
                    "id": "PriceForSize:coinbase",
                    "type": "PriceForSize",
                    "instrument": "COINBASE.MONUSD",
                    "target_qty": 1000000
                },
                {
                    "id": "Midpoint:kuru",
                    "type": "Midpoint",
                    "instrument": "KURU1.MONUSDC"
                },
                {
                    "id": "LinearCombination:val",
                    "type": "LinearCombination",
                    "weights": [0.2, 0.8],
                    "signals": ["Midpoint:coinbase", "PriceForSize:coinbase"]
                }
            ],
            "feeds": [
                { "instrument": "COINBASE.MONUSD" },
                { "instrument": "KURU1.MONUSDC" }
            ],
            "pnl_monitor_params": {
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1500,
                "pnl_mark_resume_delay_seconds": 0
            }
        }"#,
    )?;

    let instruments = vec![
        InstrumentId::from("COINBASE.MONUSD"),
        InstrumentId::from("KURU1.MONUSDC"),
    ];
    let signal_ids: Vec<SignalId> = config.signals.iter().filter_map(|s| s.id.clone()).collect();

    let replay = HistoricalReplayRun::new(
        HistoricalMarketDataReader::new(Some(fixture_root()))?,
        instruments.clone(),
        init_ns,
        end_ns,
    )?;
    let replay_packets = replay.load_packets()?;
    assert!(
        !replay_packets.is_empty(),
        "expected recorded fixture packets for equivalence check"
    );

    let mut replay_engine = build_engine(&config)?;
    let mut live_engine = build_engine(&config)?;
    let mut seq_by_instrument: BTreeMap<InstrumentId, i64> = BTreeMap::new();

    for (idx, packet) in replay_packets.into_iter().enumerate() {
        let packet_ts = packet.timestamp();
        let instrument = packet
            .updates()
            .first()
            .expect("non-empty replay packet")
            .header
            .instrument
            .clone();
        let (exchange, symbol) = split_exchange_and_symbol(&instrument);
        let seq = seq_by_instrument.entry(instrument.clone()).or_insert(0);
        let current_seq = *seq;
        *seq += 1;

        let live_updates = live_updates_from_market_data_updates(packet.updates().to_vec());
        let meta = LiveEnvelopeMeta::new(
            exchange,
            symbol,
            current_seq,
            "live-replay-equivalence",
            packet_ts as i64,
            packet_ts as i64,
        );
        let wire_bytes = encode_envelope_payload(&meta, &live_updates, packet_ts)
            .with_context(|| format!("encode live envelope at packet {idx}"))?;
        let parsed = parse_market_data_envelope(&wire_bytes)
            .with_context(|| format!("parse live envelope at packet {idx}"))?
            .expect("data envelope produces parsed output");
        let live_packet = parsed
            .packet
            .expect("non-empty data envelope produces MarketDataPacket");

        let replay_digest =
            step_engine_and_digest(&mut replay_engine, packet, &instruments, &signal_ids);
        let live_digest =
            step_engine_and_digest(&mut live_engine, live_packet, &instruments, &signal_ids);

        assert_eq!(
            live_digest, replay_digest,
            "live vs replay packetEnd digest diverged at packet {idx} (instrument={instrument}, ts={packet_ts})"
        );
    }

    Ok(())
}

#[test]
fn flat_canonical_live_envelopes_match_replay_packet_end_digests() -> Result<()> {
    let config = StrategyConfig::from_json(
        r#"{
            "actors": [],
            "signals": [
                {
                    "id": "Midpoint:btc",
                    "type": "Midpoint",
                    "instrument": "BINANCE.BTCUSDT"
                },
                {
                    "id": "Microprice:btc",
                    "type": "Microprice",
                    "instrument": "BINANCE.BTCUSDT",
                    "exclude_own_orders": true
                }
            ],
            "feeds": [
                { "instrument": "BINANCE.BTCUSDT" }
            ],
            "pnl_monitor_params": {
                "drawdown_reduce": 500,
                "drawdown_shutdown": 1500,
                "pnl_mark_resume_delay_seconds": 0
            }
        }"#,
    )?;

    let instrument = InstrumentId::from("BINANCE.BTCUSDT");
    let instruments = vec![instrument.clone()];
    let signal_ids: Vec<SignalId> = config.signals.iter().filter_map(|s| s.id.clone()).collect();

    let t1 = 1_700_000_001_000_000_000u64;
    let t2 = 1_700_000_002_000_000_000u64;
    let t3 = 1_700_000_003_000_000_000u64;

    // Packet 1: initial snapshot.
    let replay_p1 =
        MarketDataPacket::new(vec![MarketDataUpdate::book_snapshot(BookSnapshot::new(
            t1,
            instrument.clone(),
            vec![
                FeedBookLevel::aggregate(100.0, 5.0),
                FeedBookLevel::aggregate(99.5, 10.0),
            ],
            vec![
                FeedBookLevel::aggregate(100.5, 4.0),
                FeedBookLevel::aggregate(101.0, 8.0),
            ],
        ))]);
    let live_u1 = vec![LiveMarketDataUpdate::BookSnapshot {
        bids: vec![
            LiveBookLevel::new(100.0, 5.0),
            LiveBookLevel::new(99.5, 10.0),
        ],
        asks: vec![
            LiveBookLevel::new(100.5, 4.0),
            LiveBookLevel::new(101.0, 8.0),
        ],
    }];

    // Packet 2: two rows sharing one receive timestamp separated by RowBoundary,
    // matching LiveBatcher's batching of a single socket read.
    let replay_p2 = MarketDataPacket::new(vec![
        MarketDataUpdate::new(
            monte_feed::MarketUpdateHeader::new(
                t2,
                instrument.clone(),
                monte_feed::SourceEventType::Generic(
                    monte_feed::GenericSourceEventType::LevelUpdate,
                ),
            ),
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(
                MultiLevelBookUpdate::new(
                    t2,
                    vec![
                        BookUpdate::new(t2, Side::Buy, 100.0, 0.0, 0.0),
                        BookUpdate::new(t2, Side::Buy, 99.5, 0.0, 12.0),
                    ],
                ),
            )),
        ),
        MarketDataUpdate::new(
            monte_feed::MarketUpdateHeader::new(
                t2,
                instrument.clone(),
                monte_feed::SourceEventType::Generic(
                    monte_feed::GenericSourceEventType::LevelUpdate,
                ),
            ),
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(
                MultiLevelBookUpdate::new(
                    t2,
                    vec![BookUpdate::new(t2, Side::Sell, 100.5, 0.0, 6.0)],
                ),
            )),
        ),
    ]);
    let live_u2 = vec![
        LiveMarketDataUpdate::BookDelta {
            side: Side::Buy.into(),
            price: 100.0,
            qty_after: 0.0,
            qty_before: None,
            level: None,
        },
        LiveMarketDataUpdate::BookDelta {
            side: Side::Buy.into(),
            price: 99.5,
            qty_after: 12.0,
            qty_before: None,
            level: None,
        },
        LiveMarketDataUpdate::RowBoundary,
        LiveMarketDataUpdate::BookDelta {
            side: Side::Sell.into(),
            price: 100.5,
            qty_after: 6.0,
            qty_before: None,
            level: None,
        },
    ];

    // Packet 3: public trade + BBO top-of-book update.
    let replay_p3 = MarketDataPacket::new(vec![
        MarketDataUpdate::public_trade_update(
            instrument.clone(),
            PublicTradeUpdate::TradeUpdate(TradeUpdate::new(t3, Side::Buy, 100.5, 2.0)),
        ),
        MarketDataUpdate::new(
            monte_feed::MarketUpdateHeader::new(
                t3,
                instrument.clone(),
                monte_feed::SourceEventType::Generic(
                    monte_feed::GenericSourceEventType::LevelUpdate,
                ),
            ),
            MarketDataUpdatePayload::Level(LevelUpdate::MultiLevelBookUpdate(
                MultiLevelBookUpdate::new(
                    t3,
                    vec![BookUpdate::new(t3, Side::Sell, 100.5, 0.0, 4.0)],
                ),
            )),
        ),
    ]);
    let live_u3 = vec![
        LiveMarketDataUpdate::Trade {
            side: Side::Buy.into(),
            price: 100.5,
            quantity: 2.0,
            trade_id: None,
        },
        LiveMarketDataUpdate::BookDelta {
            side: Side::Sell.into(),
            price: 100.5,
            qty_after: 4.0,
            qty_before: None,
            level: None,
        },
    ];

    let cases = [
        (t1, replay_p1, live_u1),
        (t2, replay_p2, live_u2),
        (t3, replay_p3, live_u3),
    ];
    let mut replay_engine = build_engine(&config)?;
    let mut live_engine = build_engine(&config)?;

    for (seq, (ts, replay_packet, live_updates)) in cases.into_iter().enumerate() {
        let meta = LiveEnvelopeMeta::new(
            "BINANCE",
            "BTCUSDT",
            seq as i64,
            "flat-canonical-test",
            ts as i64,
            ts as i64,
        );
        let wire_bytes = encode_envelope_payload(&meta, &live_updates, ts)?;
        let live_packet = parse_market_data_envelope(&wire_bytes)?
            .expect("parsed envelope")
            .packet
            .expect("packet");

        let replay_digest =
            step_engine_and_digest(&mut replay_engine, replay_packet, &instruments, &signal_ids);
        let live_digest =
            step_engine_and_digest(&mut live_engine, live_packet, &instruments, &signal_ids);

        assert_eq!(live_digest, replay_digest, "mismatch at seq {seq}");

        let replay_feed = replay_engine.feeds.get(&instrument).expect("replay feed");
        let live_feed = live_engine.feeds.get(&instrument).expect("live feed");
        assert_eq!(
            live_feed.buy_book().levels(),
            replay_feed.buy_book().levels(),
            "buy book levels diverged at seq {seq}"
        );
        assert_eq!(
            live_feed.sell_book().levels(),
            replay_feed.sell_book().levels(),
            "sell book levels diverged at seq {seq}"
        );
    }

    Ok(())
}
