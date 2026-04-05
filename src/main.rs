use chrono::{TimeZone, Utc};
use reqwest::Url;
use rusqlite::{params, Connection};
use serde::Deserialize;
use serde_json::Value;
use std::error::Error;
use std::fs;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::time::sleep;

#[derive(Deserialize)]
struct Config {
    database: DatabaseConfig,
    binance: BinanceConfig,
    fetch: FetchConfig,
}

#[derive(Deserialize)]
struct DatabaseConfig {
    db_file: String,
}

#[derive(Deserialize)]
struct BinanceConfig {
    symbol: String,
    interval: String,
    limit: u32,
}

#[derive(Deserialize)]
struct FetchConfig {
    start_year: i32,
    start_month: u32,
    start_day: u32,
}

fn load_config(path: &str) -> Result<Config, Box<dyn Error>> {
    let config_str = fs::read_to_string(path)?;
    let config: Config = toml::from_str(&config_str)?;
    Ok(config)
}

fn symbol_table_name(symbol: &str) -> String {
    symbol.to_lowercase()
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = load_config("config.toml")?;

    let start_time = Utc
        .with_ymd_and_hms(config.fetch.start_year, config.fetch.start_month, config.fetch.start_day, 0, 0, 0)
        .single()
        .expect("invalid start date")
        .timestamp_millis();

    let end_time = SystemTime::now()
        .duration_since(UNIX_EPOCH)?
        .as_millis() as i64;

    let table_name = symbol_table_name(&config.binance.symbol);
    let mut conn = Connection::open(&config.database.db_file)?;
    conn.execute_batch(&format!(
        "CREATE TABLE IF NOT EXISTS {} (
            open_time INTEGER PRIMARY KEY,
            open REAL,
            high REAL,
            low REAL,
            close REAL,
            volume REAL
        );",
        table_name
    ))?;

    let mut current_start = start_time;
    while current_start < end_time {
        let klines: Vec<Vec<Value>> = fetch_klines(current_start, &config).await?;
        if klines.is_empty() {
            break;
        }

        save_batch(&mut conn, &table_name, &klines)?;

        let last_open = klines.last().and_then(|k| k[0].as_i64()).unwrap_or(current_start);
        current_start = last_open + 1;
        println!("Fetched up to: {}", format_timestamp(current_start));
        sleep(Duration::from_millis(500)).await;
    }

    println!("Download complete! Data saved to {}", config.database.db_file);
    Ok(())
}

async fn fetch_klines(start_time: i64, config: &Config) -> Result<Vec<Vec<Value>>, Box<dyn Error>> {
    let mut url = Url::parse("https://api.binance.com/api/v3/klines")?;
    url.query_pairs_mut()
        .append_pair("symbol", &config.binance.symbol)
        .append_pair("interval", &config.binance.interval)
        .append_pair("limit", &config.binance.limit.to_string())
        .append_pair("startTime", &start_time.to_string());

    let response = reqwest::get(url).await?;
    let klines: Vec<Vec<Value>> = response.json().await?;
    Ok(klines)
}

fn save_batch(conn: &mut Connection, table_name: &str, klines: &[Vec<Value>]) -> Result<(), Box<dyn Error>> {
    let tx = conn.transaction()?;
    {
        let sql = format!(
            "INSERT OR IGNORE INTO {} (
                open_time,
                open,
                high,
                low,
                close,
                volume
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6);",
            table_name
        );
        let mut stmt = tx.prepare(&sql)?;

        for kline in klines {
            let open_time = kline[0].as_i64().unwrap_or(0);
            let open = kline[1].as_str().unwrap_or_default().parse::<f64>().unwrap_or(0.0);
            let high = kline[2].as_str().unwrap_or_default().parse::<f64>().unwrap_or(0.0);
            let low = kline[3].as_str().unwrap_or_default().parse::<f64>().unwrap_or(0.0);
            let close = kline[4].as_str().unwrap_or_default().parse::<f64>().unwrap_or(0.0);
            let volume = kline[5].as_str().unwrap_or_default().parse::<f64>().unwrap_or(0.0);

            stmt.execute(params![
                open_time,
                open,
                high,
                low,
                close,
                volume,
            ])?;
        }
    }

    tx.commit()?;
    Ok(())
}

fn format_timestamp(ms: i64) -> String {
    let ts = Utc
        .timestamp_millis_opt(ms)
        .single()
        .expect("invalid timestamp");
    ts.format("%Y.%m.%d").to_string()
}
