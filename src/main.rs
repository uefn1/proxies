use csv::Writer;
use futures::{stream, StreamExt};
use reqwest::Client;
use serde::Serialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs,
    process::Stdio,
    sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    },
    time::{Instant, SystemTime, UNIX_EPOCH},
};
use tokio::{process::Command, sync::Semaphore};

const ALL_URL: &str = "https://raw.githubusercontent.com/uefn1/proxies/main/All.txt";
const SOCK5_URL: &str = "https://raw.githubusercontent.com/uefn1/proxies/main/SOCK5.txt";
const IP_URL: &str = "https://ipapi.co/json/";
const SPEED_URL: &str = "https://speed.cloudflare.com/__down?bytes=1048576";
const CONCURRENCY: usize = 96;

#[derive(Clone, Serialize)]
struct Record {
    proxy: String,
    exit_ip: String,
    country_code: String,
    latency_ms: String,
    download_bytes: String,
    download_ms: String,
    download_mbps: String,
    status: String,
    error: String,
    checked_at_unix: u64,
}

fn curl_proxy(proxy: &str) -> String {
    if let Some(rest) = proxy.strip_prefix("socks5://") {
        format!("socks5h://{rest}")
    } else if let Some(rest) = proxy.strip_prefix("socks4://") {
        format!("socks4a://{rest}")
    } else {
        proxy.to_string()
    }
}

async fn curl(proxy: &str, url: &str, output_file: bool, write_out: bool) -> Result<(String, String), String> {
    let mut cmd = Command::new("curl");
    cmd.arg("--silent")
        .arg("--show-error")
        .arg("--fail")
        .arg("--location")
        .arg("--connect-timeout").arg("8")
        .arg("--max-time").arg(if output_file { "30" } else { "18" })
        .arg("--proxy").arg(curl_proxy(proxy))
        .arg("--user-agent").arg("uefn1-proxy-country-check/1.0");
    if output_file {
        cmd.arg("--output").arg("/dev/null");
    }
    if write_out {
        cmd.arg("--write-out").arg("%{size_download},%{time_total}");
    }
    cmd.arg(url).stdout(Stdio::piped()).stderr(Stdio::piped());
    let output = cmd.output().await.map_err(|e| format!("curl launch: {e}"))?;
    if !output.status.success() {
        let err = String::from_utf8_lossy(&output.stderr).trim().to_string();
        return Err(if err.is_empty() { format!("curl exit {}", output.status) } else { err });
    }
    let stdout = String::from_utf8_lossy(&output.stdout).to_string();
    let metrics = if write_out {
        stdout.lines().last().unwrap_or("").to_string()
    } else {
        String::new()
    };
    let body = if write_out {
        stdout.strip_suffix(&metrics).unwrap_or(&stdout).trim().to_string()
    } else {
        stdout.trim().to_string()
    };
    Ok((body, metrics))
}

async fn check_one(proxy: String, index: usize, total: usize) -> Record {
    let started = Instant::now();
    println!("[{index:>5}/{total}] START {proxy}");
    let checked_at_unix = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs();

    let (body, _) = match curl(&proxy, IP_URL, false, false).await {
        Ok(v) => v,
        Err(e) => {
            println!("[{index:>5}/{total}] IP_FAIL {proxy} | {e}");
            return Record {
                proxy, exit_ip: String::new(), country_code: "ZZ".into(),
                latency_ms: started.elapsed().as_millis().to_string(),
                download_bytes: "0".into(), download_ms: String::new(),
                download_mbps: String::new(), status: "ip_failed".into(),
                error: e, checked_at_unix,
            };
        }
    };

    let json: Value = match serde_json::from_str(&body) {
        Ok(v) => v,
        Err(e) => {
            println!("[{index:>5}/{total}] IP_PARSE_FAIL {proxy} | {e}");
            return Record {
                proxy, exit_ip: String::new(), country_code: "ZZ".into(),
                latency_ms: started.elapsed().as_millis().to_string(),
                download_bytes: "0".into(), download_ms: String::new(),
                download_mbps: String::new(), status: "ip_parse_failed".into(),
                error: e.to_string(), checked_at_unix,
            };
        }
    };

    let ip = json.get("ip").and_then(Value::as_str).unwrap_or("").to_string();
    let country = json.get("country_code").and_then(Value::as_str).unwrap_or("ZZ").to_ascii_uppercase();
    if ip.is_empty() || country.len() != 2 || !country.chars().all(|c| c.is_ascii_alphabetic()) {
        let reason = format!("invalid IP/country response: {}", body.chars().take(180).collect::<String>());
        println!("[{index:>5}/{total}] IP_INVALID {proxy} | {reason}");
        return Record {
            proxy, exit_ip: ip, country_code: "ZZ".into(),
            latency_ms: started.elapsed().as_millis().to_string(),
            download_bytes: "0".into(), download_ms: String::new(),
            download_mbps: String::new(), status: "ip_invalid".into(),
            error: reason, checked_at_unix,
        };
    }
    let latency_ms = started.elapsed().as_millis().to_string();
    println!("[{index:>5}/{total}] IP_OK {proxy} -> {ip} ({country}) | {latency_ms} ms");

    match curl(&proxy, SPEED_URL, true, true).await {
        Ok((_, metrics)) => {
            let mut parts = metrics.split(',');
            let bytes = parts.next().unwrap_or("0").parse::<u64>().unwrap_or(0);
            let seconds = parts.next().unwrap_or("0").parse::<f64>().unwrap_or(0.0);
            let mbps = if seconds > 0.0 { (bytes as f64 * 8.0 / seconds / 1_000_000.0) } else { 0.0 };
            let status = if bytes > 0 && seconds > 0.0 { "ok" } else { "speed_invalid" };
            println!("[{index:>5}/{total}] SPEED {proxy} | {bytes} bytes / {seconds:.3}s = {mbps:.3} Mbps | {status}");
            Record {
                proxy, exit_ip: ip, country_code: country, latency_ms,
                download_bytes: bytes.to_string(), download_ms: format!("{:.2}", seconds * 1000.0),
                download_mbps: format!("{mbps:.3}"), status: status.into(),
                error: String::new(), checked_at_unix,
            }
        }
        Err(e) => {
            println!("[{index:>5}/{total}] SPEED_FAIL {proxy} | {e}");
            Record {
                proxy, exit_ip: ip, country_code: country, latency_ms,
                download_bytes: "0".into(), download_ms: String::new(),
                download_mbps: String::new(), status: "speed_failed".into(),
                error: e, checked_at_unix,
            }
        }
    }
}

async fn process_list(client: &Client, url: &str, label: &str, out_dir: &str) -> Result<(), Box<dyn std::error::Error>> {
    println!("\n========== {label}: download source ==========");
    let response = client.get(url).send().await?.error_for_status()?;
    let source = response.text().await?;
    let mut seen = std::collections::HashSet::new();
    let proxies: Vec<String> = source.lines()
        .map(str::trim)
        .filter(|line| !line.is_empty() && !line.starts_with('#'))
        .filter(|line| line.starts_with("socks4://") || line.starts_with("socks5://"))
        .filter(|line| seen.insert((*line).to_string()))
        .map(str::to_string)
        .collect();
    let total = proxies.len();
    println!("[{label}] unique supported proxies: {total}");
    if total == 0 { println!("[{label}] no proxies found; skipping"); return Ok(()); }

    let progress = Arc::new(AtomicUsize::new(0));
    let semaphore = Arc::new(Semaphore::new(CONCURRENCY));
    let results: Vec<Record> = stream::iter(proxies.into_iter().enumerate().map(|(i, proxy)| {
        let progress = progress.clone();
        let semaphore = semaphore.clone();
        async move {
            let _permit = semaphore.acquire_owned().await.expect("semaphore closed");
            let record = check_one(proxy, i + 1, total).await;
            let done = progress.fetch_add(1, Ordering::Relaxed) + 1;
            if done % 25 == 0 || done == total {
                println!("[{label}] PROGRESS {done}/{total} ({:.1}%)", done as f64 * 100.0 / total as f64);
            }
            record
        }
    })).buffer_unordered(CONCURRENCY).collect().await;

    fs::create_dir_all(out_dir)?;
    let mut groups: BTreeMap<String, Vec<Record>> = BTreeMap::new();
    for record in results {
        groups.entry(record.country_code.clone()).or_default().push(record);
    }

    println!("[{label}] writing {} country folders", groups.len());
    for (country, mut rows) in groups {
        rows.sort_by(|a, b| a.proxy.cmp(&b.proxy));
        let dir = format!("{out_dir}/{country}");
        fs::create_dir_all(&dir)?;
        let txt = rows.iter().map(|r| r.proxy.as_str()).collect::<Vec<_>>().join("\n");
        fs::write(format!("{dir}/proxies.txt"), if txt.is_empty() { txt } else { format!("{txt}\n") })?;

        let mut writer = Writer::from_path(format!("{dir}/data.csv"))?;
        writer.write_record(["proxy", "exit_ip", "country_code", "latency_ms", "download_bytes", "download_ms", "download_mbps", "status", "error", "checked_at_unix"])?;
        for row in &rows { writer.serialize(row)?; }
        writer.flush()?;
        let ok = rows.iter().filter(|r| r.status == "ok").count();
        println!("[{label}] OUTPUT {dir} | total={} successful={} failed={}", rows.len(), ok, rows.len() - ok);
    }
    println!("[{label}] COMPLETE total={total}");
    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("Proxy country + throughput benchmark starting");
    println!("Concurrency: {CONCURRENCY}; speed test: 1 MiB via each proxy");
    let client = Client::builder().timeout(std::time::Duration::from_secs(60)).build()?;
    for (dir, label) in [("proxies/All", "All"), ("proxies/SOCK5", "SOCK5")] {
        if std::path::Path::new(dir).exists() { fs::remove_dir_all(dir)?; }
        fs::create_dir_all(dir)?;
        let url = if label == "All" { ALL_URL } else { SOCK5_URL };
        if let Err(e) = process_list(&client, url, label, dir).await {
            eprintln!("[{label}] FATAL: {e}");
            return Err(e);
        }
    }
    println!("All proxy lists processed successfully.");
    Ok(())
}