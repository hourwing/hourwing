use super::{
    api_error, features, json, params, reply, success, App, Incoming, JsonResponse, Request,
    StatusCode, Value, WritePath,
};
use std::fmt::Write;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{SystemTime, UNIX_EPOCH};

pub(super) enum Info {
    Ready,
    Features,
    Build,
    Runtime,
    Flags,
    Config,
    Metrics,
    WalReplay,
    Targets,
    ScrapePools,
    MissingPool,
    Rules,
    Alerts,
    Alertmanagers,
}

impl Info {
    pub(super) fn for_path(path: &str) -> Option<Self> {
        Some(match path {
            "/-/ready" => Self::Ready,
            "/api/v1/features" => Self::Features,
            "/api/v1/status/buildinfo" => Self::Build,
            "/api/v1/status/runtimeinfo" => Self::Runtime,
            "/api/v1/status/flags" => Self::Flags,
            "/api/v1/status/config" => Self::Config,
            "/api/v1/status/self_metrics" => Self::Metrics,
            "/api/v1/status/walreplay" => Self::WalReplay,
            "/api/v1/targets" => Self::Targets,
            "/api/v1/scrape_pools" => Self::ScrapePools,
            "/api/v1/scrape_pools/config" | "/api/v1/targets/relabel_steps" => Self::MissingPool,
            "/api/v1/rules" => Self::Rules,
            "/api/v1/alerts" => Self::Alerts,
            "/api/v1/alertmanagers" => Self::Alertmanagers,
            _ => return None,
        })
    }
}

// These two status fields are RFC 3339 in the Prometheus API. Convert Unix days
// to a Gregorian date using March-based years and 400-year leap cycles.
fn utc(time: SystemTime) -> String {
    let ms = match time.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_millis() as i64,
        Err(e) => -(e.duration().as_nanos().div_ceil(1_000_000) as i64),
    };
    let day = ms.div_euclid(86_400_000) + 719_468;
    let era = day.div_euclid(146_097);
    let day_of_era = day.rem_euclid(146_097);
    let year_of_era =
        (day_of_era - day_of_era / 1460 + day_of_era / 36524 - day_of_era / 146096) / 365;
    let day_of_year = day_of_era - (365 * year_of_era + year_of_era / 4 - year_of_era / 100);
    let march_month = (5 * day_of_year + 2) / 153;
    let day_of_month = day_of_year - (153 * march_month + 2) / 5 + 1;
    let month = march_month + if march_month < 10 { 3 } else { -9 };
    let year = year_of_era + era * 400 + i64::from(month <= 2);
    let within = ms.rem_euclid(86_400_000);
    format!(
        "{year:04}-{month:02}-{day_of_month:02}T{:02}:{:02}:{:02}.{:03}Z",
        within / 3_600_000,
        within / 60_000 % 60,
        within / 1000 % 60,
        within % 1000
    )
}

impl<W: WritePath> App<W> {
    pub(in crate::http) fn metric_values(&self) -> [(&'static str, u64); 20] {
        let s = self.store.stats();
        let c = &self.c;
        [
            ("write_requests_total", c.write_requests.load(Relaxed)),
            ("write_errors_total", c.write_errors.load(Relaxed)),
            ("write_rejected_total", c.write_rejected.load(Relaxed)),
            ("acked_samples_total", c.samples.load(Relaxed)),
            ("series", s.series as u64),
            ("wal_next_lsn", s.next_lsn),
            ("wal_durable_lsn", s.durable_lsn),
            ("wal_groups_total", s.wal_groups),
            ("wal_segments", s.wal_segments as u64),
            ("staged_rows", s.staged_rows as u64),
            ("mem_generations", s.mem_generations as u64),
            ("mem_bytes", s.mem_bytes as u64),
            ("disk_parts", s.disk_parts as u64),
            ("disk_bytes", s.disk_bytes),
            ("disk_samples", s.disk_samples),
            ("catalog_segments", s.catalogs as u64),
            ("checkpoints_total", s.checkpoints),
            ("replay_from_lsn", s.replay_from),
            ("head_allocated_bytes", s.head_bytes as u64),
            ("failed", u64::from(s.failed.is_some())),
        ]
    }

    fn flags(&self) -> Value {
        let mut flags = json!({
            "data-dir":self.store.root().display().to_string(),
            "threads":tokio::runtime::Handle::current().metrics().num_workers().to_string(),
        });
        if let Some(addr) = self.listen_addr {
            flags["listen"] = json!(addr.to_string());
        }
        flags
    }

    pub(super) async fn ui_status(&self, info: Info, req: Request<Incoming>) -> JsonResponse {
        use Info::*;
        let data = match info {
            Ready => {
                return match self.store.stats().failed {
                    Some(reason) => reply(StatusCode::SERVICE_UNAVAILABLE, reason),
                    None => reply(StatusCode::OK, "Hourwing is ready.\n"),
                }
            }
            Features => return features(),
            Build => json!({"product":"Hourwing", "version":env!("CARGO_PKG_VERSION"),
                           "language":"Rust", "os":std::env::consts::OS, "arch":std::env::consts::ARCH}),
            Runtime => json!({"startTime":utc(self.started),"serverTime":utc(SystemTime::now()),
                              "workerThreads":tokio::runtime::Handle::current().metrics().num_workers(),
                              "storageMode":"single-node"}),
            Flags => self.flags(),
            Config => {
                let mut yaml = String::from("hourwing:\n");
                for (key, value) in self.flags().as_object().unwrap() {
                    writeln!(yaml, "  {key}: {value}").unwrap();
                }
                json!({"yaml":yaml})
            }
            Metrics => return self.self_metrics(req).await,
            WalReplay => {
                let (first, last) = self.store.recovered_wal_segments().unwrap_or((0, 0));
                json!({"min":first,"max":last,"current":last})
            }
            // This standalone process receives remote writes and runs no
            // scraper, rule manager or alert dispatcher.
            Targets => json!({"activeTargets":[], "droppedTargets":[], "droppedTargetCounts":{}}),
            ScrapePools => json!({"scrapePools":[]}),
            MissingPool => {
                return api_error(StatusCode::BAD_REQUEST, "bad_data", "no such scrape pool")
            }
            Rules => json!({"groups":[]}),
            Alerts => json!({"alerts":[]}),
            Alertmanagers => json!({"activeAlertmanagers":[], "droppedAlertmanagers":[]}),
        };
        success(data)
    }

    async fn self_metrics(&self, req: Request<Incoming>) -> JsonResponse {
        let Ok(permit) = self.inspection_slots.clone().try_acquire_owned() else {
            return api_error(
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "inspection is busy",
            );
        };
        let form = match params::form(req).await {
            Ok(form) => form,
            Err(error) => return error,
        };
        let values = self.metric_values();
        match tokio::task::spawn_blocking(move || {
            let _permit = permit;
            let filter = match params::first(&form, "metric_name_pattern")
                .map(hourwing_promql::prom_regex)
                .transpose()
            {
                Ok(regex) => regex,
                Err(e) => return api_error(StatusCode::BAD_REQUEST, "bad_data", &e.to_string()),
            };
            let mut families = Vec::new();
            for (suffix, value) in values {
                let counter = suffix.ends_with("_total");
                let field = if counter { "counter" } else { "gauge" };
                for prefix in ["cdb", "hourwing"] {
                    let name = format!("{prefix}_{suffix}");
                    if filter.as_ref().is_none_or(|re| re.is_match(&name)) {
                        families.push(
                            json!({"name":name, "type":if counter { "COUNTER" } else { "GAUGE" },
                                             "metric":[{(field):{"value":value}}]}),
                        );
                    }
                }
            }
            families.sort_unstable_by(|a, b| a["name"].as_str().cmp(&b["name"].as_str()));
            success(json!(families))
        })
        .await
        {
            Ok(response) => response,
            Err(e) => api_error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                &e.to_string(),
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn format_utc_on_leap_day_and_either_side_of_epoch() {
        assert_eq!(utc(UNIX_EPOCH), "1970-01-01T00:00:00.000Z");
        assert_eq!(
            utc(UNIX_EPOCH - Duration::from_micros(1)),
            "1969-12-31T23:59:59.999Z"
        );
        assert_eq!(
            utc(UNIX_EPOCH + Duration::from_millis(951_827_696_789)),
            "2000-02-29T12:34:56.789Z"
        );
    }
}
