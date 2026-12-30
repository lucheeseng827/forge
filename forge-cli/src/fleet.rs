//! `forge fleet` — what the endpoints say about themselves, and what a run would do with
//! them, before one is started. Read-only: health, model list and queue depth.

use std::collections::BTreeSet;
use std::fmt::Write;

use forge_core::{EngineHint, Worker, WorkerSpec};
use forge_worker::{HttpWorker, Inspection};
use serde::Serialize;

/// `forge fleet --json`, in full.
#[derive(Debug, Serialize)]
pub struct FleetReport {
    /// Endpoints a run could use now, of `total`.
    pub usable: usize,
    pub total: usize,
    /// Requests a run would start with in flight, over the usable endpoints.
    pub window: usize,
    pub workers: Vec<WorkerReport>,
    /// Problems with the fleet as a whole.
    pub warnings: Vec<String>,
}

#[derive(Debug, Serialize)]
pub struct WorkerReport {
    pub worker_id: String,
    pub url: String,
    /// `url` without what two entries for one server may write differently.
    #[serde(skip)]
    server: String,
    pub usable: bool,
    /// Why it is not usable.
    pub problem: Option<String>,
    /// The engine it was declared as.
    pub declared: &'static str,
    /// The engine it says it is; `null` when it does not say.
    pub engine: Option<&'static str>,
    /// `null` when it does not list them.
    pub models: Option<Vec<String>>,
    /// Requests waiting in the engine; `null` when that cannot be read.
    pub queue_depth: Option<u32>,
    /// Requests a run would start with in flight here.
    pub window: usize,
    /// What its entry says of it. `null` where it says nothing.
    pub zone: Option<String>,
    pub reserve: bool,
    pub daily_requests: Option<u64>,
    pub daily_tokens: Option<u64>,
    pub warnings: Vec<String>,
}

impl WorkerReport {
    /// The options of its entry, in words.
    fn options(&self) -> String {
        let a_day = |most: Option<u64>, what| most.map(|n| format!("{n} {what} a day"));
        let options = [
            self.zone.as_ref().map(|z| format!("zone {z}")),
            self.reserve.then(|| "reserve".into()),
            a_day(self.daily_requests, "requests"),
            a_day(self.daily_tokens, "tokens"),
        ];
        let options: Vec<String> = options.into_iter().flatten().collect();
        match options.is_empty() {
            true => String::new(),
            false => format!(" ({})", options.join(", ")),
        }
    }
}

/// Ask every endpoint at once, so that a few dead ones cost one timeout and not several.
pub async fn inspect(workers: Vec<HttpWorker>) -> FleetReport {
    let asked: Vec<_> = workers
        .into_iter()
        .map(|w| {
            tokio::spawn(async move {
                let found = w.inspect().await;
                (w, found)
            })
        })
        .collect();
    let mut found = Vec::with_capacity(asked.len());
    for a in asked {
        found.push(a.await.expect("an inspection does not panic"));
    }
    report(found)
}

fn report(found: Vec<(HttpWorker, Inspection)>) -> FleetReport {
    let workers: Vec<WorkerReport> = found
        .into_iter()
        .map(|(w, i)| describe(w.spec(), w.window(), i))
        .collect();
    let usable = || workers.iter().filter(|w| w.usable);
    FleetReport {
        usable: usable().count(),
        total: workers.len(),
        window: usable().map(|w| w.window).sum(),
        warnings: fleet_warnings(&workers),
        workers,
    }
}

fn describe(spec: &WorkerSpec, window: usize, found: Inspection) -> WorkerReport {
    let declared = spec.engine_hint;
    let mut warnings = Vec::new();
    if found.problem.is_none() {
        // A router passes on what is behind it, and a hosted hint is how a key is sent,
        // so neither is a claim about the engine.
        let claims_an_engine = declared.metrics_path().is_some();
        match found.engine {
            Some(is) if claims_an_engine && is != declared => warnings.push(format!(
                "it is {is}, not {was}, so its queue depth cannot be read: write `{is}:{url}`",
                is = engine_name(is),
                was = engine_name(declared),
                url = spec.shown_url(),
            )),
            _ => {
                if let (Some(path), None) = (declared.metrics_path(), found.queue_depth) {
                    warnings.push(format!(
                        "no queue depth at {path}: it is given work in turn, not by load"
                    ));
                }
            }
        }
        if let Err(why) = &found.models {
            warnings.push(format!("models not known: {why}"));
        }
    }
    WorkerReport {
        worker_id: spec.worker_id.clone(),
        url: spec.shown_url(),
        server: spec.server_url(""),
        usable: found.problem.is_none(),
        problem: found.problem,
        declared: engine_name(declared),
        engine: found.engine.map(engine_name),
        models: found.models.ok(),
        queue_depth: found.queue_depth,
        window,
        zone: spec.zone.clone(),
        reserve: spec.reserve,
        daily_requests: spec.daily_requests,
        daily_tokens: spec.daily_tokens,
        warnings,
    }
}

fn fleet_warnings(workers: &[WorkerReport]) -> Vec<String> {
    let mut out = Vec::new();

    let mut seen: Vec<(&str, &str)> = Vec::new();
    for w in workers {
        match seen.iter().find(|(server, _)| *server == w.server) {
            Some((_, first)) => out.push(format!(
                "{first} and {} are the same endpoint, so it is given --concurrency twice",
                w.worker_id
            )),
            None => seen.push((&w.server, &w.worker_id)),
        }
    }

    // Meant, for a fleet of different models. Not when it is one model under several names:
    // most of the fleet is then given nothing.
    let lists: Vec<(&str, BTreeSet<&str>)> = workers
        .iter()
        .filter(|w| w.usable)
        .filter_map(|w| {
            let models = w.models.as_ref()?;
            Some((
                w.worker_id.as_str(),
                models.iter().map(String::as_str).collect(),
            ))
        })
        .collect();
    if let Some(((_, first), rest)) = lists.split_first() {
        let shared = rest.iter().fold(first.clone(), |all, (_, models)| {
            all.intersection(models).copied().collect()
        });
        if shared.is_empty() {
            let who: Vec<&str> = lists.iter().map(|(id, _)| *id).collect();
            out.push(format!(
                "no model is served by all of {}: each is given only the items that name a \
                 model it lists",
                who.join(", ")
            ));
        }
    }
    out
}

impl FleetReport {
    pub fn all_usable(&self) -> bool {
        self.usable == self.total
    }

    pub fn text(&self) -> String {
        let dash = || "-".to_string();
        let mut rows = vec![["WORKER", "STATE", "ENGINE", "WAITING", "WINDOW", "MODEL"]
            .map(str::to_string)
            .to_vec()];
        for w in &self.workers {
            rows.push(vec![
                w.worker_id.clone(),
                if w.usable { "ok" } else { "UNUSABLE" }.into(),
                match w.engine {
                    Some(says) => says.to_string(),
                    // Taken on trust: it did not say.
                    None => format!("{}?", w.declared),
                },
                w.queue_depth.map_or_else(dash, |n| n.to_string()),
                if w.usable {
                    w.window.to_string()
                } else {
                    dash()
                },
                match w.models.as_deref() {
                    Some([one]) => one.clone(),
                    Some([first, rest @ ..]) => format!("{first} (+{} more)", rest.len()),
                    _ => dash(),
                },
            ]);
        }
        let mut s = String::new();
        for (i, line) in crate::table(&rows, |_| false).iter().enumerate() {
            let _ = writeln!(s, "{line}");
            if let Some(w) = i.checked_sub(1).map(|i| &self.workers[i]) {
                let _ = writeln!(s, "    {}{}", w.url, w.options());
                for note in w.problem.iter().chain(&w.warnings) {
                    let _ = writeln!(s, "    ! {note}");
                }
            }
        }
        let _ = writeln!(s);
        for warning in &self.warnings {
            let _ = writeln!(s, "! {warning}");
        }
        let _ = writeln!(
            s,
            "{} of {} usable. A run would start with up to {} requests in flight.",
            self.usable, self.total, self.window
        );
        s
    }
}

/// The name `--engine` and the `--workers` prefix take for it.
fn engine_name(hint: EngineHint) -> &'static str {
    match hint {
        EngineHint::Vllm => "vllm",
        EngineHint::Sglang => "sglang",
        EngineHint::LlamaCpp => "llamacpp",
        EngineHint::Router => "router",
        EngineHint::OpenAiApi => "openai-api",
        EngineHint::AnthropicApi => "anthropic-api",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EngineArg;

    #[test]
    fn every_engine_name_printed_is_one_the_flag_accepts() {
        for hint in [
            EngineHint::Vllm,
            EngineHint::Sglang,
            EngineHint::LlamaCpp,
            EngineHint::Router,
            EngineHint::OpenAiApi,
            EngineHint::AnthropicApi,
        ] {
            let arg = EngineArg::from_str_name(engine_name(hint)).expect("a known prefix");
            assert_eq!(EngineHint::from(arg), hint);
        }
    }
}
