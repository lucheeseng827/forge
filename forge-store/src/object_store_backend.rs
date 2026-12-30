//! object_store-backed result sink (feature `object_store`) — the at-scale backend
//! for S3 / GCS / Azure (and `LocalFileSystem` / `InMemory`).
//!
//! Cloud object stores have **no append**, so the JSONL store's single growing file
//! doesn't translate. Instead each terminal result is its own immutable object —
//! `{prefix}/done/{custom_id}.json` or `{prefix}/dead/{custom_id}.json` — written with
//! a **conditional `PutMode::Create`** (write-if-absent). That makes the write
//! idempotent: a re-run after an expired lease re-PUTs the same key and the store
//! returns `AlreadyExists`, which we treat as a harmless no-op — the same
//! **exactly-once *effect*** the JSONL store gets from its emitted-id set.
//!
//! `emitted_ids()` must stay **O(emitted)** on resume (never list/re-read the whole
//! result prefix, which would be O(all results) at 50M). So every emitted id also
//! drops a tiny marker object under a separate `{prefix}/_manifest/` prefix; resume
//! lists only that prefix to rebuild the set. One small extra PUT per id buys an
//! O(emitted) resume that doesn't touch the bulky result objects.
//!
//! This backend is **off by default** (the `object_store` feature): the cloud SDKs
//! never compile into the lean `forge` musl binary. It implements the same
//! `ResultStore` trait as `JsonlStore`, so the embeddable loop is unchanged.

use std::collections::HashSet;
use std::path::Path;
use std::sync::Arc;

use forge_core::{ForgeError, ItemResult, ResultStore, UsageSplit, UsageTotals};
use futures_util::TryStreamExt;
use object_store::path::Path as ObjPath;
use object_store::{GetOptions, ObjectMeta, ObjectStore, ObjectStoreExt, PutMode, PutOptions};
use tokio::io::{AsyncWriteExt, BufWriter};
use tokio::sync::Mutex;

/// Which terminal sub-prefix a result lands in. A `custom_id` is terminal in exactly
/// one (success xor dead-letter), guarded by the shared emitted set — the same
/// invariant the JSONL store holds across its two files.
#[derive(Clone, Copy)]
enum Kind {
    Done,
    Dead,
}

impl Kind {
    fn dir(self) -> &'static str {
        match self {
            Kind::Done => "done",
            Kind::Dead => "dead",
        }
    }
}

fn se(e: impl std::fmt::Display) -> ForgeError {
    ForgeError::Store(e.to_string())
}

/// An [`ObjectStore`]-backed [`ResultStore`]. Generic over the concrete store, so the
/// same idempotency logic runs over `InMemory` / `LocalFileSystem` / `AmazonS3` /
/// `GoogleCloudStorage` / `MicrosoftAzure` unchanged.
pub struct ObjStore {
    store: Arc<dyn ObjectStore>,
    /// Job root, e.g. `results/{job}`.
    prefix: String,
    inner: Mutex<ObjInner>,
}

#[derive(Default)]
struct ObjInner {
    emitted: HashSet<String>,
    loaded: bool,
}

impl ObjStore {
    /// Build over an already-constructed store, rooted at `results/{job}`.
    pub fn new(store: Arc<dyn ObjectStore>, job: &str) -> Self {
        Self {
            store,
            prefix: format!("results/{job}"),
            inner: Mutex::new(ObjInner::default()),
        }
    }

    /// Parse `s3://bucket/prefix` (or `gs://` / `az://` / `file://` / `memory://`) into
    /// a store + base prefix via [`object_store::parse_url_opts`]; `opts` carries
    /// creds/region (e.g. from the environment). The job root becomes
    /// `{base}/results/{job}`.
    pub fn from_url(
        url: &url::Url,
        opts: impl IntoIterator<Item = (String, String)>,
        job: &str,
    ) -> Result<Self, ForgeError> {
        let (store, base) = object_store::parse_url_opts(url, opts).map_err(se)?;
        let base = base.to_string();
        let prefix = if base.is_empty() {
            format!("results/{job}")
        } else {
            format!("{base}/results/{job}")
        };
        Ok(Self {
            store: Arc::from(store),
            prefix,
            inner: Mutex::new(ObjInner::default()),
        })
    }

    /// Construct rooted at an already-known `{base}/results/{job}` (from run discovery).
    fn at_job(store: Arc<dyn ObjectStore>, base: &str, job: &str) -> Self {
        let prefix = if base.is_empty() {
            format!("results/{job}")
        } else {
            format!("{base}/results/{job}")
        };
        Self {
            store,
            prefix,
            inner: Mutex::new(ObjInner::default()),
        }
    }

    /// Sum captured token usage across every `done/` result object (streaming, one
    /// object at a time — RAM independent of the result count). The object-store analog
    /// of [`crate::sum_usage`] over the local results JSONL: dead-lettered items carry no
    /// usage, so like the JSONL path this counts only successful results.
    pub async fn sum_usage(&self) -> Result<UsageTotals, ForgeError> {
        self.read_usage(|_| {}).await
    }

    /// [`sum_usage`](Self::sum_usage), and the same by model and by worker. The analog of
    /// [`crate::split_usage`]: it keeps a total for every name.
    pub async fn split_usage(&self) -> Result<(UsageTotals, UsageSplit), ForgeError> {
        let mut split = UsageSplit::default();
        let each = |r: &ItemResult| {
            let model = r.response.as_ref().and_then(|r| r.body["model"].as_str());
            split.add(model, Some(&r.worker_id), &r.usage);
        };
        let totals = self.read_usage(each).await?;
        Ok((totals, split))
    }

    /// The read behind both. `each` is given every result.
    async fn read_usage(
        &self,
        mut each: impl FnMut(&ItemResult),
    ) -> Result<UsageTotals, ForgeError> {
        let prefix = ObjPath::from(format!("{}/{}", self.prefix, Kind::Done.dir()));
        let mut stream = self.store.list(Some(&prefix));
        let mut totals = UsageTotals::default();
        while let Some(meta) = stream.try_next().await.map_err(se)? {
            let bytes = self
                .store
                .get_opts(&meta.location, GetOptions::default())
                .await
                .map_err(se)?
                .bytes()
                .await
                .map_err(se)?;
            // A stray non-result object under the prefix is skipped, mirroring the JSONL
            // path's tolerance of a torn line.
            if let Ok(r) = serde_json::from_slice::<ItemResult>(&bytes) {
                totals.add(&r.usage);
                each(&r);
            }
        }
        Ok(totals)
    }

    /// Stream the terminal ids — every `_manifest/` marker, which is dropped for both a
    /// `done` and a `dead` result — to `dest` as `{"custom_id":"…"}` lines (bounded RAM).
    /// `forge verify` then runs its existing exact, bounded-RAM completeness sweep over
    /// that file, so a 50M-id run never materializes the id set. Returns the id count.
    pub async fn dump_emitted_ids(&self, dest: &Path) -> Result<u64, ForgeError> {
        let mut stream = self.store.list(Some(&self.manifest_prefix()));
        let mut w = BufWriter::new(tokio::fs::File::create(dest).await?);
        let mut n = 0u64;
        while let Some(meta) = stream.try_next().await.map_err(se)? {
            if let Some(id) = meta.location.filename() {
                // custom_id is validated `^[a-zA-Z0-9_-]{1,64}$`, so it needs no escaping.
                w.write_all(format!("{{\"custom_id\":\"{id}\"}}\n").as_bytes())
                    .await?;
                n += 1;
            }
        }
        w.flush().await?;
        Ok(n)
    }

    /// The job component of this store's prefix (`…/results/{job}`).
    ///
    /// Needed because the job id is *derived*, not recorded: `run` and `resume` build
    /// it from the checkpoint's file stem so the two agree without an extra field,
    /// while [`objstore_open_run`] discovers it by listing. A caller that opened a run
    /// by discovery and will later write to it under a derived id has to be able to
    /// check the two match, or the second half of the job lands under a prefix of its
    /// own.
    pub fn job(&self) -> &str {
        self.prefix.rsplit('/').next().unwrap_or(&self.prefix)
    }

    /// A paging reader over the terminal results this prefix holds, `done/` then
    /// `dead/` — what `forge rebuild` settles a fresh checkpoint from.
    ///
    /// **Why this lists the result prefixes and not `_manifest/`.** The manifest is
    /// the resume index and is deliberately O(emitted): one empty marker per id. But
    /// a marker is dropped for a success and a dead-letter alike and its key carries
    /// only the id, so the manifest cannot say which of the two a record was. A
    /// rebuild needs exactly that distinction, so it pays for a listing of the two
    /// result prefixes instead. That is a LIST of every result object — one request
    /// per thousand keys, no GETs, no result bodies read — and it is the cheap half
    /// of recovery either way: the expensive half is the GPU time a rebuild saves.
    pub fn terminal_reader(&self) -> ObjTerminalReader {
        ObjTerminalReader {
            store: Arc::clone(&self.store),
            prefix: self.prefix.clone(),
            leg: crate::Leg::Done,
            stream: None,
            skipped: 0,
        }
    }

    fn result_path(&self, custom_id: &str, kind: Kind) -> ObjPath {
        ObjPath::from(format!("{}/{}/{custom_id}.json", self.prefix, kind.dir()))
    }

    fn manifest_marker(&self, custom_id: &str) -> ObjPath {
        ObjPath::from(format!("{}/_manifest/{custom_id}", self.prefix))
    }

    fn manifest_prefix(&self) -> ObjPath {
        ObjPath::from(format!("{}/_manifest", self.prefix))
    }

    /// Load the emitted-id set from the `_manifest/` prefix exactly once. Lists only
    /// that prefix (O(emitted)), never the `done/`/`dead/` result objects.
    async fn ensure_loaded(&self, inner: &mut ObjInner) -> Result<(), ForgeError> {
        if inner.loaded {
            return Ok(());
        }
        let prefix = self.manifest_prefix();
        let mut stream = self.store.list(Some(&prefix));
        while let Some(meta) = stream.try_next().await.map_err(se)? {
            if let Some(name) = meta.location.filename() {
                inner.emitted.insert(name.to_string());
            }
        }
        inner.loaded = true;
        Ok(())
    }

    /// Conditional create. `Ok(true)` = newly written, `Ok(false)` = already existed
    /// (the idempotent no-op).
    async fn put_if_absent(
        &self,
        path: &ObjPath,
        body: object_store::PutPayload,
    ) -> Result<bool, ForgeError> {
        let opts = PutOptions {
            mode: PutMode::Create,
            ..Default::default()
        };
        match self.store.put_opts(path, body, opts).await {
            Ok(_) => Ok(true),
            Err(object_store::Error::AlreadyExists { .. }) => Ok(false),
            Err(e) => Err(se(e)),
        }
    }

    /// Conditional create of a **result** object, repairing an empty one in the way.
    ///
    /// Not [`Self::put_if_absent`], which also writes the manifest markers — and those
    /// are empty on purpose. A *result* object of zero bytes is not a result: it cannot
    /// hold an [`ItemResult`] (a restore that truncated it, a copy that never landed).
    /// A plain conditional create would see it, report `AlreadyExists`, and the real
    /// result would be discarded at the door. So on a conflict this looks once more:
    ///
    /// - a non-empty object is a result already there — the idempotent no-op;
    /// - an object gone by the time of the look no longer protects anything, so the
    ///   create is tried again;
    /// - an empty object is replaced **only in the version that was seen**
    ///   (`PutMode::Update`), never deleted first: a real result written in between —
    ///   a restore finishing, another writer — fails the precondition and is kept. A
    ///   store that cannot update conditionally gets an error naming the object, not a
    ///   blind overwrite;
    /// - a look that errors is inconclusive, and the conflict is accepted, as it was
    ///   before this repair existed.
    ///
    /// Bounded: three rounds, then an error, so a key that keeps changing under it
    /// fails the emit (and the item retries) instead of looping. A normal write costs
    /// exactly one conditional create.
    async fn put_result_if_absent(&self, path: &ObjPath, body: Vec<u8>) -> Result<(), ForgeError> {
        // Serialized once: `PutPayload` clones share the bytes, so the conflict path
        // costs no copy, and a write with no conflict costs nothing extra.
        let body = object_store::PutPayload::from(body);
        for _ in 0..3 {
            if self.put_if_absent(path, body.clone()).await? {
                return Ok(());
            }
            let meta = match self.store.head(path).await {
                Ok(meta) => meta,
                Err(object_store::Error::NotFound { .. }) => continue,
                Err(e) => {
                    tracing::warn!(
                        path = %path,
                        error = %e,
                        "could not inspect an existing result object; keeping it"
                    );
                    return Ok(());
                }
            };
            if meta.size > 0 {
                return Ok(());
            }
            let opts = PutOptions {
                mode: PutMode::Update(object_store::UpdateVersion {
                    e_tag: meta.e_tag,
                    version: meta.version,
                }),
                ..Default::default()
            };
            match self.store.put_opts(path, body.clone(), opts).await {
                Ok(_) => return Ok(()),
                // Changed or gone since the look: decide again from what is there now.
                Err(
                    object_store::Error::Precondition { .. } | object_store::Error::NotFound { .. },
                ) => continue,
                Err(
                    e @ (object_store::Error::NotImplemented { .. }
                    | object_store::Error::NotSupported { .. }),
                ) => {
                    return Err(ForgeError::Store(format!(
                        "an empty object at {path} stands where this result belongs, and \
                         this store cannot replace it conditionally ({e}). Delete that \
                         empty object; the item was not acknowledged and will retry."
                    )));
                }
                Err(e) => return Err(se(e)),
            }
        }
        Err(ForgeError::Store(format!(
            "the result object at {path} kept changing while this result was written; \
             the item was not acknowledged and will retry"
        )))
    }

    /// Is there a real result object for this id under the given leg?
    ///
    /// The manifest marker cannot answer this: it records *that* an id went terminal,
    /// not which leg it landed in, and not that the object survived. An empty object
    /// does not count, for the reason given at [`Self::put_result_if_absent`].
    async fn leg_holds(&self, custom_id: &str, kind: Kind) -> Result<bool, ForgeError> {
        match self.store.head(&self.result_path(custom_id, kind)).await {
            Ok(meta) => Ok(meta.size > 0),
            Err(object_store::Error::NotFound { .. }) => Ok(false),
            Err(e) => Err(se(e)),
        }
    }

    /// [`Self::leg_holds`] for either leg: two HEADs at worst.
    async fn any_leg_holds(&self, custom_id: &str) -> Result<bool, ForgeError> {
        for kind in [Kind::Done, Kind::Dead] {
            if self.leg_holds(custom_id, kind).await? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Shared write path for both terminal kinds: store-the-object, drop the manifest
    /// marker, remember the id.
    async fn emit(&self, r: &ItemResult, kind: Kind) -> Result<(), ForgeError> {
        let mut inner = self.inner.lock().await;
        self.ensure_loaded(&mut inner).await?;
        // A known id short-circuits only once the object is confirmed still present.
        //
        // Trusting the marker alone is how a *lost* result stays lost: `forge rebuild`
        // reads the `done/`/`dead/` prefixes rather than the manifest (the marker is
        // kind-blind), so an id whose result object vanished while its marker survived
        // comes back `pending`, gets re-run at full inference cost, and would then be
        // acked `Done` with nothing written — the discarded-result bug this release
        // exists to kill, in a new disguise.
        //
        // Dropping the check altogether would be wrong in the other direction: it
        // would let a requeued dead id gain a `done/` object beside its surviving
        // `dead/` one, breaking the one-leg-only invariant that
        // `dead_letter_is_terminal_and_blocks_a_later_success` pins down and feeding
        // a rebuild the same id twice. Confirming presence keeps both properties.
        //
        // For a known id a HEAD that errors is not allowed to block the emit: the
        // marker is positive evidence the id went terminal, so it is trusted, as it
        // was before the check existed. Nothing is written either way, so no second
        // leg can appear.
        if inner.emitted.contains(&r.custom_id) {
            match self.any_leg_holds(&r.custom_id).await {
                Ok(true) => return Ok(()), // terminal, object intact — idempotent no-op
                Ok(false) => {}            // the object was lost: write it again below
                Err(e) => {
                    tracing::warn!(
                        custom_id = %r.custom_id,
                        error = %e,
                        "could not check for an existing result object; trusting the \
                         manifest marker"
                    );
                    return Ok(());
                }
            }
        } else {
            // A *missing* marker is not proof of absence. The result object is written
            // first and the marker second, so a failure or crash between the two leaves
            // `dead/<id>.json` with no marker; a fresh store then does not know the id,
            // and a retry's success would land in `done/` beside it. Neither the lease
            // generation nor anything else in the result tells a first dispatch from
            // that retry (`requeue_dead` resets `attempts`), so look every time — but
            // only at the OTHER leg: the conditional create below already guards the
            // leg being written. One HEAD per first write, next to an inference call.
            //
            // Here a HEAD that errors is NOT taken as absence: writing anyway is
            // exactly how the second leg would appear. The emit fails, the item is not
            // acknowledged, and its lease expiry brings it back to try again. A results
            // role therefore needs read access to object metadata (on S3, the HEAD that
            // `s3:GetObject` allows), which `forge cost`/`verify`/`export` need anyway.
            let other = match kind {
                Kind::Done => Kind::Dead,
                Kind::Dead => Kind::Done,
            };
            let held = self.leg_holds(&r.custom_id, other).await.map_err(|e| {
                ForgeError::Store(format!(
                    "checking whether {} already has a result object before writing \
                     one: {e}. The results store must allow reading object metadata \
                     (HEAD); the item was not acknowledged and will be retried.",
                    r.custom_id
                ))
            })?;
            if held {
                // The object survived its marker: repair the index rather than write
                // a second terminal record.
                self.put_if_absent(&self.manifest_marker(&r.custom_id), Default::default())
                    .await?;
                inner.emitted.insert(r.custom_id.clone());
                return Ok(());
            }
        }
        let body = serde_json::to_vec(r)?;
        // Conditional create makes this safe even if two workers race the same id: one
        // writes, the other sees AlreadyExists. The result object is the source of
        // truth; the marker is the resume index.
        self.put_result_if_absent(&self.result_path(&r.custom_id, kind), body)
            .await?;
        self.put_if_absent(&self.manifest_marker(&r.custom_id), Default::default())
            .await?;
        inner.emitted.insert(r.custom_id.clone());
        Ok(())
    }
}

/// A bounded, streaming reader over the terminal results under one job prefix —
/// [`ObjStore::terminal_reader`]'s return.
///
/// Each page is pulled from a listing of `done/` and then `dead/`, so peak memory is
/// one page of ids however many results the run wrote. Result **bodies** are never
/// fetched: an id and which prefix it sits under is all a checkpoint rebuild needs,
/// and one GET per id over 50M results would cost more than the run.
///
/// The consequence, stated here because the rebuild reports it: this backend cannot
/// supply the original attempt count or the dead-letter reason, both of which live
/// inside the result objects. Rebuilt rows keep their own `attempts` and get a
/// stand-in reason. [`JsonlTerminalReader`](crate::JsonlTerminalReader) reads lines
/// it is already streaming, so it does supply both.
pub struct ObjTerminalReader {
    store: Arc<dyn ObjectStore>,
    prefix: String,
    leg: crate::Leg,
    stream: Option<futures_util::stream::BoxStream<'static, object_store::Result<ObjectMeta>>>,
    skipped: u64,
}

impl ObjTerminalReader {
    /// Objects under the result prefixes whose key was not `{custom_id}.json` — a
    /// stray file someone dropped in the bucket, or a directory marker. Skipped, the
    /// way [`ObjStore::sum_usage`] skips them, and counted so a rebuild can say so
    /// instead of quietly treating the prefix as smaller than it is.
    pub fn objects_skipped(&self) -> u64 {
        self.skipped
    }

    fn leg_prefix(&self) -> Option<ObjPath> {
        let dir = match self.leg {
            crate::Leg::Done => Kind::Done.dir(),
            crate::Leg::Dead => Kind::Dead.dir(),
            crate::Leg::End => return None,
        };
        Some(ObjPath::from(format!("{}/{dir}", self.prefix)))
    }

    fn next_leg(&mut self) {
        self.stream = None;
        self.leg = match self.leg {
            crate::Leg::Done => crate::Leg::Dead,
            crate::Leg::Dead | crate::Leg::End => crate::Leg::End,
        };
    }
}

impl forge_core::TerminalReader for ObjTerminalReader {
    async fn next_batch(&mut self, max: usize) -> Result<forge_core::TerminalBatch, ForgeError> {
        let max = max.max(1);
        let mut batch = forge_core::TerminalBatch::default();
        while batch.len() < max {
            let Some(prefix) = self.leg_prefix() else {
                break;
            };
            if self.stream.is_none() {
                self.stream = Some(self.store.list(Some(&prefix)));
            }
            let stream = self.stream.as_mut().expect("set above");
            match stream.try_next().await.map_err(se)? {
                None => self.next_leg(),
                Some(meta) => {
                    // Exactly `{leg}/{custom_id}.json` — one segment under the leg
                    // prefix, which is the only shape `result_path` ever writes.
                    //
                    // `filename()` alone was wrong: `list` recurses, so an object at
                    // `done/archive/a.json` also comes back, and its filename is
                    // `a.json`. Settling that as `a` would mark an item done whose
                    // result object does not exist at the key the store reads, and
                    // `resume` would then skip it forever. A nested object is
                    // somebody else's; count it with the other strays.
                    match meta
                        .location
                        .as_ref()
                        .strip_prefix(prefix.as_ref())
                        .and_then(|rest| rest.strip_prefix('/'))
                        .filter(|rest| !rest.contains('/'))
                        .and_then(|f| f.strip_suffix(".json"))
                        // A zero-byte object cannot hold a result (a truncating
                        // restore, a copy that never landed). Settling it would mark
                        // done an item nothing backs, and resume would skip it. The
                        // size comes with the listing, so this still reads no bodies;
                        // left pending, the item re-runs and `put_result_if_absent`
                        // replaces the empty object.
                        .filter(|_| meta.size > 0)
                    {
                        Some(id) if !id.is_empty() => {
                            let rec = forge_core::TerminalRecord::id_only(id);
                            if self.leg == crate::Leg::Dead {
                                batch.dead.push(rec);
                            } else {
                                batch.done.push(rec);
                            }
                        }
                        _ => self.skipped += 1,
                    }
                }
            }
        }
        Ok(batch)
    }
}

/// Open a JSONL **input** object as a byte stream, positioned at `start_offset`.
///
/// The counterpart to `--out s3://…`, and the half that was missing: results could go
/// to an object store while inputs still had to be a local file, so every user staged
/// tens of GB onto a disk before forge would look at it.
///
/// Returns the reader plus the offset it is **actually** positioned at, which is not
/// always the one asked for. If the recorded offset is past the object's current end —
/// the input was replaced or truncated between runs — this rewinds to 0 rather than
/// serving an empty range, mirroring the local path's guard: silently ingesting
/// nothing is a data-loss footgun, and `enqueue` dedups already-hydrated ids so a full
/// rescan is safe, just slower.
///
/// Streaming, not staging: the object is read as a byte stream, so a 50M-line input is
/// never held in RAM and never needs local disk.
pub async fn open_input_stream(
    url: &str,
    start_offset: u64,
) -> Result<(Box<dyn tokio::io::AsyncBufRead + Unpin + Send>, u64), ForgeError> {
    let parsed =
        url::Url::parse(url).map_err(|e| ForgeError::Config(format!("input url {url:?}: {e}")))?;
    let (store, path) = object_store::parse_url_opts(&parsed, scheme_env_opts(&parsed))
        .map_err(|e| ForgeError::Store(format!("opening input {url:?}: {e}")))?;
    let store: Arc<dyn ObjectStore> = Arc::from(store);

    let meta = store
        .head(&path)
        .await
        .map_err(|e| ForgeError::Store(format!("stat {url:?}: {e}")))?;
    let len = meta.size;

    let start = if start_offset == 0 {
        0
    } else if start_offset <= len {
        tracing::info!(
            start_offset,
            "resuming ingest from checkpoint (object store)"
        );
        start_offset
    } else {
        tracing::warn!(
            start_offset,
            object_len = len,
            "input object is shorter than the checkpoint offset (replaced/truncated); \
             rescanning from the start"
        );
        0
    };

    // Everything already ingested. `start == len` is a perfectly ordinary resume
    // state, but it would ask for the empty range `len..len`, which object stores
    // reject as invalid — so short-circuit to an empty reader rather than turning a
    // completed job's resume into a hard error. (The local-file path gets this for
    // free by seeking to EOF and reading zero bytes.)
    if start >= len {
        return Ok((
            Box::new(tokio::io::BufReader::new(tokio::io::empty())),
            start,
        ));
    }

    let opts = GetOptions {
        range: (start > 0).then(|| (start..len).into()),
        ..Default::default()
    };
    let got = store
        .get_opts(&path, opts)
        .await
        .map_err(|e| ForgeError::Store(format!("reading {url:?}: {e}")))?;

    // object_store yields Bytes chunks; StreamReader turns that into an AsyncRead so
    // the shared line-oriented ingest can drive it unchanged.
    let stream = got
        .into_stream()
        .map_err(|e| std::io::Error::other(e.to_string()));
    let reader = tokio_util::io::StreamReader::new(stream);
    Ok((Box::new(tokio::io::BufReader::new(reader)), start))
}

/// Open an [`ObjStore`] from a `forge run --out` URL — `s3://` / `gs://` / `az://`
/// (cloud) or `file://` / `memory://` (local/in-process). Cloud credentials and region
/// are read from the process environment: the standard `AWS_*` / `GOOGLE_*` / `AZURE_*`
/// variables, matching object_store's own `from_env` conventions. Only those prefixes
/// are forwarded — object_store also accepts bare aliases (`region`, `token`, `bucket`),
/// so passing the whole environment could misread an unrelated variable. Results land
/// under `{url}/results/{job}`.
pub fn objstore_from_out(out: &str, job: &str) -> Result<ObjStore, ForgeError> {
    let url = parse_out_url(out)?;
    ObjStore::from_url(&url, scheme_env_opts(&url), job)
}

/// Cloud config options harvested from the environment. Only the `AWS_*` / `GOOGLE_*` /
/// `AZURE_*` prefixes are forwarded — object_store also accepts bare aliases (`region`,
/// `token`, `bucket`), so passing the whole environment could misread an unrelated var.
fn env_opts() -> Vec<(String, String)> {
    std::env::vars()
        .filter(|(k, _)| {
            let k = k.to_ascii_uppercase();
            k.starts_with("AWS_") || k.starts_with("GOOGLE_") || k.starts_with("AZURE_")
        })
        .collect()
}

/// Cloud env options, but **only** for cloud schemes. The `file://` and `memory://`
/// builders **reject unknown configuration keys**, so forwarding `AWS_*`/`GOOGLE_*`/
/// `AZURE_*` to a local store would make a local run fail whenever cloud creds happen to
/// be exported. Deny-listing the two local schemes (rather than allow-listing cloud ones)
/// keeps any real cloud scheme working.
fn scheme_env_opts(url: &url::Url) -> Vec<(String, String)> {
    match url.scheme() {
        "file" | "memory" => Vec::new(),
        _ => env_opts(),
    }
}

fn parse_out_url(out: &str) -> Result<url::Url, ForgeError> {
    url::Url::parse(out)
        .map_err(|e| ForgeError::Config(format!("invalid object-store URL {out:?}: {e}")))
}

/// Open the **single** run written under `{out}/results/` (the layout `forge run --out
/// <out>` produces), for read-back by `forge cost` / `forge verify`. The caller passes
/// the same `--out` URL; this discovers the one job beneath it. Errors if there are zero
/// runs (nothing written yet) or more than one (an ambiguous shared prefix — point the
/// URL at a single run).
pub async fn objstore_open_run(out: &str) -> Result<ObjStore, ForgeError> {
    let url = parse_out_url(out)?;
    let (store, base) = object_store::parse_url_opts(&url, scheme_env_opts(&url)).map_err(se)?;
    let store: Arc<dyn ObjectStore> = Arc::from(store);
    let base = base.to_string();
    let results_prefix = if base.is_empty() {
        "results".to_string()
    } else {
        format!("{base}/results")
    };
    let listed = store
        .list_with_delimiter(Some(&ObjPath::from(results_prefix.clone())))
        .await
        .map_err(se)?;
    let jobs: Vec<String> = listed
        .common_prefixes
        .iter()
        .filter_map(|p| p.filename().map(str::to_string))
        .collect();
    match jobs.as_slice() {
        [job] => Ok(ObjStore::at_job(store, &base, job)),
        [] => Err(ForgeError::Config(format!(
            "no forge results found under {out} (expected {results_prefix}/<job>/)"
        ))),
        many => Err(ForgeError::Config(format!(
            "multiple runs under {out}: {many:?}; point --results at a single run"
        ))),
    }
}

impl ResultStore for ObjStore {
    async fn put(&self, result: &ItemResult) -> Result<(), ForgeError> {
        self.emit(result, Kind::Done).await
    }

    async fn dead_letter(&self, result: &ItemResult) -> Result<(), ForgeError> {
        self.emit(result, Kind::Dead).await
    }

    async fn emitted_ids(&self) -> Result<HashSet<String>, ForgeError> {
        let mut inner = self.inner.lock().await;
        self.ensure_loaded(&mut inner).await?;
        Ok(inner.emitted.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_core::{ItemResponse, TokenUsage};
    use object_store::memory::InMemory;

    fn ok_result(id: &str) -> ItemResult {
        ItemResult {
            custom_id: id.into(),
            response: Some(ItemResponse {
                status_code: 200,
                request_id: None,
                body: serde_json::json!({"choices": [{"message": {"content": "ok"}}]}),
            }),
            error: None,
            usage: TokenUsage {
                prompt_tokens: 3,
                completion_tokens: 4,
                total_tokens: 7,
                ..Default::default()
            },
            worker_id: "gpu1".into(),
            zone: None,
            latency_ms: 5,
            attempt: 1,
            completed_at: 0,
        }
    }

    fn dead_result(id: &str) -> ItemResult {
        let mut r = ok_result(id);
        r.response = None;
        r.error = Some(forge_core::ItemError {
            code: "worker_error".into(),
            message: "boom".into(),
        });
        r
    }

    async fn count_prefix(store: &Arc<dyn ObjectStore>, prefix: &str) -> usize {
        let p = ObjPath::from(prefix.to_string());
        let mut stream = store.list(Some(&p));
        let mut n = 0;
        while stream.try_next().await.unwrap().is_some() {
            n += 1;
        }
        n
    }

    #[tokio::test]
    async fn put_is_idempotent_and_dedups() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job1");

        s.put(&ok_result("a")).await.unwrap();
        s.put(&ok_result("a")).await.unwrap(); // duplicate — no-op
        s.put(&ok_result("b")).await.unwrap();

        let emitted = s.emitted_ids().await.unwrap();
        assert_eq!(emitted.len(), 2);
        assert!(emitted.contains("a") && emitted.contains("b"));
        // Exactly one object for `a` under done/ (conditional-create dedup).
        assert_eq!(count_prefix(&backing, "results/job1/done").await, 2);
    }

    #[tokio::test]
    async fn resume_reads_manifest_not_the_result_objects() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        // Emit 3 ids through the store (3 manifest markers), then write 1000 stray
        // result objects directly — emitted_ids must reflect the 3, not the 1000.
        {
            let s = ObjStore::new(Arc::clone(&backing), "job2");
            for id in ["x", "y", "z"] {
                s.put(&ok_result(id)).await.unwrap();
            }
        }
        for i in 0..1000 {
            let p = ObjPath::from(format!("results/job2/done/stray{i:04}.json"));
            backing
                .put_opts(&p, Vec::new().into(), PutOptions::default())
                .await
                .unwrap();
        }

        // A fresh store over the same backing rebuilds the emitted set from the
        // manifest only.
        let s2 = ObjStore::new(Arc::clone(&backing), "job2");
        let emitted = s2.emitted_ids().await.unwrap();
        assert_eq!(
            emitted.len(),
            3,
            "O(emitted) from the manifest, not O(objects)"
        );
        assert!(emitted.contains("x") && emitted.contains("y") && emitted.contains("z"));
    }

    #[tokio::test]
    async fn dead_letter_is_terminal_and_blocks_a_later_success() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job3");

        s.dead_letter(&dead_result("p")).await.unwrap();
        s.put(&ok_result("p")).await.unwrap(); // already terminal — no-op

        assert_eq!(count_prefix(&backing, "results/job3/dead").await, 1);
        assert_eq!(count_prefix(&backing, "results/job3/done").await, 0);
        assert_eq!(s.emitted_ids().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn concurrent_writes_of_same_id_emit_once() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = Arc::new(ObjStore::new(Arc::clone(&backing), "job4"));
        let (s1, s2) = (Arc::clone(&s), Arc::clone(&s));
        let r1 = tokio::spawn(async move { s1.put(&ok_result("dup")).await });
        let r2 = tokio::spawn(async move { s2.put(&ok_result("dup")).await });
        r1.await.unwrap().unwrap();
        r2.await.unwrap().unwrap();

        assert_eq!(count_prefix(&backing, "results/job4/done").await, 1);
        assert_eq!(s.emitted_ids().await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn local_filesystem_parity() {
        use object_store::local::LocalFileSystem;
        let dir = std::env::temp_dir().join(format!("forge-objstore-{}-fs", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let backing: Arc<dyn ObjectStore> =
            Arc::new(LocalFileSystem::new_with_prefix(&dir).unwrap());

        {
            let s = ObjStore::new(Arc::clone(&backing), "j");
            s.put(&ok_result("a")).await.unwrap();
            s.put(&ok_result("a")).await.unwrap();
            s.dead_letter(&dead_result("b")).await.unwrap();
        }
        let s2 = ObjStore::new(Arc::clone(&backing), "j");
        let emitted = s2.emitted_ids().await.unwrap();
        assert_eq!(emitted.len(), 2);
        assert!(emitted.contains("a") && emitted.contains("b"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test]
    async fn objstore_from_out_opens_and_writes() {
        // memory:// needs no creds/network; the helper parses the URL and returns a
        // working store rooted at results/{job}.
        let s = objstore_from_out("memory:///", "jobx").unwrap();
        s.put(&ok_result("a")).await.unwrap();
        s.put(&ok_result("a")).await.unwrap(); // idempotent
        assert_eq!(s.emitted_ids().await.unwrap().len(), 1);
        assert!(objstore_from_out("not a url", "j").is_err());
    }

    #[tokio::test]
    async fn sum_usage_counts_done_and_dump_lists_all_terminal_ids() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "jobc");
        s.put(&ok_result("a")).await.unwrap(); // usage 7
        s.put(&ok_result("b")).await.unwrap(); // usage 7
        s.dead_letter(&dead_result("c")).await.unwrap(); // terminal, but not a `done`

        // cost: only the two successful results count (dead-letters carry no usage).
        assert_eq!(s.sum_usage().await.unwrap().total_tokens(), 14);

        // verify: the manifest has a marker for every terminal id (done AND dead).
        let dest = std::env::temp_dir().join(format!("forge-dump-{}.jsonl", std::process::id()));
        let _ = std::fs::remove_file(&dest);
        assert_eq!(s.dump_emitted_ids(&dest).await.unwrap(), 3);
        let dumped = std::fs::read_to_string(&dest).unwrap();
        assert_eq!(dumped.lines().count(), 3);
        assert!(dumped.contains("\"custom_id\":\"c\"")); // the dead id is terminal too
        let _ = std::fs::remove_file(&dest);
    }

    #[tokio::test]
    async fn open_run_discovers_the_single_job() {
        let dir = std::env::temp_dir().join(format!("forge-openrun-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let url = format!("file://{}", dir.display());

        // Write a run the way `forge run --out <url>` does.
        {
            let s = objstore_from_out(&url, "myjob").unwrap();
            s.put(&ok_result("a")).await.unwrap();
            s.put(&ok_result("b")).await.unwrap();
            s.dead_letter(&dead_result("c")).await.unwrap();
        }

        // cost / verify pass the same URL; discovery finds the one job under results/.
        let run = objstore_open_run(&url).await.unwrap();
        assert_eq!(run.sum_usage().await.unwrap().total_tokens(), 14);
        let dest = dir.join("ids.jsonl");
        assert_eq!(run.dump_emitted_ids(&dest).await.unwrap(), 3);

        // A URL with no run under it is a clear error, not a silent empty result.
        let empty =
            std::env::temp_dir().join(format!("forge-openrun-empty-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        assert!(objstore_open_run(&format!("file://{}", empty.display()))
            .await
            .is_err());

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&empty);
    }

    #[test]
    fn from_url_parses_each_scheme() {
        // Non-network schemes resolve to a store + prefix without any I/O.
        let mem = url::Url::parse("memory:///").unwrap();
        let s = ObjStore::from_url(&mem, std::iter::empty::<(String, String)>(), "j").unwrap();
        assert_eq!(s.prefix, "results/j");

        let file = url::Url::parse("file:///tmp/forge-out").unwrap();
        let s = ObjStore::from_url(&file, std::iter::empty::<(String, String)>(), "j").unwrap();
        assert!(s.prefix.ends_with("results/j"));
    }
    /// A temp dir + a JSONL file in it, addressed as a `file://` URL. LocalFileSystem
    /// is a real object store, so this exercises the actual code path (head, ranged
    /// get, stream adapter) with no cloud credentials.
    fn input_fixture(name: &str, body: &str) -> (std::path::PathBuf, String) {
        let d = std::env::temp_dir().join(format!("forge-objin-{}-{name}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        let f = d.join("in.jsonl");
        std::fs::write(&f, body).unwrap();
        let url = format!("file://{}", f.display());
        (d, url)
    }

    async fn read_all(url: &str, offset: u64) -> (String, u64) {
        use tokio::io::AsyncReadExt;
        let (mut r, start) = open_input_stream(url, offset).await.unwrap();
        let mut out = String::new();
        r.read_to_string(&mut out).await.unwrap();
        (out, start)
    }

    #[tokio::test]
    async fn reads_a_whole_object_from_offset_zero() {
        let (d, url) = input_fixture("whole", "line-a\nline-b\nline-c\n");
        let (body, start) = read_all(&url, 0).await;
        assert_eq!(start, 0);
        assert_eq!(body, "line-a\nline-b\nline-c\n");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn a_nonzero_offset_issues_a_ranged_read() {
        // The resume path: start mid-object and get only the tail. Byte 7 is the start
        // of "line-b", which is what a Shard offset would point at.
        let (d, url) = input_fixture("ranged", "line-a\nline-b\nline-c\n");
        let (body, start) = read_all(&url, 7).await;
        assert_eq!(start, 7);
        assert_eq!(body, "line-b\nline-c\n");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn an_offset_past_the_end_rewinds_instead_of_reading_nothing() {
        // The truncated/replaced-input footgun. Serving an empty range here would
        // silently ingest nothing and look like a successful no-op run, which is the
        // exact failure the local path already guards against.
        let (d, url) = input_fixture("truncated", "short\n");
        let (body, start) = read_all(&url, 9_999).await;
        assert_eq!(start, 0, "must rewind, not serve an empty range");
        assert_eq!(body, "short\n");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn an_offset_exactly_at_the_end_is_a_clean_empty_tail() {
        // Boundary: everything was already ingested. Legitimately nothing left to read,
        // and it must NOT be mistaken for the truncation case and rescanned.
        let (d, url) = input_fixture("exact", "abcdef\n");
        let (body, start) = read_all(&url, 7).await;
        assert_eq!(start, 7, "an exact-EOF offset is valid, not a rewind");
        assert_eq!(body, "");
        let _ = std::fs::remove_dir_all(&d);
    }

    #[tokio::test]
    async fn a_bad_url_is_a_config_error_not_a_panic() {
        assert!(matches!(
            open_input_stream("not a url", 0).await,
            Err(ForgeError::Config(_))
        ));
    }

    /// The rebuild seam over object storage: `done/` and `dead/` come back as two
    /// legs. The manifest cannot do this — it drops the same marker for both — so
    /// this reader lists the result prefixes instead.
    #[tokio::test]
    async fn the_terminal_reader_separates_done_from_dead() {
        use forge_core::TerminalReader as _;
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job-rebuild");
        for id in ["a", "b", "c"] {
            s.put(&ok_result(id)).await.unwrap();
        }
        for id in ["d", "e"] {
            s.dead_letter(&dead_result(id)).await.unwrap();
        }

        let mut r = s.terminal_reader();
        // A page size smaller than either leg, so the done→dead boundary is crossed
        // mid-drain: a short page must not be read as end-of-stream.
        let (mut done, mut dead) = (Vec::new(), Vec::new());
        loop {
            let b = r.next_batch(2).await.unwrap();
            if b.is_empty() {
                break;
            }
            assert!(b.len() <= 2);
            done.extend(b.done.into_iter().map(|x| x.custom_id));
            dead.extend(b.dead.into_iter().map(|x| x.custom_id));
        }
        done.sort();
        dead.sort();
        assert_eq!(done, vec!["a", "b", "c"]);
        assert_eq!(dead, vec!["d", "e"]);
        assert_eq!(r.objects_skipped(), 0);
    }

    /// A listing gives the id and nothing else: no result body is fetched, so neither
    /// the attempt count nor the dead reason can come back. Stated by test because the
    /// queue's `settle` relies on it — a `None` there means "keep what the row has"
    /// rather than "the work cost zero attempts".
    #[tokio::test]
    async fn the_terminal_reader_fetches_no_result_bodies() {
        use forge_core::TerminalReader as _;
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job-listing");
        s.dead_letter(&dead_result("d")).await.unwrap();

        let mut r = s.terminal_reader();
        let b = r.next_batch(8).await.unwrap();
        assert_eq!(b.dead.len(), 1);
        assert_eq!(b.dead[0].attempts, None);
        assert_eq!(b.dead[0].last_error, None);
    }

    /// Something else's object under the result prefix is skipped and counted, the
    /// way `sum_usage` skips it — not taken for a `custom_id`.
    #[tokio::test]
    async fn a_stray_object_under_the_result_prefix_is_skipped_and_counted() {
        use forge_core::TerminalReader as _;
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job-stray");
        s.put(&ok_result("a")).await.unwrap();
        backing
            .put(
                &ObjPath::from("results/job-stray/done/_SUCCESS".to_string()),
                Vec::new().into(),
            )
            .await
            .unwrap();

        let mut r = s.terminal_reader();
        let b = r.next_batch(8).await.unwrap();
        assert_eq!(b.done.len(), 1);
        assert_eq!(b.done[0].custom_id, "a");
        assert!(r.next_batch(8).await.unwrap().is_empty());
        assert_eq!(r.objects_skipped(), 1);
    }

    /// A prefix with nothing under it yields an empty first page rather than hanging
    /// or erroring — the "results were lost too" case.
    #[tokio::test]
    async fn an_empty_prefix_reads_as_an_empty_store() {
        use forge_core::TerminalReader as _;
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(backing, "job-empty");
        let mut r = s.terminal_reader();
        assert!(r.next_batch(8).await.unwrap().is_empty());
    }

    /// `list` recurses, so an object nested deeper under the leg prefix comes back too
    /// — and `filename()` alone would reduce `done/archive/a.json` to `a.json`.
    ///
    /// Settling that as `a` is the dangerous outcome, not a cosmetic one: it marks an
    /// item done whose result object does not exist at the key the store reads, so
    /// `resume` skips it and the item is silently never produced.
    #[tokio::test]
    async fn an_object_nested_under_the_leg_prefix_is_not_mistaken_for_a_result() {
        use forge_core::TerminalReader as _;
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job-nested");
        s.put(&ok_result("real")).await.unwrap();
        for key in [
            "results/job-nested/done/archive/ghost.json",
            "results/job-nested/dead/old/run-1/ghost2.json",
        ] {
            // A real, non-empty result body: an empty fixture would be rejected by the
            // size filter whatever the nesting guard did, and prove nothing about it.
            let body = serde_json::to_vec(&ok_result("ghost")).unwrap();
            backing
                .put(&ObjPath::from(key.to_string()), body.into())
                .await
                .unwrap();
        }

        let mut r = s.terminal_reader();
        let mut done = Vec::new();
        loop {
            let b = r.next_batch(8).await.unwrap();
            if b.is_empty() {
                break;
            }
            done.extend(b.done.into_iter().map(|x| x.custom_id));
            assert!(
                b.dead.is_empty(),
                "nothing nested may settle as a dead-letter"
            );
        }
        assert_eq!(done, ["real"], "only the direct child is a result");
        assert_eq!(
            r.objects_skipped(),
            2,
            "both nested objects counted as strays"
        );
    }

    /// The result object is gone but its manifest marker survived — a partial loss the
    /// two-object write makes possible (a lifecycle rule, a half-finished delete).
    ///
    /// `rebuild` reads the result prefixes, not the kind-blind manifest, so it leaves
    /// this id `pending` and `resume` re-runs it. Before this, `emit` then saw the id in
    /// the marker-loaded set and returned success **without writing**: the item was
    /// acked `Done`, the inference was paid for, and the result stayed lost for good.
    #[tokio::test]
    async fn a_result_whose_object_was_lost_is_written_again() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job-lost");
        s.put(&ok_result("gone")).await.unwrap();
        assert_eq!(count_prefix(&backing, "results/job-lost/done").await, 1);

        // Lose the result object; the marker stays.
        backing
            .delete(&ObjPath::from(
                "results/job-lost/done/gone.json".to_string(),
            ))
            .await
            .unwrap();
        assert_eq!(count_prefix(&backing, "results/job-lost/done").await, 0);
        assert_eq!(
            count_prefix(&backing, "results/job-lost/_manifest").await,
            1
        );

        // A fresh store, as a resuming coordinator would open it: the emitted set comes
        // back from the marker alone.
        let s2 = ObjStore::new(Arc::clone(&backing), "job-lost");
        assert!(s2.emitted_ids().await.unwrap().contains("gone"));
        s2.put(&ok_result("gone")).await.unwrap();

        assert_eq!(
            count_prefix(&backing, "results/job-lost/done").await,
            1,
            "the re-run's result must be written, not discarded at the door"
        );
    }

    /// The result object is written first and its marker second, so a failure between
    /// the two leaves `dead/<id>.json` with no marker. A fresh store does not know the
    /// id; without a look, the retry's success would land in `done/` beside the dead
    /// letter — two terminal records for one id, and rebuild, reading `done/` first,
    /// would keep the success over the dead-letter that came before it.
    #[tokio::test]
    async fn a_terminal_object_whose_marker_was_lost_still_blocks_a_retry() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job-nomarker");
        s.dead_letter(&dead_result("r7")).await.unwrap();
        backing
            .delete(&ObjPath::from(
                "results/job-nomarker/_manifest/r7".to_string(),
            ))
            .await
            .unwrap();

        // A fresh coordinator: the id is unknown to it.
        let s2 = ObjStore::new(Arc::clone(&backing), "job-nomarker");
        assert!(!s2.emitted_ids().await.unwrap().contains("r7"));
        // `attempt` stays 1: `requeue_dead` resets the count, so a re-dispatch can
        // look exactly like a first lease, and the check must not depend on it.
        let retry = ok_result("r7");
        assert_eq!(retry.attempt, 1);
        s2.put(&retry).await.unwrap();

        assert_eq!(
            count_prefix(&backing, "results/job-nomarker/done").await,
            0,
            "the surviving dead-letter stays the only terminal record"
        );
        assert_eq!(count_prefix(&backing, "results/job-nomarker/dead").await, 1);
        assert_eq!(
            count_prefix(&backing, "results/job-nomarker/_manifest").await,
            1,
            "and the lost marker is repaired"
        );
    }

    /// A zero-byte result object holds no result. Rebuild must not settle it, and the
    /// re-run that follows must be able to replace it — a plain conditional create
    /// would see the empty object, report it as already written, and drop the result.
    #[tokio::test]
    async fn a_zero_byte_result_object_is_neither_settled_nor_kept() {
        use forge_core::TerminalReader as _;
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let empty = ObjPath::from("results/job-empty-obj/done/z.json".to_string());
        backing.put(&empty, Vec::new().into()).await.unwrap();

        let s = ObjStore::new(Arc::clone(&backing), "job-empty-obj");
        let mut r = s.terminal_reader();
        assert!(
            r.next_batch(8).await.unwrap().is_empty(),
            "an empty object is not a recoverable result"
        );
        assert_eq!(
            r.objects_skipped(),
            1,
            "it is counted, not silently ignored"
        );

        // Rebuild left `z` pending, so it re-runs from its first lease.
        s.put(&ok_result("z")).await.unwrap();
        let meta = backing.head(&empty).await.unwrap();
        assert!(
            meta.size > 0,
            "the empty object was replaced by the real result"
        );
    }

    /// A store that passes everything through, except that a HEAD of a path containing
    /// `deny_head` is refused — a role that may PUT and LIST but not read object
    /// metadata, or a transient failure — and that a HEAD of `restore_on_head`'s path
    /// lands that body in the store just after answering, the way a restore finishing
    /// between a look and the next write would.
    #[derive(Debug)]
    struct NoHead {
        inner: Arc<dyn ObjectStore>,
        deny_head: &'static str,
        restore_on_head: std::sync::Mutex<Option<(String, Vec<u8>)>>,
    }

    impl NoHead {
        fn store(inner: &Arc<dyn ObjectStore>, deny_head: &'static str) -> Arc<dyn ObjectStore> {
            Arc::new(Self {
                inner: Arc::clone(inner),
                deny_head,
                restore_on_head: std::sync::Mutex::new(None),
            })
        }
    }

    impl std::fmt::Display for NoHead {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "NoHead({})", self.inner)
        }
    }

    #[async_trait::async_trait]
    impl ObjectStore for NoHead {
        async fn put_opts(
            &self,
            location: &ObjPath,
            payload: object_store::PutPayload,
            opts: PutOptions,
        ) -> object_store::Result<object_store::PutResult> {
            self.inner.put_opts(location, payload, opts).await
        }
        async fn put_multipart_opts(
            &self,
            location: &ObjPath,
            opts: object_store::PutMultipartOptions,
        ) -> object_store::Result<Box<dyn object_store::MultipartUpload>> {
            self.inner.put_multipart_opts(location, opts).await
        }
        async fn get_opts(
            &self,
            location: &ObjPath,
            options: object_store::GetOptions,
        ) -> object_store::Result<object_store::GetResult> {
            if options.head && location.as_ref().contains(self.deny_head) {
                return Err(object_store::Error::Generic {
                    store: "NoHead",
                    source: "HEAD denied".into(),
                });
            }
            let restore = if options.head {
                let mut slot = self.restore_on_head.lock().unwrap();
                match slot.as_ref() {
                    Some((p, _)) if p.as_str() == location.as_ref() => slot.take(),
                    _ => None,
                }
            } else {
                None
            };
            let answer = self.inner.get_opts(location, options).await;
            if let Some((_, body)) = restore {
                self.inner.put(location, body.into()).await?;
            }
            answer
        }
        fn delete_stream(
            &self,
            locations: futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<ObjPath>> {
            self.inner.delete_stream(locations)
        }
        fn list(
            &self,
            prefix: Option<&ObjPath>,
        ) -> futures_util::stream::BoxStream<'static, object_store::Result<object_store::ObjectMeta>>
        {
            self.inner.list(prefix)
        }
        async fn list_with_delimiter(
            &self,
            prefix: Option<&ObjPath>,
        ) -> object_store::Result<object_store::ListResult> {
            self.inner.list_with_delimiter(prefix).await
        }
        async fn copy_opts(
            &self,
            from: &ObjPath,
            to: &ObjPath,
            options: object_store::CopyOptions,
        ) -> object_store::Result<()> {
            self.inner.copy_opts(from, to, options).await
        }
    }

    /// A HEAD that errors. For a known id the marker is positive evidence, so the
    /// replay is acknowledged as before the check existed — blocking it would stall a
    /// result that is very likely intact. For an unknown id an error is NOT absence:
    /// writing anyway is how a second leg would appear, so the emit fails, nothing is
    /// written, and the lease expiry retries it.
    #[tokio::test]
    async fn a_head_that_errors_trusts_a_marker_but_never_writes_blind() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let s = ObjStore::new(Arc::clone(&backing), "job-nohead");
        s.put(&ok_result("known")).await.unwrap();

        let denied = NoHead::store(&backing, "/");
        let s2 = ObjStore::new(Arc::clone(&denied), "job-nohead");
        s2.put(&ok_result("known"))
            .await
            .expect("a replay of a known id is acknowledged");
        let err = s2.put(&ok_result("fresh")).await;
        assert!(
            err.is_err(),
            "an unknown id is not written without the check"
        );

        assert_eq!(count_prefix(&backing, "results/job-nohead/done").await, 1);
        assert_eq!(
            count_prefix(&backing, "results/job-nohead/_manifest").await,
            1
        );
    }

    /// A result already under the key being written, no marker, and a HEAD of that key
    /// that errors. The other leg is readable and empty, so the write goes ahead, meets
    /// the conflict, and cannot look — an inconclusive answer, so the conflict is
    /// accepted (as before the repair existed) and the marker is written.
    #[tokio::test]
    async fn a_conflict_that_cannot_be_inspected_is_accepted() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let done = ObjPath::from("results/job-conflict/done/c.json".to_string());
        let theirs = serde_json::to_vec(&ok_result("c")).unwrap();
        backing.put(&done, theirs.clone().into()).await.unwrap();

        let s = ObjStore::new(NoHead::store(&backing, "/done/"), "job-conflict");
        s.put(&ok_result("c"))
            .await
            .expect("the conflict is acknowledged");

        let kept = backing.get(&done).await.unwrap().bytes().await.unwrap();
        assert_eq!(kept.as_ref(), theirs.as_slice());
        assert_eq!(
            count_prefix(&backing, "results/job-conflict/_manifest").await,
            1
        );
    }

    /// An empty object is seen, and a real result lands on that key before the
    /// replacement does — a restore finishing. Deleting first would destroy it; the
    /// version-conditional replace fails instead, the next look finds the real result,
    /// and it is kept.
    #[tokio::test]
    async fn an_empty_object_restored_mid_repair_is_kept_not_replaced() {
        let backing: Arc<dyn ObjectStore> = Arc::new(InMemory::new());
        let key = "results/job-restore/done/r.json";
        let done = ObjPath::from(key.to_string());
        backing.put(&done, Vec::new().into()).await.unwrap();

        let mut restored = ok_result("r");
        restored.worker_id = "restored".into();
        let restored = serde_json::to_vec(&restored).unwrap();
        let hooked = NoHead {
            inner: Arc::clone(&backing),
            deny_head: "\u{0}",
            restore_on_head: std::sync::Mutex::new(Some((key.to_string(), restored.clone()))),
        };
        let s = ObjStore::new(Arc::new(hooked), "job-restore");
        s.put(&ok_result("r")).await.unwrap();

        let kept = backing.get(&done).await.unwrap().bytes().await.unwrap();
        assert_eq!(
            kept.as_ref(),
            restored.as_slice(),
            "the restored result survives the repair"
        );
    }
}
