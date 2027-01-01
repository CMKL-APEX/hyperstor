//! The controller's management certificate (31-csi.md §34.2, D393, D599):
//! read from `--identity` (`admin.crt`, `admin.key`, `root.crt`; in a pod,
//! its Secret mounted), taken in again when the files change, and, with
//! `--identity-secret`, renewed past two thirds of its life (D56) and
//! written back to that Secret, which a restarted controller reads.

use crate::api::ClusterApi;
use std::collections::BTreeMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant};

/// How often the files are looked at.
pub const LOOK_EVERY: Duration = Duration::from_secs(60);
/// How long after a failed renewal the next is tried: each makes a
/// certificate, and ten days are left when the first is due.
pub const RETRY_EVERY: Duration = Duration::from_secs(3600);

const CERT: &str = "admin.crt";
const KEY: &str = "admin.key";
const ROOT: &str = "root.crt";

/// A management client's certificate, its key and the cluster's root.
#[derive(Clone, PartialEq, Eq)]
pub struct Files {
    pub cert: String,
    pub key: String,
    pub root: String,
}

impl Files {
    pub fn read(dir: &Path) -> Result<Files, String> {
        let read = |f: &str| {
            std::fs::read_to_string(dir.join(f))
                .map_err(|e| format!("{}: {e}", dir.join(f).display()))
        };
        Ok(Files {
            cert: read(CERT)?,
            key: read(KEY)?,
            root: read(ROOT)?,
        })
    }

    fn data(&self) -> BTreeMap<String, String> {
        BTreeMap::from([
            (CERT.to_string(), self.cert.clone()),
            (KEY.to_string(), self.key.clone()),
            (ROOT.to_string(), self.root.clone()),
        ])
    }
}

/// Where a renewed certificate is kept: the controller's Secret.
pub trait Store: Send + Sync {
    /// Replaces the keys in `data`.
    fn put(
        &self,
        data: BTreeMap<String, String>,
    ) -> impl Future<Output = Result<(), String>> + Send;
}

/// What a look did.
#[derive(Debug, PartialEq, Eq)]
pub enum Did {
    Nothing,
    /// The files changed: another certificate was put there.
    Reread,
    Renewed,
}

/// Keeps a [`ClusterApi`]'s certificate good.
pub struct Keeper<S> {
    dir: PathBuf,
    /// The files as last read. They may be older than what is in use: a
    /// mounted Secret follows its object within a minute or so.
    seen: Files,
    used: Files,
    store: Option<S>,
    retry_at: Option<Instant>,
}

impl<S: Store> Keeper<S> {
    /// For the certificate `api` was made with, read from `dir`.
    pub fn new(dir: &Path, files: Files, store: Option<S>) -> Self {
        Keeper {
            dir: dir.to_path_buf(),
            seen: files.clone(),
            used: files,
            store,
            retry_at: None,
        }
    }

    /// Takes in changed files, or renews the certificate if it is due.
    pub async fn look(&mut self, api: &ClusterApi) -> Result<Did, String> {
        let files = Files::read(&self.dir)?;
        if files != self.seen {
            // Read while they are replaced, the files may not belong
            // together: refused here, and read again at the next look.
            api.use_identity(&files)?;
            self.seen = files.clone();
            let new = files != self.used;
            self.used = files;
            if new {
                self.retry_at = None;
                return Ok(Did::Reread);
            }
        }
        let Some(store) = &self.store else {
            return Ok(Did::Nothing);
        };
        if !hyperstor_pki::due_for_renewal(&self.used.cert, hyperstor_pki::LEAF_DAYS)
            || self.retry_at.is_some_and(|t| Instant::now() < t)
        {
            return Ok(Did::Nothing);
        }
        self.retry_at = Some(Instant::now() + RETRY_EVERY);
        let (key, csr) = hyperstor_pki::new_request()?;
        let new = Files {
            cert: api.renew_certificate(csr).await?,
            key,
            root: self.used.root.clone(),
        };
        // Kept before it is used: until then the old one is the one a
        // restart finds, and it is good for its last third.
        store.put(new.data()).await?;
        api.use_identity(&new)?;
        self.used = new;
        self.retry_at = None;
        Ok(Did::Renewed)
    }

    /// Looks every [`LOOK_EVERY`], for the life of the process.
    pub async fn run(mut self, api: std::sync::Arc<ClusterApi>) {
        let mut failing = String::new();
        loop {
            match self.look(&api).await {
                Ok(did) => {
                    match did {
                        Did::Nothing => {}
                        Did::Reread => eprintln!("hyperstor-csi: took in a changed certificate"),
                        Did::Renewed => eprintln!("hyperstor-csi: renewed its certificate"),
                    }
                    // A failed renewal waits for its retry; still failing.
                    if self.retry_at.is_none() {
                        failing.clear();
                    }
                }
                Err(e) => {
                    if e != failing {
                        eprintln!("hyperstor-csi: its certificate: {e}");
                        failing = e;
                    }
                }
            }
            tokio::time::sleep(LOOK_EVERY).await;
        }
    }
}
