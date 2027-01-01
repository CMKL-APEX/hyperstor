//! The Kubernetes API, for node identities (31-csi.md §34.6): the Nodes'
//! names and the driver's Secrets in one namespace. The client is
//! configured as `kube` finds it: in a pod, its service account.

use crate::identities::Kube;
use k8s_openapi::ByteString;
use k8s_openapi::api::core::v1::{Node, Secret};
use kube::api::{Api, DeleteParams, ListParams, ObjectMeta, Patch, PatchParams};
use std::collections::BTreeMap;

/// The label on the Secrets the driver makes.
pub const LABEL: &str = "app.kubernetes.io/managed-by";
pub const LABEL_VALUE: &str = "hyperstor-csi";
/// The field manager of the driver's writes.
const MANAGER: &str = "hyperstor-csi";

/// The namespace a pod runs in, from its service account.
pub fn pod_namespace() -> Option<String> {
    std::fs::read_to_string("/var/run/secrets/kubernetes.io/serviceaccount/namespace")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

pub struct Cluster {
    client: kube::Client,
    namespace: String,
}

impl Cluster {
    /// A client from the pod's service account, or `KUBECONFIG`.
    pub async fn new(namespace: &str) -> Result<Cluster, String> {
        let client = kube::Client::try_default()
            .await
            .map_err(|e| format!("Kubernetes: {e}"))?;
        Ok(Cluster {
            client,
            namespace: namespace.to_string(),
        })
    }

    fn secrets_api(&self) -> Api<Secret> {
        Api::namespaced(self.client.clone(), &self.namespace)
    }
}

/// One Secret that isn't the driver's own making: the controller's
/// certificate (D599). Only the keys it is given are replaced.
pub struct SecretStore {
    pub cluster: Cluster,
    pub name: String,
}

impl crate::client::Store for SecretStore {
    async fn put(&self, data: BTreeMap<String, String>) -> Result<(), String> {
        let s = Secret {
            data: Some(
                data.into_iter()
                    .map(|(k, v)| (k, ByteString(v.into_bytes())))
                    .collect(),
            ),
            ..Default::default()
        };
        self.cluster
            .secrets_api()
            .patch(&self.name, &PatchParams::default(), &Patch::Merge(&s))
            .await
            .map_err(err)?;
        Ok(())
    }
}

fn err(e: kube::Error) -> String {
    format!("Kubernetes: {e}")
}

fn data(d: Option<BTreeMap<String, ByteString>>) -> BTreeMap<String, String> {
    d.unwrap_or_default()
        .into_iter()
        .filter_map(|(k, v)| String::from_utf8(v.0).ok().map(|v| (k, v)))
        .collect()
}

fn not_found(e: &kube::Error) -> bool {
    matches!(e, kube::Error::Api(s) if s.code == 404)
}

impl Kube for Cluster {
    async fn nodes(&self) -> Result<Vec<(String, String)>, String> {
        let nodes: Api<Node> = Api::all(self.client.clone());
        let l = nodes.list(&ListParams::default()).await.map_err(err)?;
        Ok(l.items
            .into_iter()
            .filter_map(|n| Some((n.metadata.name?, n.metadata.uid?)))
            .collect())
    }

    async fn node_uid(&self, name: &str) -> Result<Option<String>, String> {
        let nodes: Api<Node> = Api::all(self.client.clone());
        match nodes.get(name).await {
            Ok(n) => Ok(n.metadata.uid),
            Err(e) if not_found(&e) => Ok(None),
            Err(e) => Err(err(e)),
        }
    }

    async fn secrets(&self) -> Result<BTreeMap<String, BTreeMap<String, String>>, String> {
        let l = self
            .secrets_api()
            .list(&ListParams::default().labels(&format!("{LABEL}={LABEL_VALUE}")))
            .await
            .map_err(err)?;
        Ok(l.items
            .into_iter()
            .filter_map(|s| Some((s.metadata.name?, data(s.data))))
            .collect())
    }

    async fn secret(&self, name: &str) -> Result<Option<BTreeMap<String, String>>, String> {
        match self.secrets_api().get(name).await {
            Ok(s) => Ok(Some(data(s.data))),
            Err(e) if not_found(&e) => Ok(None),
            Err(e) => Err(err(e)),
        }
    }

    async fn put_secret(&self, name: &str, data: BTreeMap<String, String>) -> Result<(), String> {
        let s = Secret {
            metadata: ObjectMeta {
                name: Some(name.to_string()),
                namespace: Some(self.namespace.clone()),
                labels: Some(BTreeMap::from([(LABEL.into(), LABEL_VALUE.into())])),
                ..Default::default()
            },
            data: Some(
                data.into_iter()
                    .map(|(k, v)| (k, ByteString(v.into_bytes())))
                    .collect(),
            ),
            ..Default::default()
        };
        self.secrets_api()
            .patch(
                name,
                &PatchParams::apply(MANAGER).force(),
                &Patch::Apply(&s),
            )
            .await
            .map_err(err)?;
        Ok(())
    }

    async fn delete_secret(&self, name: &str) -> Result<(), String> {
        match self
            .secrets_api()
            .delete(name, &DeleteParams::default())
            .await
        {
            Ok(_) => Ok(()),
            Err(e) if not_found(&e) => Ok(()),
            Err(e) => Err(err(e)),
        }
    }
}
