//! Rotas de leitura do iCloud Drive (B5): `GET /drive/items`, `GET /drive/items/{id}/download`,
//! `GET /drive/storage`, e as listas vivas `GET /drive/recents` e `GET /drive/trash` (Arquivos,
//! etapa 1). As escritas (nova pasta, renomear, mover, apagar para os Apagados recentemente e
//! recuperar) ficam em `drive_write`; este módulo só lhes dá a fonte ([`DriveSource`]), a
//! gravação da cópia local ([`write_folder`]) e as travas de [`DriveDeps`]. Exclusão definitiva
//! NÃO existe.
//!
//! O Drive é uma árvore buscada uma pasta por vez (`retrieveItemDetailsInFolders`), então a
//! cópia local só tem o que alguém abriu:
//! - o agendador traz só a RAIZ (serviço `drive`, ver `sync::drive_pass`) e grava o marcador
//!   de primeiro sync como nos outros serviços (`not_synced` até lá);
//! - `GET /drive/items?parent=root|<id>` busca a pasta sob demanda quando ela nunca foi
//!   buscada ou o cache dela tem mais de 10 minutos; senão responde do banco. Cada pasta tem
//!   um marcador próprio (`skykeep-bridge.drive.fetched.<id>`, em segundos Unix) gravado na
//!   mesma transação que os itens: o `updated_at` do crate não serve, porque só muda nas
//!   linhas que mudaram e uma pasta vazia nem tem linha.
//! - pedidos simultâneos da mesma pasta esperam UMA busca (single-flight), e no máximo
//!   [`FETCH_PERMITS`] pastas diferentes vão à Apple ao mesmo tempo.
//! - se a busca falha mas há cache, responde o cache com `stale: true`.
//!
//! Escritor extra: a busca sob demanda grava na biblioteca por uma conexão própria (a do
//! agendador é outra). As duas se serializam pelo `busy_timeout` de 5 s do SQLite, e as buscas
//! sob demanda entre si e o `/logout` pela trava `gate` de [`DriveDeps`]: o logout sobe a
//! época, pega a trava e só então apaga a biblioteca; quem grava confere a época SOB a trava e
//! nunca cria `library.db` (só abre um que já existe), então nada reaparece depois do logout.
//!
//! Download: como em Fotos, o crate só baixa arquivo inteiro para o disco, então o bridge pede
//! o endereço assinado (`quince_icloud::drive::download_url`, nunca guardado) e faz ele mesmo
//! o GET em fluxo com `Range` (`photos_api::respond_stream`).
//!
//! D21: todo erro vira um código fixo com `detail` vazio; nunca o texto do crate (que pode
//! citar a resposta da Apple) nem o endereço assinado.

use crate::notes_api::{bad_query, blocking, err, open_reader_dirs};
use crate::photos_api::{
    check_id_max, content_disposition, ext_mime, get_upstream, name_part, parse_range,
    range_not_satisfiable, respond_stream, sanitize_filename, BoxFut, RangeReq, Spec, MIME_ALLOWED,
};
use crate::server::{allowed, company, ApiError, AppState, Engine};
use crate::sync::{iso, SyncBook};
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::response::Response;
use axum::Json;
use quince_core::drive::{DriveItem, ROOT};
use quince_core::Library;
use quince_icloud::drive::{RecentItem, Removed, Storage, TrashItem};
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OnceCell, Semaphore};

pub const SERVICE: &str = crate::sync::DRIVE;
/// O cache de uma pasta vale isto (segundos); depois, a próxima abertura busca de novo.
pub const FRESH_SECS: i64 = 10 * 60;
/// Ids do Drive (`FILE::com.apple.CloudDocs::<uuid>`, ou de uma biblioteca de app) são mais
/// longos que os de Fotos.
const MAX_ID_LEN: usize = 256;
/// Quantas pastas diferentes vão à Apple ao mesmo tempo.
pub const FETCH_PERMITS: usize = 3;
/// Depois de uma busca que falhou com cache, a pasta não volta à Apple por este tempo (s).
const BACKOFF_SECS: i64 = 45;
const FETCH_DEADLINE: Duration = Duration::from_secs(60);
const STORAGE_DEADLINE: Duration = Duration::from_secs(30);
/// O id da raiz na API do bridge (o `drivewsid` real da raiz não sai do bridge).
pub(crate) const ROOT_ID: &str = "root";
const ROOT_NAME: &str = "iCloud Drive";
const MAX_DEPTH: usize = 64;

/// Chave (no `app_state` da biblioteca) do instante da última busca de uma pasta.
pub(crate) fn fetched_key(folder: &str) -> String {
    format!("skykeep-bridge.drive.fetched.{folder}")
}

fn fetched_at(lib: &Library, folder: &str) -> Option<i64> {
    lib.state(&fetched_key(folder))
        .ok()
        .flatten()
        .and_then(|v| v.trim().parse().ok())
}

fn is_fresh(at: Option<i64>, now: i64) -> bool {
    at.is_some_and(|t| (0..FRESH_SECS).contains(&(now - t)))
}

// ---- ponto de troca da rede ---------------------------------------------------------------

/// Por que uma busca de pasta falhou.
pub enum ListError {
    /// A Apple diz que a pasta não existe mais (`ID_INVALID`).
    Gone,
    Api(StatusCode, &'static str),
}

/// Por que uma escrita na Apple falhou.
pub enum WriteError {
    /// Sem resposta (rede): a escrita pode ter acontecido ou não.
    Lost,
    /// A Apple recusou (etag velho, item que não saiu do lugar, nome).
    Refused,
    Api(StatusCode, &'static str),
}

/// De onde vêm as pastas, os endereços de download e a cota, e por onde vão as escritas
/// (`drive_write`). O cliente da sessão só alcança a Apple, então os testes trocam esta peça
/// inteira por um servidor local falso.
pub trait DriveSource: Send + Sync {
    fn list(&self, folder: String) -> BoxFut<'_, Result<Vec<DriveItem>, ListError>>;
    /// O cliente HTTP e o endereço assinado do arquivo.
    fn link(&self, item: DriveItem) -> BoxFut<'_, Result<(reqwest::Client, String), ApiError>>;
    fn storage(&self) -> BoxFut<'_, Result<Storage, ApiError>>;
    /// Os arquivos abertos por último (`docws`), só leitura.
    fn recents(&self) -> BoxFut<'_, Result<Vec<RecentItem>, ApiError>>;
    /// O que está nos Apagados recentemente agora.
    fn trash_list(&self) -> BoxFut<'_, Result<Vec<TrashItem>, ApiError>>;
    fn create_folder(
        &self,
        parent: String,
        name: String,
    ) -> BoxFut<'_, Result<DriveItem, WriteError>>;
    fn rename(&self, item: DriveItem, name: String) -> BoxFut<'_, Result<(), WriteError>>;
    fn move_to(&self, item: DriveItem, dest: String) -> BoxFut<'_, Result<(), WriteError>>;
    /// Para os Apagados recentemente, só a versão mostrada (`item.etag`); `shown` é o conteúdo
    /// da pasta como a cópia local o tem.
    fn trash(
        &self,
        item: DriveItem,
        shown: Vec<DriveItem>,
    ) -> BoxFut<'_, Result<Removed, WriteError>>;
    fn put_back(&self, item: DriveItem) -> BoxFut<'_, Result<(), WriteError>>;
    /// Envia o arquivo de `path` (o nome no iCloud é o `file_name()` dele) para `folder`.
    fn upload(&self, folder: String, path: PathBuf) -> BoxFut<'_, Result<DriveItem, WriteError>>;
}

/// A implementação de produção: usa a sessão do `Engine`. Só pede (POST de leitura) ao
/// `retrieveItemDetailsInFolders`, ao `storageUsageInfo` e ao `download/by_id`.
pub struct AppleDrive {
    pub engine: Arc<Mutex<Engine>>,
}

/// O que uma chamada à Apple precisa, copiado do `Engine` (o mutex só vale esse tempo).
struct Call {
    http: reqwest::Client,
    root: String,
    params: Vec<(String, String)>,
}

impl AppleDrive {
    async fn call(&self, service: &str) -> Result<Call, (StatusCode, &'static str)> {
        let mut e = self.engine.lock().await;
        if !e.connected().await {
            return Err((StatusCode::CONFLICT, "not_connected"));
        }
        let root = match service {
            "setup" => Some(e.client.setup_url().to_string()),
            other => e.client.session().service_url(other),
        };
        let Some(root) = root else {
            return Err((StatusCode::SERVICE_UNAVAILABLE, "not_offered"));
        };
        Ok(Call {
            http: e.client.http().clone(),
            root,
            params: e.client.service_params(),
        })
    }
}

/// O erro do crate vira só um código fixo: o texto dele pode citar a resposta da Apple.
fn apple_code(e: &quince_icloud::Error) -> (StatusCode, &'static str) {
    use quince_icloud::Error as E;
    match e {
        E::Network(n) if n.is_timeout() => (StatusCode::GATEWAY_TIMEOUT, "apple_timeout"),
        E::Network(_) => (StatusCode::BAD_GATEWAY, "apple_unreachable"),
        E::ReauthRequired => (StatusCode::CONFLICT, "not_connected"),
        E::NeedsDeviceApproval => (StatusCode::CONFLICT, "paused"),
        E::Busy(_) => (StatusCode::SERVICE_UNAVAILABLE, "apple_busy"),
        E::NotFound => (StatusCode::NOT_FOUND, "not_found"),
        _ => (StatusCode::BAD_GATEWAY, "apple_error"),
    }
}

fn api((s, c): (StatusCode, &'static str)) -> ApiError {
    err(s, c)
}

/// Erro de escrita do crate: rede vira `Lost` (pode ter acontecido), recusa vira `Refused`, e o
/// resto um código fixo. O texto do crate nunca sai.
fn write_err(e: quince_icloud::Error) -> WriteError {
    use quince_icloud::Error as E;
    match e {
        E::Network(_) => WriteError::Lost,
        E::Refused(_) | E::Conflict => WriteError::Refused,
        other => {
            let (s, c) = apple_code(&other);
            WriteError::Api(s, c)
        }
    }
}

fn write_call(e: (StatusCode, &'static str)) -> WriteError {
    WriteError::Api(e.0, e.1)
}

impl DriveSource for AppleDrive {
    fn list(&self, folder: String) -> BoxFut<'_, Result<Vec<DriveItem>, ListError>> {
        Box::pin(async move {
            let c = self
                .call("drivews")
                .await
                .map_err(|(s, c)| ListError::Api(s, c))?;
            quince_icloud::drive::fetch_folder(&c.http, &c.root, c.params, &folder)
                .await
                .map_err(|e| match e {
                    quince_icloud::Error::NotFound => ListError::Gone,
                    other => {
                        let (s, c) = apple_code(&other);
                        ListError::Api(s, c)
                    }
                })
        })
    }

    fn link(&self, item: DriveItem) -> BoxFut<'_, Result<(reqwest::Client, String), ApiError>> {
        Box::pin(async move {
            let c = self.call("docws").await.map_err(api)?;
            let url = quince_icloud::drive::download_url(&c.http, &c.root, c.params, &item)
                .await
                .map_err(|e| api(apple_code(&e)))?;
            Ok((c.http, url))
        })
    }

    fn storage(&self) -> BoxFut<'_, Result<Storage, ApiError>> {
        Box::pin(async move {
            let c = self.call("setup").await.map_err(api)?;
            quince_icloud::drive::storage(&c.http, &c.root, c.params)
                .await
                .map_err(|e| api(apple_code(&e)))
        })
    }

    fn recents(&self) -> BoxFut<'_, Result<Vec<RecentItem>, ApiError>> {
        Box::pin(async move {
            let c = self.call("docws").await.map_err(api)?;
            quince_icloud::drive::recents(&c.http, &c.root, c.params)
                .await
                .map_err(|e| api(apple_code(&e)))
        })
    }

    fn trash_list(&self) -> BoxFut<'_, Result<Vec<TrashItem>, ApiError>> {
        Box::pin(async move {
            let c = self.call("drivews").await.map_err(api)?;
            quince_icloud::drive::trash_items(&c.http, &c.root, c.params)
                .await
                .map_err(|e| api(apple_code(&e)))
        })
    }

    fn create_folder(
        &self,
        parent: String,
        name: String,
    ) -> BoxFut<'_, Result<DriveItem, WriteError>> {
        Box::pin(async move {
            let c = self.call("drivews").await.map_err(write_call)?;
            quince_icloud::drive::create_folder(&c.http, &c.root, c.params, &parent, &name)
                .await
                .map_err(write_err)
        })
    }

    fn rename(&self, item: DriveItem, name: String) -> BoxFut<'_, Result<(), WriteError>> {
        Box::pin(async move {
            let c = self.call("drivews").await.map_err(write_call)?;
            quince_icloud::drive::rename(&c.http, &c.root, c.params, &item, &name)
                .await
                .map_err(write_err)
        })
    }

    fn move_to(&self, item: DriveItem, dest: String) -> BoxFut<'_, Result<(), WriteError>> {
        Box::pin(async move {
            let c = self.call("drivews").await.map_err(write_call)?;
            quince_icloud::drive::move_to(&c.http, &c.root, c.params, &item, &dest)
                .await
                .map_err(write_err)
        })
    }

    fn trash(
        &self,
        item: DriveItem,
        shown: Vec<DriveItem>,
    ) -> BoxFut<'_, Result<Removed, WriteError>> {
        Box::pin(async move {
            let c = self.call("drivews").await.map_err(write_call)?;
            // NUNCA `drive::delete`: no ETAG_CONFLICT ele repete com o etag novo e apagaria o
            // que mudou em outro aparelho.
            let expect = item.etag.clone();
            quince_icloud::drive::delete_as_shown(
                &c.http,
                &c.root,
                c.params,
                &item,
                &shown,
                expect.as_deref(),
            )
            .await
            .map_err(write_err)
        })
    }

    fn put_back(&self, item: DriveItem) -> BoxFut<'_, Result<(), WriteError>> {
        Box::pin(async move {
            let c = self.call("drivews").await.map_err(write_call)?;
            quince_icloud::drive::put_back(&c.http, &c.root, c.params, &item)
                .await
                .map_err(write_err)
        })
    }

    fn upload(&self, folder: String, path: PathBuf) -> BoxFut<'_, Result<DriveItem, WriteError>> {
        Box::pin(async move {
            let (http, uploads, docws, drivews, params) = {
                let mut e = self.engine.lock().await;
                if !e.connected().await {
                    return Err(WriteError::Api(StatusCode::CONFLICT, "not_connected"));
                }
                let s = e.client.session();
                let (Some(docws), Some(drivews)) =
                    (s.service_url("docws"), s.service_url("drivews"))
                else {
                    return Err(WriteError::Api(StatusCode::SERVICE_UNAVAILABLE, "not_offered"));
                };
                (
                    e.client.http().clone(),
                    e.client.uploads().clone(),
                    docws,
                    drivews,
                    e.client.service_params(),
                )
            };
            let quiet: quince_icloud::drive::Progress = Arc::new(|_, _| {});
            // `Stalled` (bytes parados) também é "sem resposta": pode ter sido arquivado.
            quince_icloud::drive::upload(
                &http, &uploads, &docws, &drivews, params, &folder, &path, quiet,
            )
            .await
            .map_err(|e| match e {
                quince_icloud::Error::Stalled => WriteError::Lost,
                other => write_err(other),
            })
        })
    }
}

/// Resultado de uma busca em voo (a pasta já gravada, ou o erro fixo).
type Flight = Result<(), (StatusCode, &'static str)>;

pub struct DriveDeps {
    pub source: Arc<dyn DriveSource>,
    /// Relógio (segundos Unix) dos marcadores de pasta; os testes o avançam à mão.
    pub(crate) now: Arc<dyn Fn() -> i64 + Send + Sync>,
    permits: Semaphore,
    /// Buscas em voo por (época, pasta): pedidos iguais esperam a mesma.
    flights: std::sync::Mutex<HashMap<String, Arc<OnceCell<Flight>>>>,
    /// Serializa as gravações sob demanda entre si e com o `/logout` (ver o topo).
    /// `Arc` para o guard poder ir para dentro da tarefa bloqueante da gravação (`lock_owned`):
    /// a trava dura tanto quanto a escrita, mesmo que o pedido seja cancelado no meio.
    pub gate: Arc<Mutex<()>>,
    /// Serializa as escritas do Drive entre si (`drive_write`): a conferência do etag e a
    /// escrita de um pedido não se intercalam com as de outro. Separada de `gate`, que só vale
    /// durante a gravação no SQLite (a conversa com a Apple não prende o logout).
    pub writes: Mutex<()>,
    /// Sobe a cada escrita na Apple (antes e depois dela): uma busca de pasta que começou antes
    /// não grava por cima do que a escrita deixou na cópia.
    pub(crate) wrote: std::sync::atomic::AtomicU64,
    /// Itens da última lista de Recentes (época, id → item): o download de um recente que a
    /// cópia local não tem sai daqui.
    pub(crate) recent: std::sync::Mutex<(u64, HashMap<String, DriveItem>)>,
    /// Pastas que falharam há pouco (época:pasta → até quando, em segundos Unix): nesse intervalo
    /// o cache sai direto, sem ir à Apple de novo.
    backoff: std::sync::Mutex<HashMap<String, i64>>,
    /// Só nos testes: roda dentro da tarefa bloqueante da gravação, já com a trava, para o
    /// teste prender a escrita no meio.
    #[cfg(test)]
    before_write: std::sync::Mutex<Option<Arc<dyn Fn() + Send + Sync>>>,
}

impl DriveDeps {
    pub fn new(source: Arc<dyn DriveSource>, now: Arc<dyn Fn() -> i64 + Send + Sync>) -> Self {
        Self {
            source,
            now,
            permits: Semaphore::new(FETCH_PERMITS),
            flights: std::sync::Mutex::new(HashMap::new()),
            gate: Arc::new(Mutex::new(())),
            writes: Mutex::new(()),
            wrote: std::sync::atomic::AtomicU64::new(0),
            recent: std::sync::Mutex::new((0, HashMap::new())),
            backoff: std::sync::Mutex::new(HashMap::new()),
            #[cfg(test)]
            before_write: std::sync::Mutex::new(None),
        }
    }

    fn backing_off(&self, key: &str) -> bool {
        let now = (self.now)();
        self.backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .get(key)
            .is_some_and(|until| now < *until)
    }

    fn back_off(&self, key: String) {
        let now = (self.now)();
        let mut m = self.backoff.lock().unwrap_or_else(|p| p.into_inner());
        m.retain(|_, until| now < *until);
        m.insert(key, now + BACKOFF_SECS);
    }

    fn recovered(&self, key: &str) {
        self.backoff
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .remove(key);
    }

    pub fn production(engine: Arc<Mutex<Engine>>) -> Self {
        Self::new(
            Arc::new(AppleDrive { engine }),
            Arc::new(crate::server::now),
        )
    }
}

// ---- gravação sob demanda -----------------------------------------------------------------

/// Ids de `root` e de tudo o que a cópia guarda sob ele (sem repetir id, com teto de
/// profundidade: uma cópia estragada não vira laço).
pub(crate) fn subtree(lib: &Library, root: &str) -> quince_icloud::Result<Vec<String>> {
    let mut seen: HashSet<String> = HashSet::new();
    let mut order = vec![root.to_string()];
    let mut next = 0;
    while next < order.len() && order.len() < 100_000 {
        let id = order[next].clone();
        next += 1;
        if !seen.insert(id.clone()) {
            continue;
        }
        for c in lib.drive_children(&id)? {
            order.push(c.drivewsid);
        }
    }
    order.dedup();
    Ok(order)
}

/// Grava uma pasta (itens + marcador, numa transação só) numa biblioteca que JÁ existe e é da
/// conta. Nunca cria `library.db`. Erro local vira um código fixo. O que sumiu da pasta sai
/// com tudo o que havia sob ele, e os marcadores de busca desses descendentes vão junto (o
/// crate só apaga os filhos diretos e não conhece os marcadores).
pub(crate) fn write_folder(lib_dir: &Path, folder: &str, items: &[DriveItem], now: i64) -> Flight {
    const STORE: (StatusCode, &str) = (StatusCode::SERVICE_UNAVAILABLE, "store_failed");
    if !lib_dir.join("library.db").is_file() {
        return Err((StatusCode::CONFLICT, "not_synced"));
    }
    let mut lib = Library::open(lib_dir).map_err(|_| STORE)?;
    let account = lib_dir
        .file_name()
        .map(|n| n.to_string_lossy().into_owned());
    if !quince_sync::pass::owned(&lib, account.as_deref()) {
        return Err((StatusCode::CONFLICT, "not_synced"));
    }
    lib.atomically(|l| -> quince_icloud::Result<()> {
        let keep: HashSet<&str> = items.iter().map(|i| i.drivewsid.as_str()).collect();
        let mut gone: Vec<String> = Vec::new();
        for old in l.drive_children(folder)? {
            if !keep.contains(old.drivewsid.as_str()) {
                gone.extend(subtree(l, &old.drivewsid)?);
            }
        }
        quince_icloud::drive::store_folder(l, folder, items)?;
        for id in &gone {
            l.forget_drive_folder(id)?;
            // Sem API de apagar estado: o valor vazio não é um instante, então vale "nunca buscada".
            l.set_state(&fetched_key(id), "")?;
        }
        l.set_state(&fetched_key(folder), &now.to_string())?;
        Ok(())
    })
    .map_err(|_| STORE)
}

/// O trabalho de uma pasta: confere de novo se já não está fresca (um pedido que acabou de
/// terminar a gravou), pega vaga, busca com prazo, confere a época e grava sob a trava.
async fn refresh(
    deps: Arc<DriveDeps>,
    book: Arc<SyncBook>,
    epoch: u64,
    lib_dir: PathBuf,
    folder: String,
) -> Flight {
    let still = {
        let (dir, f, now) = (lib_dir.clone(), folder.clone(), (deps.now)());
        blocking(move || {
            Ok(Library::open_reader(&dir)
                .ok()
                .is_some_and(|l| is_fresh(fetched_at(&l, &f), now)))
        })
        .await
        .map_err(|e| (e.0, e.1))?
    };
    if still {
        return Ok(());
    }
    let _permit = deps
        .permits
        .acquire()
        .await
        .map_err(|_| (StatusCode::SERVICE_UNAVAILABLE, "store_failed"))?;
    let generation = deps.wrote.load(std::sync::atomic::Ordering::SeqCst);
    let listed = tokio::time::timeout(FETCH_DEADLINE, deps.source.list(folder.clone()))
        .await
        .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, "apple_timeout"))?;
    // Logout durante a busca: nada é gravado.
    if book.epoch() != epoch {
        return Err((StatusCode::CONFLICT, "not_synced"));
    }
    let now = (deps.now)();
    match listed {
        Err(ListError::Api(s, c)) => Err((s, c)),
        // A Apple disse que a pasta não existe: 404, e nada é apagado da cópia (uma resposta
        // errada não pode levar uma subárvore junto).
        Err(ListError::Gone) => Err((StatusCode::NOT_FOUND, "not_found")),
        Ok(items) => {
            // O guard vai para dentro da tarefa bloqueante: se o pedido for cancelado (o
            // cliente desconectou), a escrita continua e a trava só se solta quando ela acaba.
            // A época é conferida lá dentro, sob a trava.
            let gate = deps.gate.clone().lock_owned().await;
            let (dir, f, writes) = (lib_dir, folder, deps.clone());
            #[cfg(test)]
            let hook = deps.before_write.lock().unwrap().clone();
            blocking(move || {
                let _gate = gate;
                #[cfg(test)]
                if let Some(h) = &hook {
                    h();
                }
                if book.epoch() != epoch {
                    return Err(err(StatusCode::CONFLICT, "not_synced"));
                }
                // Uma escrita no meio: a lista lida pode ser de antes dela; a cópia fica com o
                // que a escrita gravou (ou marcou para buscar).
                if writes.wrote.load(std::sync::atomic::Ordering::SeqCst) != generation {
                    return Ok(());
                }
                write_folder(&dir, &f, &items, now).map_err(|(s, c)| err(s, c))
            })
            .await
            .map_err(|e| (e.0, e.1))
        }
    }
}

/// Tira a busca em voo do mapa quando o pedido acaba, inclusive se ele for cancelado.
struct FlightGuard<'a> {
    deps: &'a DriveDeps,
    key: String,
    cell: Arc<OnceCell<Flight>>,
}

impl Drop for FlightGuard<'_> {
    fn drop(&mut self) {
        let mut m = self.deps.flights.lock().unwrap_or_else(|p| p.into_inner());
        if m.get(&self.key).is_some_and(|c| Arc::ptr_eq(c, &self.cell)) {
            m.remove(&self.key);
        }
    }
}

/// `open_reader_dirs` do Drive: se ainda não há primeiro sync porque a conta nem oferece o
/// Drive (`drivews` ausente), o 409 é `unavailable`, não `not_synced`. (O status mostra o
/// mesmo `unavailable` em `lastError`, vindo do pass.)
pub(crate) async fn open_drive(
    st: &AppState,
    headers: &HeaderMap,
) -> Result<(Library, PathBuf, PathBuf), ApiError> {
    match open_reader_dirs(st, headers, SERVICE).await {
        Err(e) if e.1 == "not_synced" => {
            let eng = st.engine.lock().await;
            let missing = eng.client.has_stored_session()
                && crate::server::read_owner(&eng.dir).is_some()
                && eng.client.session().service_url("drivews").is_none();
            drop(eng);
            Err(if missing {
                err(StatusCode::CONFLICT, "unavailable")
            } else {
                e
            })
        }
        other => other,
    }
}

// ---- listas -------------------------------------------------------------------------------

/// Id de pasta vindo da URL: o mesmo contrato de `photos_api::check_id`, com teto maior.
pub(crate) fn check_drive_id(id: &str) -> Result<(), ApiError> {
    check_id_max(id, MAX_ID_LEN)
}

pub(crate) fn item_json(i: &DriveItem) -> Value {
    let folder = i.is_container();
    json!({
        "id": i.drivewsid,
        "name": i.display_name(),
        "kind": if folder { "folder" } else { "file" },
        "size": if folder { None } else { i.size },
        "modifiedAt": i.modified_at.map(iso),
        "ext": if folder { None } else { i.extension.clone().filter(|e| !e.is_empty()) },
        // A versão que a tela mostra: volta em toda escrita e o bridge a confere na Apple.
        "etag": i.etag,
    })
}

/// A trilha raiz → pasta (a raiz entra como `root`). Sobe pelos `parent_id` gravados, com
/// teto de profundidade e sem repetir id (uma cópia estragada não vira laço).
fn trail(lib: &Library, folder: &str) -> Result<Vec<Value>, ApiError> {
    let mut chain: Vec<Value> = Vec::new();
    let mut seen: HashSet<String> = HashSet::new();
    let mut cur = folder.to_string();
    while cur != ROOT && chain.len() < MAX_DEPTH {
        if !seen.insert(cur.clone()) {
            break;
        }
        let Some(it) = lib.drive_item(&cur).map_err(crate::server::internal)? else {
            break;
        };
        chain.push(json!({ "id": it.drivewsid, "name": it.display_name() }));
        match it.parent_id {
            Some(p) => cur = p,
            None => break,
        }
    }
    chain.push(json!({ "id": ROOT_ID, "name": ROOT_NAME }));
    chain.reverse();
    Ok(chain)
}

/// O crate já entrega pastas primeiro e depois o nome (sem caso nem acento, números como
/// números), mas não ordena os empates: aqui só cada grupo de nomes iguais é ordenado pelo id,
/// numa passada linear (sem recalcular a chave de nome numa segunda ordenação).
fn sorted(mut items: Vec<DriveItem>) -> Vec<DriveItem> {
    let mut i = 0;
    while i < items.len() {
        let mut j = i + 1;
        while j < items.len()
            && items[j].is_container() == items[i].is_container()
            && quince_core::fold::natural(&items[i].name, &items[j].name).is_eq()
        {
            j += 1;
        }
        if j - i > 1 {
            items[i..j].sort_by(|a, b| a.drivewsid.cmp(&b.drivewsid));
        }
        i = j;
    }
    items
}

#[derive(Deserialize)]
pub struct ItemsQuery {
    parent: Option<String>,
}

/// O id real da pasta (`root` e o id da raiz são a mesma coisa).
pub(crate) fn folder_of(parent: Option<&str>) -> Result<String, ApiError> {
    match parent.filter(|p| !p.is_empty()) {
        None | Some(ROOT_ID) => Ok(ROOT.to_string()),
        Some(p) => {
            check_drive_id(p)?;
            Ok(p.to_string())
        }
    }
}

/// O que a pasta pedida precisa: existe (a raiz sempre) e é pasta; e quando foi buscada.
pub(crate) fn check_folder(lib: &Library, folder: &str) -> Result<Option<i64>, ApiError> {
    if folder != ROOT {
        let Some(it) = lib.drive_item(folder).map_err(crate::server::internal)? else {
            // Id que a cópia local nunca viu não vai à Apple.
            return Err(err(StatusCode::NOT_FOUND, "not_found"));
        };
        if !it.is_container() {
            return Err(err(StatusCode::BAD_REQUEST, "bad_query"));
        }
    }
    Ok(fetched_at(lib, folder))
}

pub async fn items(
    State(st): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<ItemsQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(bad_query)?;
    let folder = folder_of(query.parent.as_deref())?;
    // Anotada antes de abrir: um logout daqui em diante invalida o que este pedido fizer.
    let epoch = st.book.epoch();
    let (lib, _, lib_dir) = open_drive(&st, &headers).await?;
    let known = {
        let f = folder.clone();
        blocking(move || check_folder(&lib, &f)).await?
    };
    let deps = st.drive.clone();
    let mut stale = false;
    if !is_fresh(known, (deps.now)()) {
        let key = format!("{epoch}:{folder}");
        if known.is_some() && deps.backing_off(&key) {
            // Falhou há pouco: o cache sai direto, sem ir à Apple de novo.
            stale = true;
        } else {
            let cell = deps
                .flights
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .entry(key.clone())
                .or_default()
                .clone();
            let flight = FlightGuard {
                deps: &deps,
                key: key.clone(),
                cell: cell.clone(),
            };
            let out = cell
                .get_or_init(|| {
                    refresh(
                        deps.clone(),
                        st.book.clone(),
                        epoch,
                        lib_dir.clone(),
                        folder.clone(),
                    )
                })
                .await;
            let out = *out;
            drop(flight);
            match out {
                Ok(()) => deps.recovered(&key),
                Err((s, c)) => {
                    // Logout e pasta apagada na Apple não têm cache que valha; o resto (rede,
                    // Apple, gravação) cai no cache, se houver.
                    let definitive = c == "not_synced" || c == "not_found";
                    if known.is_none() || definitive {
                        return Err(err(s, c));
                    }
                    deps.back_off(key);
                    stale = true;
                }
            }
        }
    }
    if st.book.epoch() != epoch {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    let dir = lib_dir.clone();
    blocking(move || {
        let lib =
            Library::open_reader(&dir).map_err(|_| err(StatusCode::CONFLICT, "not_synced"))?;
        let children = sorted(
            lib.drive_children(&folder)
                .map_err(crate::server::internal)?,
        );
        let mut out = json!({
            "items": children.iter().map(item_json).collect::<Vec<_>>(),
            "path": trail(&lib, &folder)?,
        });
        if stale {
            out["stale"] = json!(true);
        }
        Ok(Json(out))
    })
    .await
}

// ---- download -----------------------------------------------------------------------------

/// Tipos que o download pode declarar: a lista de Fotos mais os documentos comuns. HTML e SVG
/// ficam de fora de propósito (viram `application/octet-stream`).
const DOC_MIME: &[&str] = &[
    "application/pdf",
    "text/plain",
    "text/csv",
    "application/rtf",
    "application/json",
    "application/zip",
    "application/msword",
    "application/vnd.ms-excel",
    "application/vnd.ms-powerpoint",
    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
    "application/vnd.openxmlformats-officedocument.presentationml.presentation",
    "application/vnd.oasis.opendocument.text",
    "application/vnd.oasis.opendocument.spreadsheet",
    "application/vnd.oasis.opendocument.presentation",
    "audio/mpeg",
    "audio/mp4",
];

fn doc_mime(name: &str) -> Option<&'static str> {
    let ext = name.rsplit_once('.')?.1.to_ascii_lowercase();
    Some(match ext.as_str() {
        "pdf" => "application/pdf",
        "txt" | "text" | "log" => "text/plain",
        "csv" => "text/csv",
        "rtf" => "application/rtf",
        "json" => "application/json",
        "zip" => "application/zip",
        "doc" => "application/msword",
        "xls" => "application/vnd.ms-excel",
        "ppt" => "application/vnd.ms-powerpoint",
        "docx" => "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
        "xlsx" => "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        "pptx" => "application/vnd.openxmlformats-officedocument.presentationml.presentation",
        "odt" => "application/vnd.oasis.opendocument.text",
        "ods" => "application/vnd.oasis.opendocument.spreadsheet",
        "odp" => "application/vnd.oasis.opendocument.presentation",
        "mp3" => "audio/mpeg",
        "m4a" => "audio/mp4",
        _ => return None,
    })
}

/// O tipo a declarar: o do servidor da Apple, se estiver na lista permitida; senão o da
/// extensão, se estiver nela; senão `application/octet-stream`.
fn drive_mime(upstream: Option<&str>, name: &str) -> &'static str {
    let allowed = |m: &str| {
        MIME_ALLOWED
            .iter()
            .chain(DOC_MIME)
            .copied()
            .find(|a| *a == m)
    };
    let declared =
        upstream.and_then(|u| allowed(u.split(';').next()?.trim().to_ascii_lowercase().as_str()));
    let own = ext_mime(name).or_else(|| doc_mime(name)).and_then(allowed);
    declared.or(own).unwrap_or("application/octet-stream")
}

/// O nome para o `Content-Disposition`: sanitizado, ou `arquivo-<final do id>`.
fn download_name(item: &DriveItem) -> String {
    sanitize_filename(&item.display_name()).unwrap_or_else(|| {
        let tail = item.drivewsid.rsplit("::").next().unwrap_or("");
        format!("arquivo-{}", name_part(tail))
    })
}

pub async fn download(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Result<Response, ApiError> {
    check_drive_id(&id)?;
    let epoch = st.book.epoch();
    let (lib, _, _) = open_drive(&st, &headers).await?;
    let recent = {
        let r = st.drive.recent.lock().unwrap_or_else(|p| p.into_inner());
        (r.0 == epoch).then(|| r.1.get(&id).cloned()).flatten()
    };
    let item = blocking(move || {
        // Um recente que a cópia local não tem sai da última lista de Recentes.
        let it = lib
            .drive_item(&id)
            .map_err(crate::server::internal)?
            .or(recent)
            .ok_or_else(|| err(StatusCode::NOT_FOUND, "not_found"))?;
        if it.is_container() {
            return Err(err(StatusCode::BAD_REQUEST, "bad_query"));
        }
        Ok(it)
    })
    .await?;
    // Só a sintaxe é conferida aqui; a Apple decide se a faixa cabe no arquivo.
    let spec = match parse_range(headers.get(header::RANGE)) {
        RangeReq::Unsatisfiable => return Ok(range_not_satisfiable(None)),
        RangeReq::Whole => None,
        RangeReq::Slice(s) => Some(s),
    };
    let name = download_name(&item);
    let disp = content_disposition(&name);
    let (http, url) = st.drive.source.link(item).await?;
    // Logout durante a consulta: o fluxo nem chega a abrir.
    if st.book.epoch() != epoch {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    let up = get_upstream(&http, &url, spec.map(Spec::header).as_deref()).await?;
    let mime = drive_mime(
        up.headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        &name,
    );
    respond_stream(up, spec, mime, &disp).await
}

// ---- cota ---------------------------------------------------------------------------------

/// Uso e total do iCloud da conta (o que o icloud.com mostra). Não é dado da biblioteca: só
/// pede a empresa dona e a sessão conectada, sem o marcador de primeiro sync.
pub async fn storage(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    // Anotada antes de conferir a dona: um logout daqui em diante invalida a resposta.
    let epoch = st.book.epoch();
    {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
    }
    let s = tokio::time::timeout(STORAGE_DEADLINE, st.drive.source.storage())
        .await
        .map_err(|_| err(StatusCode::GATEWAY_TIMEOUT, "apple_timeout"))??;
    if st.book.epoch() != epoch {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    Ok(Json(
        json!({ "usedBytes": s.used_bytes, "totalBytes": s.total_bytes }),
    ))
}

// ---- Recentes e Apagados recentemente (listas vivas, sem cópia local) ---------------------

const LIVE_DEADLINE: Duration = Duration::from_secs(30);

/// Os arquivos abertos por último, na ordem da Apple (mais recente primeiro). Os itens ficam
/// guardados em memória (com a época) para o download de um recente que a cópia não tem.
pub async fn recents_list(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let epoch = st.book.epoch();
    open_drive(&st, &headers).await?;
    let list = tokio::time::timeout(LIVE_DEADLINE, st.drive.source.recents())
        .await
        .map_err(|_| err(StatusCode::GATEWAY_TIMEOUT, "apple_timeout"))??;
    if st.book.epoch() != epoch {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    let files: Vec<RecentItem> = list
        .into_iter()
        .filter(|r| !r.item.is_container() && check_drive_id(&r.item.drivewsid).is_ok())
        .collect();
    *st.drive.recent.lock().unwrap_or_else(|p| p.into_inner()) = (
        epoch,
        files
            .iter()
            .map(|r| (r.item.drivewsid.clone(), r.item.clone()))
            .collect(),
    );
    let items: Vec<Value> = files
        .iter()
        .map(|r| {
            let mut v = item_json(&r.item);
            v["openedAt"] = json!(r.opened_at.map(iso));
            v
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

/// O que está nos Apagados recentemente, com a data em que a Apple apaga de vez.
pub async fn trash_list(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let epoch = st.book.epoch();
    open_drive(&st, &headers).await?;
    let list = tokio::time::timeout(LIVE_DEADLINE, st.drive.source.trash_list())
        .await
        .map_err(|_| err(StatusCode::GATEWAY_TIMEOUT, "apple_timeout"))??;
    if st.book.epoch() != epoch {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    let items: Vec<Value> = list
        .iter()
        .filter(|t| check_drive_id(&t.item.drivewsid).is_ok())
        .map(|t| {
            let mut v = item_json(&t.item);
            v["expiresAt"] = json!(t.expires_at.map(iso));
            v
        })
        .collect();
    Ok(Json(json!({ "items": items })))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::reminders_api::Clock;
    use crate::server::router_with_deps;
    use crate::sync::synced_key;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use axum::Router;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};
    use std::sync::Mutex as StdMutex;
    use tower::ServiceExt;

    pub(crate) const TOKEN: &str = "t0123456789abcdef0123456789abcdef";
    pub(crate) const T0: i64 = 1_700_000_000;

    fn orig_bytes() -> Vec<u8> {
        (0..1000u32).map(|i| (i % 251) as u8).collect()
    }

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bridge-drive-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    pub(crate) fn it(
        id: &str,
        name: &str,
        ext: Option<&str>,
        kind: &str,
        size: Option<i64>,
    ) -> DriveItem {
        DriveItem {
            drivewsid: id.into(),
            parent_id: None,
            name: name.into(),
            extension: ext.map(str::to_string),
            kind: kind.into(),
            size,
            child_count: None,
            created_at: None,
            modified_at: Some(1_701_000_000),
            etag: Some(format!("e-{id}")),
            share: None,
        }
    }

    // ---- servidor HTTP falso em 127.0.0.1 (porta efêmera), sem rede externa ----

    pub(crate) struct Server {
        base: String,
        /// Quantas vezes `/orig` foi pedido (o corpo do arquivo).
        hits: Arc<AtomicUsize>,
    }

    impl Server {
        fn start() -> Server {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let hits = Arc::new(AtomicUsize::new(0));
            let h = hits.clone();
            std::thread::spawn(move || {
                for conn in listener.incoming() {
                    let Ok(conn) = conn else { break };
                    let h = h.clone();
                    std::thread::spawn(move || Self::handle(conn, &h));
                }
            });
            Server { base, hits }
        }

        fn handle(mut s: std::net::TcpStream, hits: &AtomicUsize) {
            let mut buf = Vec::new();
            let mut chunk = [0u8; 1024];
            while !buf.windows(4).any(|w| w == b"\r\n\r\n") && buf.len() < 8192 {
                match s.read(&mut chunk) {
                    Ok(0) | Err(_) => return,
                    Ok(n) => buf.extend_from_slice(&chunk[..n]),
                }
            }
            let text = String::from_utf8_lossy(&buf).into_owned();
            let path = text.split_whitespace().nth(1).unwrap_or("").to_string();
            let range = text.lines().find_map(|l| {
                l.to_ascii_lowercase()
                    .starts_with("range:")
                    .then(|| l[6..].trim().to_string())
            });
            let head = |status: &str, ctype: &str, len: usize, extra: &str| {
                format!("HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {len}\r\n{extra}Connection: close\r\n\r\n")
            };
            let all = orig_bytes();
            let total = all.len();
            match path.as_str() {
                // Apple que honra o `Range`.
                "/orig" => {
                    hits.fetch_add(1, Ordering::SeqCst);
                    if let Some(r) = &range {
                        let spec = r.trim_start_matches("bytes=");
                        let (a, b) = spec.split_once('-').unwrap_or(("", ""));
                        let (start, end) = if a.is_empty() {
                            let n: usize = b.parse().unwrap_or(0);
                            (total.saturating_sub(n), total - 1)
                        } else {
                            (
                                a.parse().unwrap_or(0),
                                b.parse().unwrap_or(total - 1).min(total - 1),
                            )
                        };
                        if start >= total {
                            let h = head(
                                "416 Range Not Satisfiable",
                                "text/plain",
                                0,
                                &format!("Content-Range: bytes */{total}\r\n"),
                            );
                            let _ = s.write_all(h.as_bytes());
                            return;
                        }
                        let body = &all[start..=end];
                        let h = head(
                            "206 Partial Content",
                            "application/octet-stream",
                            body.len(),
                            &format!("Content-Range: bytes {start}-{end}/{total}\r\n"),
                        );
                        let _ = s.write_all(h.as_bytes());
                        let _ = s.write_all(body);
                    } else {
                        let _ = s.write_all(
                            head("200 OK", "application/octet-stream", total, "").as_bytes(),
                        );
                        let _ = s.write_all(&all);
                    }
                }
                // Apple que ignora o `Range`.
                "/origno" => {
                    let _ = s.write_all(
                        head("200 OK", "application/octet-stream", total, "").as_bytes(),
                    );
                    let _ = s.write_all(&all);
                }
                "/ctpdf" => {
                    let _ = s.write_all(head("200 OK", "application/pdf", 5, "").as_bytes());
                    let _ = s.write_all(b"%PDF-");
                }
                "/cthtml" => {
                    let _ =
                        s.write_all(head("200 OK", "text/html; charset=utf-8", 5, "").as_bytes());
                    let _ = s.write_all(b"<html");
                }
                _ => {
                    let _ = s.write_all(head("404 Not Found", "text/plain", 0, "").as_bytes());
                }
            }
        }
    }

    pub(crate) enum Script {
        Items(Vec<DriveItem>),
        Gone,
        Down,
    }

    /// O que a próxima escrita do falso faz.
    #[derive(Clone, Copy)]
    pub(crate) enum Mode {
        /// Sem resposta e sem efeito.
        LostBefore,
        /// Feita na "Apple", mas a resposta se perdeu.
        LostAfter,
        Refused,
    }

    pub(crate) struct FakeDrive {
        pub(crate) server: Server,
        scripts: StdMutex<HashMap<String, Script>>,
        calls: StdMutex<Vec<String>>,
        pub(crate) links: AtomicUsize,
        inflight: AtomicUsize,
        max_inflight: AtomicUsize,
        gate: Option<Arc<Semaphore>>,
        /// Segura `link` (a consulta do endereço) até o teste liberar.
        link_gate: StdMutex<Option<Arc<Semaphore>>>,
        storage_calls: AtomicUsize,
        /// Modos das próximas escritas, em ordem (sem modo: dá certo).
        pub(crate) modes: StdMutex<Vec<Mode>>,
        /// Escritas pedidas ("verbo id").
        pub(crate) writes: StdMutex<Vec<String>>,
        /// Segura as escritas até o teste liberar.
        pub(crate) write_hold: StdMutex<Option<Arc<Semaphore>>>,
        next_id: AtomicUsize,
        /// De onde saiu cada item apagado: a lista dos Apagados o mostra sob `TRASH_ROOT`.
        origins: StdMutex<HashMap<String, String>>,
    }

    impl FakeDrive {
        pub(crate) fn script(&self, folder: &str, s: Script) {
            self.scripts.lock().unwrap().insert(folder.into(), s);
        }
        pub(crate) fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
        pub(crate) fn writes(&self) -> Vec<String> {
            self.writes.lock().unwrap().clone()
        }
        pub(crate) fn items_of(&self, folder: &str) -> Vec<DriveItem> {
            match self.scripts.lock().unwrap().get(folder) {
                Some(Script::Items(v)) => v.clone(),
                _ => Vec::new(),
            }
        }
        pub(crate) fn edit(&self, folder: &str, f: impl FnOnce(&mut Vec<DriveItem>)) {
            let mut v = self.items_of(folder);
            f(&mut v);
            self.script(folder, Script::Items(v));
        }
        /// A "Apple" igual à cópia semeada pelo `rig`.
        pub(crate) fn mirror(&self) {
            self.script(ROOT, Script::Items(root_seed()));
            self.script(
                "F::zebra",
                Script::Items(vec![it("F::z2", "Dentro", None, "FOLDER", None)]),
            );
            self.script(
                "F::z2",
                Script::Items(vec![it("FILE::deep", "fundo", Some("md"), "FILE", Some(1))]),
            );
        }
        /// Anota a escrita, espera o teste (se ele segurar) e diz o modo dela.
        async fn begin(&self, what: String) -> Option<Mode> {
            self.writes.lock().unwrap().push(what);
            let hold = self.write_hold.lock().unwrap().clone();
            if let Some(g) = hold {
                g.acquire().await.unwrap().forget();
            }
            let mut m = self.modes.lock().unwrap();
            (!m.is_empty()).then(|| m.remove(0))
        }
        fn finish<T>(mode: Option<Mode>, apply: impl FnOnce() -> T) -> Result<T, WriteError> {
            match mode {
                Some(Mode::LostBefore) => Err(WriteError::Lost),
                Some(Mode::Refused) => Err(WriteError::Refused),
                Some(Mode::LostAfter) => {
                    apply();
                    Err(WriteError::Lost)
                }
                None => Ok(apply()),
            }
        }
        async fn wait_inflight(&self, n: usize) {
            for _ in 0..400 {
                if self.inflight.load(Ordering::SeqCst) >= n {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            panic!("a busca não começou");
        }
    }

    impl DriveSource for FakeDrive {
        fn list(&self, folder: String) -> BoxFut<'_, Result<Vec<DriveItem>, ListError>> {
            Box::pin(async move {
                self.calls.lock().unwrap().push(folder.clone());
                let now = self.inflight.fetch_add(1, Ordering::SeqCst) + 1;
                self.max_inflight.fetch_max(now, Ordering::SeqCst);
                if let Some(g) = &self.gate {
                    g.acquire().await.unwrap().forget();
                }
                self.inflight.fetch_sub(1, Ordering::SeqCst);
                match self.scripts.lock().unwrap().get(&folder) {
                    Some(Script::Items(v)) => Ok(v.clone()),
                    Some(Script::Gone) => Err(ListError::Gone),
                    Some(Script::Down) => {
                        Err(ListError::Api(StatusCode::BAD_GATEWAY, "apple_unreachable"))
                    }
                    None => Ok(vec![]),
                }
            })
        }

        fn link(&self, item: DriveItem) -> BoxFut<'_, Result<(reqwest::Client, String), ApiError>> {
            Box::pin(async move {
                self.links.fetch_add(1, Ordering::SeqCst);
                let hold = self.link_gate.lock().unwrap().clone();
                if let Some(g) = hold {
                    g.acquire().await.unwrap().forget();
                }
                let path = match item.drivewsid.as_str() {
                    "FILE::pdf" => "/ctpdf",
                    "FILE::html" => "/cthtml",
                    "FILE::norange" => "/origno",
                    _ => "/orig",
                };
                let http = reqwest::Client::builder().no_proxy().build().unwrap();
                Ok((http, format!("{}{path}", self.server.base)))
            })
        }

        fn storage(&self) -> BoxFut<'_, Result<Storage, ApiError>> {
            Box::pin(async move {
                self.storage_calls.fetch_add(1, Ordering::SeqCst);
                let hold = self.link_gate.lock().unwrap().clone();
                if let Some(g) = hold {
                    g.acquire().await.unwrap().forget();
                }
                Ok(Storage {
                    used_bytes: 5,
                    total_bytes: 10,
                    kinds: vec![],
                    full: false,
                    almost_full: false,
                })
            })
        }

        fn recents(&self) -> BoxFut<'_, Result<Vec<RecentItem>, ApiError>> {
            Box::pin(async move {
                Ok(self
                    .items_of("RECENTS")
                    .into_iter()
                    .map(|item| RecentItem {
                        item,
                        opened_at: Some(T0),
                    })
                    .collect())
            })
        }

        fn trash_list(&self) -> BoxFut<'_, Result<Vec<TrashItem>, ApiError>> {
            Box::pin(async move {
                Ok(self
                    .items_of(quince_icloud::drive::TRASH)
                    .into_iter()
                    .map(|item| TrashItem {
                        item,
                        expires_at: Some(T0 + 30 * 86_400),
                        restore_path: None,
                    })
                    .collect())
            })
        }

        fn create_folder(
            &self,
            parent: String,
            name: String,
        ) -> BoxFut<'_, Result<DriveItem, WriteError>> {
            Box::pin(async move {
                let mode = self.begin(format!("create {parent} {name}")).await;
                Self::finish(mode, || {
                    let n = self.next_id.fetch_add(1, Ordering::SeqCst);
                    let mut item = it(&format!("F::novo{n}"), &name, None, "FOLDER", None);
                    item.parent_id = Some(parent.clone());
                    self.edit(&parent, |v| v.push(item.clone()));
                    item
                })
            })
        }

        fn rename(&self, item: DriveItem, name: String) -> BoxFut<'_, Result<(), WriteError>> {
            Box::pin(async move {
                let mode = self.begin(format!("rename {}", item.drivewsid)).await;
                Self::finish(mode, || {
                    let parent = item.parent_id.clone().unwrap_or(ROOT.into());
                    self.edit(&parent, |v| {
                        if let Some(i) = v.iter_mut().find(|i| i.drivewsid == item.drivewsid) {
                            let ext = i.extension.clone().map(|e| format!(".{e}"));
                            i.name = match ext {
                                Some(e) if name.ends_with(&e) => name[..name.len() - e.len()].into(),
                                _ => name.clone(),
                            };
                            i.etag = i.etag.as_ref().map(|e| format!("{e}+"));
                        }
                    });
                })
            })
        }

        fn move_to(&self, item: DriveItem, dest: String) -> BoxFut<'_, Result<(), WriteError>> {
            Box::pin(async move {
                let mode = self.begin(format!("move {} {dest}", item.drivewsid)).await;
                Self::finish(mode, || {
                    let parent = item.parent_id.clone().unwrap_or(ROOT.into());
                    self.edit(&parent, |v| v.retain(|i| i.drivewsid != item.drivewsid));
                    let mut moved = item.clone();
                    moved.parent_id = Some(dest.clone());
                    self.edit(&dest, |v| v.push(moved));
                })
            })
        }

        fn trash(
            &self,
            item: DriveItem,
            shown: Vec<DriveItem>,
        ) -> BoxFut<'_, Result<Removed, WriteError>> {
            Box::pin(async move {
                let mode = self.begin(format!("trash {}", item.drivewsid)).await;
                let parent = item.parent_id.clone().unwrap_or(ROOT.into());
                // Como `delete_as_shown`: some já → feito; pasta de outra versão → `Changed`;
                // arquivo de outra versão → a Apple recusa.
                let Some(current) = self
                    .items_of(&parent)
                    .into_iter()
                    .find(|i| i.drivewsid == item.drivewsid)
                else {
                    return Ok(Removed::Done);
                };
                if current.etag != item.etag {
                    if item.is_container() {
                        let now = self.items_of(&item.drivewsid);
                        return Ok(Removed::Changed(quince_icloud::drive::folder_now(
                            &shown,
                            &now,
                            current.etag,
                        )));
                    }
                    return Err(WriteError::Refused);
                }
                Self::finish(mode, || {
                    self.edit(&parent, |v| v.retain(|i| i.drivewsid != item.drivewsid));
                    self.origins.lock().unwrap().insert(item.drivewsid.clone(), parent.clone());
                    let mut gone = current.clone();
                    gone.parent_id = Some(quince_icloud::drive::TRASH.into());
                    self.edit(quince_icloud::drive::TRASH, |v| v.push(gone));
                    Removed::Done
                })
            })
        }

        fn put_back(&self, item: DriveItem) -> BoxFut<'_, Result<(), WriteError>> {
            Box::pin(async move {
                let mode = self.begin(format!("restore {}", item.drivewsid)).await;
                Self::finish(mode, || {
                    self.edit(quince_icloud::drive::TRASH, |v| {
                        v.retain(|i| i.drivewsid != item.drivewsid)
                    });
                    let parent = self
                        .origins
                        .lock()
                        .unwrap()
                        .remove(&item.drivewsid)
                        .unwrap_or(ROOT.into());
                    let mut back = item.clone();
                    back.parent_id = Some(parent.clone());
                    self.edit(&parent, |v| v.push(back));
                })
            })
        }

        fn upload(
            &self,
            folder: String,
            path: PathBuf,
        ) -> BoxFut<'_, Result<DriveItem, WriteError>> {
            Box::pin(async move {
                let name = path.file_name().unwrap().to_str().unwrap().to_string();
                let size = std::fs::metadata(&path).unwrap().len() as i64;
                let mode = self.begin(format!("upload {folder} {name}")).await;
                Self::finish(mode, || {
                    let n = self.next_id.fetch_add(1, Ordering::SeqCst);
                    // Como a Apple (`allow_conflict`): nome ocupado vira "nome 2".
                    let taken = self
                        .items_of(&folder)
                        .iter()
                        .any(|i| i.display_name() == name);
                    let shown = if taken { format!("{name} 2") } else { name.clone() };
                    let (base, ext) = match shown.rsplit_once('.') {
                        Some((b, e)) if !b.is_empty() => (b.to_string(), Some(e)),
                        _ => (shown.clone(), None),
                    };
                    let mut item = it(&format!("FILE::up{n}"), &base, ext, "FILE", Some(size));
                    item.parent_id = Some(folder.clone());
                    self.edit(&folder, |v| v.push(item.clone()));
                    // Como a Apple: a pasta que recebeu o arquivo ganha etag novo onde é listada.
                    let holders: Vec<String> = self.scripts.lock().unwrap().keys().cloned().collect();
                    for h in holders {
                        self.edit(&h, |v| {
                            for i in v.iter_mut().filter(|i| i.drivewsid == folder) {
                                i.etag = i.etag.as_ref().map(|e| format!("{e}+"));
                            }
                        });
                    }
                    item
                })
            })
        }
    }

    pub(crate) struct Rig {
        pub(crate) app: Router,
        pub(crate) dir: PathBuf,
        pub(crate) book: Arc<SyncBook>,
        pub(crate) fake: Arc<FakeDrive>,
        pub(crate) clock: Arc<AtomicI64>,
        pub(crate) deps: Arc<DriveDeps>,
    }

    /// O que o `rig` semeia na raiz.
    pub(crate) fn root_seed() -> Vec<DriveItem> {
        vec![
            it("F::zebra", "Zebra", None, "FOLDER", None),
            it("F::abaco", "Ábaco", None, "FOLDER", None),
            it("F::album", "álbum", None, "APP_LIBRARY", None),
            it("F::bola", "bola", None, "FOLDER", None),
            it("F::c0", "c0", None, "FOLDER", None),
            it("F::c1", "c1", None, "FOLDER", None),
            it("F::c2", "c2", None, "FOLDER", None),
            it("F::c3", "c3", None, "FOLDER", None),
            it("F::c4", "c4", None, "FOLDER", None),
            it("F::c5", "c5", None, "FOLDER", None),
            it("FILE::z", "dup", None, "FILE", Some(3)),
            it("FILE::a", "dup", None, "FILE", Some(1000)),
            it("FILE::pdf", "relatório", Some("pdf"), "FILE", Some(5)),
            it("FILE::html", "página", Some("html"), "FILE", Some(5)),
            it("FILE::norange", "n", Some("bin"), "FILE", Some(1000)),
            it("FILE::notas", "notas", Some("txt"), "FILE", Some(1000)),
            it(
                "FILE::hostile",
                "x\"\r\nSet-Cookie: a/../b",
                Some("txt"),
                "FILE",
                Some(1000),
            ),
        ]
    }

    fn rig_with(name: &str, synced: bool, gate: Option<Arc<Semaphore>>) -> Rig {
        rig_full(name, synced, gate, true)
    }

    fn rig_full(name: &str, synced: bool, gate: Option<Arc<Semaphore>>, offered: bool) -> Rig {
        let dir = temp_dir(name);
        std::fs::write(
            dir.join("session.json"),
            if offered {
                r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st","webservices":{"drivews":{"url":"https://p1-drivews.icloud.com"}}}"#
            } else {
                r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st"}"#
            },
        )
        .unwrap();
        std::fs::write(dir.join("owner"), "1").unwrap();
        let engine = Engine::open(&dir, None).unwrap();
        if synced {
            let lib_dir = engine.library_dir().expect("dsid no session.json");
            let mut lib = Library::open(&lib_dir).unwrap();
            lib.put_drive_children(ROOT, &root_seed())
            .unwrap();
            lib.put_drive_children("F::zebra", &[it("F::z2", "Dentro", None, "FOLDER", None)])
                .unwrap();
            lib.put_drive_children(
                "F::z2",
                &[it("FILE::deep", "fundo", Some("md"), "FILE", Some(1))],
            )
            .unwrap();
            lib.set_state(&fetched_key(ROOT), &T0.to_string()).unwrap();
            lib.set_state(&fetched_key("F::zebra"), &T0.to_string())
                .unwrap();
            lib.set_state(&fetched_key("F::z2"), &T0.to_string())
                .unwrap();
            lib.set_state(&synced_key(SERVICE), "2023-11-14T22:13:20Z")
                .unwrap();
            // Conta no dono: sem isso `pass::owned` recusa a gravação sob demanda.
            lib.set_state(
                quince_sync::queue::ACCOUNT_KEY,
                lib_dir.file_name().unwrap().to_str().unwrap(),
            )
            .unwrap();
        }
        let fake = Arc::new(FakeDrive {
            server: Server::start(),
            scripts: StdMutex::new(HashMap::new()),
            calls: StdMutex::new(Vec::new()),
            links: AtomicUsize::new(0),
            inflight: AtomicUsize::new(0),
            max_inflight: AtomicUsize::new(0),
            gate,
            link_gate: StdMutex::new(None),
            storage_calls: AtomicUsize::new(0),
            modes: StdMutex::new(Vec::new()),
            writes: StdMutex::new(Vec::new()),
            write_hold: StdMutex::new(None),
            next_id: AtomicUsize::new(1),
            origins: StdMutex::new(HashMap::new()),
        });
        let clock = Arc::new(AtomicI64::new(T0));
        let c2 = clock.clone();
        let deps = Arc::new(DriveDeps::new(
            fake.clone(),
            Arc::new(move || c2.load(Ordering::SeqCst)),
        ));
        let book = Arc::new(SyncBook::open(&dir, 900));
        let engine = Arc::new(Mutex::new(engine));
        let photos = Arc::new(crate::photos_api::PhotosDeps::production(engine.clone()));
        let app = router_with_deps(
            engine,
            book.clone(),
            TOKEN.into(),
            Clock::fixed(T0, 0),
            photos,
            deps.clone(),
        );
        Rig {
            app,
            dir,
            book,
            fake,
            clock,
            deps,
        }
    }

    pub(crate) fn rig(name: &str, synced: bool) -> Rig {
        rig_with(name, synced, None)
    }

    pub(crate) async fn call(app: &Router, uri: &str, company: &str, range: Option<&str>) -> Response {
        let mut b = HttpRequest::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company);
        if let Some(r) = range {
            b = b.header("range", r);
        }
        app.clone()
            .oneshot(b.body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    pub(crate) async fn json_of(res: Response) -> (StatusCode, Value) {
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap();
        (
            status,
            serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        )
    }

    pub(crate) async fn get(app: &Router, uri: &str) -> (StatusCode, Value) {
        json_of(call(app, uri, "1", None).await).await
    }

    pub(crate) fn ids(v: &Value) -> Vec<String> {
        v["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["id"].as_str().unwrap().to_string())
            .collect()
    }

    pub(crate) fn reader(r: &Rig) -> Library {
        let engine = Engine::open(&r.dir, None).unwrap();
        Library::open_reader(&engine.library_dir().unwrap()).unwrap()
    }

    // ---- listas ----

    #[tokio::test]
    async fn list_orders_folders_first_by_folded_name_then_id_and_shapes_items() {
        let r = rig("order", true);
        let (st, v) = get(&r.app, "/drive/items").await;
        assert_eq!(st, StatusCode::OK);
        // Pastas: sem acento nem caixa (Ábaco < álbum < bola < c0..c5 < Zebra); arquivos:
        // "dup" duas vezes desempata pelo id, depois n, notas, página, relatório e o hostil.
        let order = ids(&v);
        assert_eq!(&order[..4], ["F::abaco", "F::album", "F::bola", "F::c0"]);
        assert_eq!(order[9], "F::zebra");
        assert_eq!(&order[10..12], ["FILE::a", "FILE::z"]);
        assert!(v.get("stale").is_none());
        assert_eq!(v["path"], json!([{ "id": "root", "name": "iCloud Drive" }]));
        let file = v["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == "FILE::pdf")
            .unwrap();
        assert_eq!(
            file,
            &json!({ "id": "FILE::pdf", "name": "relatório.pdf", "kind": "file", "size": 5, "modifiedAt": "2023-11-26T12:00:00Z", "ext": "pdf", "etag": "e-FILE::pdf" })
        );
        let lib = v["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == "F::album")
            .unwrap();
        assert_eq!(lib["kind"], "folder");
        assert!(lib["size"].is_null() && lib["ext"].is_null());
        assert!(r.fake.calls().is_empty(), "fresco: nenhuma busca");
    }

    #[tokio::test]
    async fn path_is_the_trail_from_root() {
        let r = rig("path", true);
        let (st, v) = get(&r.app, "/drive/items?parent=F::z2").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ids(&v), ["FILE::deep"]);
        assert_eq!(
            v["path"],
            json!([{ "id": "root", "name": "iCloud Drive" }, { "id": "F::zebra", "name": "Zebra" }, { "id": "F::z2", "name": "Dentro" }])
        );
        // `parent=root` e o id real da raiz são a mesma pasta.
        let (_, a) = get(&r.app, "/drive/items?parent=root").await;
        let (_, b) = get(&r.app, &format!("/drive/items?parent={ROOT}")).await;
        assert_eq!(a, b);
    }

    #[tokio::test]
    async fn a_folder_is_fetched_when_never_fetched_or_older_than_ten_minutes() {
        let r = rig("fresh", true);
        // Nunca buscada (a linha existe, o marcador não): busca e grava.
        r.fake.script(
            "F::bola",
            Script::Items(vec![it("FILE::b1", "b1", Some("txt"), "FILE", Some(1))]),
        );
        let (st, v) = get(&r.app, "/drive/items?parent=F::bola").await;
        assert_eq!(
            (st, ids(&v)),
            (StatusCode::OK, vec!["FILE::b1".to_string()])
        );
        assert_eq!(r.fake.calls(), ["F::bola"]);
        assert_eq!(fetched_at(&reader(&r), "F::bola"), Some(T0));
        // Logo depois: do banco.
        get(&r.app, "/drive/items?parent=F::bola").await;
        assert_eq!(r.fake.calls().len(), 1);
        // A raiz foi buscada em T0: aos 9 min 59 s ainda vale, aos 10 min não.
        r.clock.store(T0 + 599, Ordering::SeqCst);
        get(&r.app, "/drive/items").await;
        assert_eq!(r.fake.calls().len(), 1);
        r.fake.script(
            ROOT,
            Script::Items(vec![it("FILE::novo", "novo", Some("txt"), "FILE", Some(1))]),
        );
        r.clock.store(T0 + 600, Ordering::SeqCst);
        let (_, v) = get(&r.app, "/drive/items").await;
        assert_eq!(ids(&v), ["FILE::novo"]);
        assert_eq!(r.fake.calls(), ["F::bola", ROOT]);
        assert_eq!(fetched_at(&reader(&r), ROOT), Some(T0 + 600));
        get(&r.app, "/drive/items").await;
        assert_eq!(r.fake.calls().len(), 2, "recém-buscada: do banco");
    }

    #[tokio::test]
    async fn a_failed_fetch_serves_the_cache_as_stale_or_a_fixed_error() {
        let r = rig("stale", true);
        r.fake.script(ROOT, Script::Down);
        r.clock.store(T0 + 601, Ordering::SeqCst);
        let (st, v) = get(&r.app, "/drive/items").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["stale"], true);
        assert_eq!(ids(&v).len(), 17);
        assert_eq!(r.fake.calls().len(), 1);
        // Sem cache da pasta: erro fixo, sem texto da Apple nem endereço.
        r.fake.script("F::bola", Script::Down);
        let (st, v) = get(&r.app, "/drive/items?parent=F::bola").await;
        assert_eq!(
            (st, v["error"].clone(), v["detail"].clone()),
            (
                StatusCode::BAD_GATEWAY,
                json!("apple_unreachable"),
                json!("")
            )
        );
        // Pasta que a Apple diz não existir mais: 404, e nada é apagado da cópia.
        r.fake.script("F::zebra", Script::Gone);
        r.clock.store(T0 + 5000, Ordering::SeqCst);
        let (st, v) = get(&r.app, "/drive/items?parent=F::zebra").await;
        assert_eq!(
            (st, v["error"].clone()),
            (StatusCode::NOT_FOUND, json!("not_found"))
        );
        assert!(reader(&r).drive_item("F::zebra").unwrap().is_some());
        assert!(reader(&r).drive_item("F::z2").unwrap().is_some());
        assert!(fetched_at(&reader(&r), "F::z2").is_some());
    }

    #[tokio::test]
    async fn a_failed_fetch_backs_off_for_45_seconds_serving_the_cache() {
        let r = rig("backoff", true);
        r.fake.script(ROOT, Script::Down);
        r.clock.store(T0 + 601, Ordering::SeqCst);
        assert_eq!(get(&r.app, "/drive/items").await.1["stale"], true);
        assert_eq!(r.fake.calls().len(), 1);
        r.clock.store(T0 + 601 + 44, Ordering::SeqCst);
        assert_eq!(get(&r.app, "/drive/items").await.1["stale"], true);
        assert_eq!(r.fake.calls().len(), 1, "em recuo: nada vai à Apple");
        r.clock.store(T0 + 601 + 45, Ordering::SeqCst);
        r.fake.script(
            ROOT,
            Script::Items(vec![it("FILE::novo", "novo", Some("txt"), "FILE", Some(1))]),
        );
        let (_, v) = get(&r.app, "/drive/items").await;
        assert_eq!(r.fake.calls().len(), 2);
        assert!(v.get("stale").is_none());
        assert_eq!(ids(&v), ["FILE::novo"]);
    }

    #[tokio::test]
    async fn a_folder_that_vanished_takes_its_subtree_and_markers_with_it() {
        let r = rig("vanish", true);
        r.fake.script(
            ROOT,
            Script::Items(vec![it("FILE::novo", "novo", Some("txt"), "FILE", Some(1))]),
        );
        r.clock.store(T0 + 601, Ordering::SeqCst);
        let (_, v) = get(&r.app, "/drive/items").await;
        assert_eq!(ids(&v), ["FILE::novo"]);
        let lib = reader(&r);
        for gone in ["F::zebra", "F::z2", "FILE::deep"] {
            assert!(lib.drive_item(gone).unwrap().is_none(), "{gone}");
        }
        assert_eq!(
            (fetched_at(&lib, "F::zebra"), fetched_at(&lib, "F::z2")),
            (None, None)
        );
        assert_eq!(fetched_at(&lib, ROOT), Some(T0 + 601));
    }

    #[tokio::test]
    async fn simultaneous_opens_of_one_folder_fetch_it_once() {
        let gate = Arc::new(Semaphore::new(0));
        let r = rig_with("flight", true, Some(gate.clone()));
        r.fake.script(
            "F::bola",
            Script::Items(vec![it("FILE::b1", "b1", Some("txt"), "FILE", Some(1))]),
        );
        let mut tasks = Vec::new();
        for _ in 0..2 {
            let app = r.app.clone();
            tasks.push(tokio::spawn(async move {
                json_of(call(&app, "/drive/items?parent=F::bola", "1", None).await).await
            }));
        }
        r.fake.wait_inflight(1).await;
        tokio::time::sleep(Duration::from_millis(200)).await;
        gate.add_permits(10);
        for t in tasks {
            let (st, v) = tokio::time::timeout(Duration::from_secs(10), t)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                (st, ids(&v)),
                (StatusCode::OK, vec!["FILE::b1".to_string()])
            );
        }
        assert_eq!(r.fake.calls(), ["F::bola"]);
    }

    #[tokio::test]
    async fn concurrent_fetches_are_capped() {
        let gate = Arc::new(Semaphore::new(0));
        let r = rig_with("cap", true, Some(gate.clone()));
        let mut tasks = Vec::new();
        for i in 0..6 {
            let app = r.app.clone();
            tasks.push(tokio::spawn(async move {
                get(&app, &format!("/drive/items?parent=F::c{i}")).await.0
            }));
        }
        r.fake.wait_inflight(FETCH_PERMITS).await;
        tokio::time::sleep(Duration::from_millis(250)).await;
        assert_eq!(r.fake.inflight.load(Ordering::SeqCst), FETCH_PERMITS);
        gate.add_permits(100);
        for t in tasks {
            assert_eq!(
                tokio::time::timeout(Duration::from_secs(10), t)
                    .await
                    .unwrap()
                    .unwrap(),
                StatusCode::OK
            );
        }
        assert_eq!(r.fake.calls().len(), 6);
        assert_eq!(r.fake.max_inflight.load(Ordering::SeqCst), FETCH_PERMITS);
    }

    #[tokio::test]
    async fn a_fetch_in_flight_when_logout_happens_stores_nothing_and_is_409() {
        let gate = Arc::new(Semaphore::new(0));
        let r = rig_with("logout", true, Some(gate.clone()));
        r.fake.script(
            "F::bola",
            Script::Items(vec![it("FILE::b1", "b1", Some("txt"), "FILE", Some(1))]),
        );
        let app = r.app.clone();
        let task = tokio::spawn(async move {
            json_of(call(&app, "/drive/items?parent=F::bola", "1", None).await).await
        });
        r.fake.wait_inflight(1).await;
        // O que o `/logout` faz: época nova, a trava, e a pasta das bibliotecas some.
        r.book.invalidate(Duration::from_millis(50)).await;
        {
            let _gate = r.deps.gate.lock().await;
            let engine = Engine::open(&r.dir, None).unwrap();
            let lib_dir = engine.library_dir().unwrap();
            let before = Library::open_reader(&lib_dir).unwrap();
            assert!(before.drive_children("F::bola").unwrap().is_empty());
            drop(before);
            std::fs::remove_dir_all(r.dir.join("libraries")).unwrap();
        }
        gate.add_permits(10);
        let (st, v) = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (st, v["error"].clone()),
            (StatusCode::CONFLICT, json!("not_synced"))
        );
        assert!(
            !r.dir.join("libraries").exists(),
            "a gravação recriou a biblioteca"
        );
    }

    #[test]
    fn writing_a_folder_never_creates_the_library_and_needs_its_owner() {
        let dir = temp_dir("nocreate");
        let lib_dir = dir.join("libraries").join("acct");
        let items = [it("FILE::x", "x", Some("txt"), "FILE", Some(1))];
        assert_eq!(
            write_folder(&lib_dir, ROOT, &items, T0).unwrap_err().1,
            "not_synced"
        );
        assert!(!dir.join("libraries").exists());
        // Biblioteca de outra conta (sem o dono marcado): recusa e não grava.
        let mut lib = Library::open(&lib_dir).unwrap();
        lib.set_state(quince_sync::queue::ACCOUNT_KEY, "outra")
            .unwrap();
        drop(lib);
        assert_eq!(
            write_folder(&lib_dir, ROOT, &items, T0).unwrap_err().1,
            "not_synced"
        );
        assert!(Library::open_reader(&lib_dir)
            .unwrap()
            .drive_children(ROOT)
            .unwrap()
            .is_empty());
        let mut lib = Library::open(&lib_dir).unwrap();
        lib.set_state(quince_sync::queue::ACCOUNT_KEY, "acct")
            .unwrap();
        drop(lib);
        write_folder(&lib_dir, ROOT, &items, T0).unwrap();
        let lib = Library::open_reader(&lib_dir).unwrap();
        assert_eq!(
            (
                lib.drive_children(ROOT).unwrap().len(),
                fetched_at(&lib, ROOT)
            ),
            (1, Some(T0))
        );
    }

    // ---- 409, isolamento e ids ----

    #[tokio::test]
    async fn not_synced_company_and_service_isolation() {
        let r = rig("gate", false);
        for uri in [
            "/drive/items",
            "/drive/items?parent=F::zebra",
            "/drive/items/FILE::a/download",
        ] {
            let (st, v) = get(&r.app, uri).await;
            assert_eq!(
                (st, v["error"].clone()),
                (StatusCode::CONFLICT, json!("not_synced")),
                "{uri}"
            );
        }
        assert!(r.fake.calls().is_empty() && r.fake.links.load(Ordering::SeqCst) == 0);
        // Marcador de outro serviço não libera o Drive.
        let engine = Engine::open(&r.dir, None).unwrap();
        let mut lib = Library::open(&engine.library_dir().unwrap()).unwrap();
        for s in ["notes", "reminders", "photos"] {
            lib.set_state(&synced_key(s), "x").unwrap();
        }
        drop(lib);
        assert_eq!(get(&r.app, "/drive/items").await.0, StatusCode::CONFLICT);
        // Outra empresa não lê nada, e sem token nem chega.
        let r = rig("gate2", true);
        for uri in [
            "/drive/items",
            "/drive/items/FILE::a/download",
            "/drive/storage",
        ] {
            let (st, v) = json_of(call(&r.app, uri, "2", None).await).await;
            assert_eq!(
                (st, v["error"].clone()),
                (StatusCode::FORBIDDEN, json!("not_owner")),
                "{uri}"
            );
        }
        let req = HttpRequest::builder()
            .uri("/drive/items")
            .header("x-company-id", "1")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            r.app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::UNAUTHORIZED
        );
    }

    #[tokio::test]
    async fn hostile_ids_never_reach_the_network() {
        let r = rig("ids", true);
        for uri in [
            "/drive/items?parent=a%2Fb",
            "/drive/items?parent=%2E%2E",
            "/drive/items?parent=a%5Cb",
            "/drive/items?parent=%00x",
            "/drive/items/%2E%2E/download",
            "/drive/items/a%2Fb/download",
            "/drive/items/a%5Cb/download",
            "/drive/items/%0Ax/download",
        ] {
            let (st, v) = get(&r.app, uri).await;
            assert_eq!(
                (st, v["error"].clone()),
                (StatusCode::BAD_REQUEST, json!("bad_id")),
                "{uri}"
            );
        }
        let long = "x".repeat(300);
        assert_eq!(
            get(&r.app, &format!("/drive/items?parent={long}")).await.0,
            StatusCode::BAD_REQUEST
        );
        assert_eq!(
            get(&r.app, &format!("/drive/items/{long}/download"))
                .await
                .0,
            StatusCode::BAD_REQUEST
        );
        // Id que a cópia nunca viu: 404 sem ir à Apple. Arquivo como pasta e pasta como
        // arquivo: 400.
        assert_eq!(
            get(&r.app, "/drive/items?parent=F::nunca").await.0,
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            get(&r.app, "/drive/items/FILE::nunca/download").await.0,
            StatusCode::NOT_FOUND
        );
        let (st, v) = get(&r.app, "/drive/items?parent=FILE::a").await;
        assert_eq!(
            (st, v["error"].clone()),
            (StatusCode::BAD_REQUEST, json!("bad_query"))
        );
        let (st, v) = get(&r.app, "/drive/items/F::zebra/download").await;
        assert_eq!(
            (st, v["error"].clone()),
            (StatusCode::BAD_REQUEST, json!("bad_query"))
        );
        let (st, v) = get(&r.app, "/drive/items?parent=a&parent=b&bogus").await;
        assert!(
            st == StatusCode::BAD_REQUEST || st == StatusCode::NOT_FOUND,
            "{st} {v}"
        );
        assert!(r.fake.calls().is_empty());
        assert_eq!(r.fake.links.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn id_check_rules() {
        assert!(check_drive_id("FILE::com.apple.CloudDocs::AB-12_x").is_ok());
        assert!(check_drive_id(&"x".repeat(256)).is_ok());
        for bad in [
            "",
            ".",
            "..",
            "a/b",
            "a\\b",
            "a\nb",
            "a\0b",
            &"x".repeat(257),
        ] {
            assert!(check_drive_id(bad).is_err(), "{bad:?}");
        }
    }

    // ---- download ----

    async fn body(res: Response) -> Vec<u8> {
        axum::body::to_bytes(res.into_body(), 1 << 20)
            .await
            .unwrap()
            .to_vec()
    }

    fn h(res: &Response, name: &str) -> Option<String> {
        res.headers()
            .get(name)
            .map(|v| v.to_str().unwrap().to_string())
    }

    #[tokio::test]
    async fn download_streams_whole_and_by_range() {
        let r = rig("dl", true);
        let all = orig_bytes();
        let res = call(&r.app, "/drive/items/FILE::a/download", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(
            h(&res, "content-type").as_deref(),
            Some("application/octet-stream")
        );
        assert_eq!(h(&res, "accept-ranges").as_deref(), Some("bytes"));
        assert_eq!(
            h(&res, "x-content-type-options").as_deref(),
            Some("nosniff")
        );
        assert_eq!(
            h(&res, "content-disposition").unwrap(),
            "attachment; filename=\"dup\"; filename*=UTF-8''dup"
        );
        assert_eq!(body(res).await, all);
        let res = call(
            &r.app,
            "/drive/items/FILE::a/download",
            "1",
            Some("bytes=100-199"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            h(&res, "content-range").as_deref(),
            Some("bytes 100-199/1000")
        );
        assert_eq!(body(res).await, all[100..200]);
        let res = call(
            &r.app,
            "/drive/items/FILE::a/download",
            "1",
            Some("bytes=-10"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(body(res).await, all[990..]);
        let res = call(
            &r.app,
            "/drive/items/FILE::a/download",
            "1",
            Some("bytes=5000-6000"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(h(&res, "content-range").as_deref(), Some("bytes */1000"));
        let res = call(
            &r.app,
            "/drive/items/FILE::a/download",
            "1",
            Some("bytes=abc"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        let res = call(
            &r.app,
            "/drive/items/FILE::a/download",
            "1",
            Some("bytes=0-1,5-6"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    }

    #[tokio::test]
    async fn download_slices_locally_when_apple_ignores_range() {
        let r = rig("dlno", true);
        let all = orig_bytes();
        let res = call(
            &r.app,
            "/drive/items/FILE::norange/download",
            "1",
            Some("bytes=100-199"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(
            h(&res, "content-range").as_deref(),
            Some("bytes 100-199/1000")
        );
        assert_eq!(h(&res, "content-length").as_deref(), Some("100"));
        assert_eq!(body(res).await, all[100..200]);
        let res = call(
            &r.app,
            "/drive/items/FILE::norange/download",
            "1",
            Some("bytes=995-"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(body(res).await, all[995..]);
        let res = call(
            &r.app,
            "/drive/items/FILE::norange/download",
            "1",
            Some("bytes=1000-"),
        )
        .await;
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(h(&res, "content-range").as_deref(), Some("bytes */1000"));
    }

    #[tokio::test]
    async fn download_names_are_sanitized_and_types_come_from_the_allowed_list() {
        let r = rig("dlname", true);
        let res = call(&r.app, "/drive/items/FILE::hostile/download", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        let disp = h(&res, "content-disposition").unwrap();
        assert_eq!(
            disp,
            "attachment; filename=\"b.txt\"; filename*=UTF-8''b.txt"
        );
        assert!(res.headers().get("set-cookie").is_none());
        // `.txt` pela extensão (a Apple disse octet-stream).
        assert_eq!(h(&res, "content-type").as_deref(), Some("text/plain"));
        // PDF declarado pela Apple e acento no nome.
        let res = call(&r.app, "/drive/items/FILE::pdf/download", "1", None).await;
        assert_eq!(h(&res, "content-type").as_deref(), Some("application/pdf"));
        assert_eq!(
            h(&res, "content-disposition").unwrap(),
            "attachment; filename=\"relat_rio.pdf\"; filename*=UTF-8''relat%C3%B3rio.pdf"
        );
        // HTML nunca é declarado como tal.
        let res = call(&r.app, "/drive/items/FILE::html/download", "1", None).await;
        assert_eq!(
            h(&res, "content-type").as_deref(),
            Some("application/octet-stream")
        );
        assert_eq!(body(res).await, b"<html");
        // Tipos do mapa de extensões e o que fica de fora.
        assert_eq!(
            drive_mime(None, "a.docx"),
            "application/vnd.openxmlformats-officedocument.wordprocessingml.document"
        );
        assert_eq!(
            drive_mime(None, "a.XLSX"),
            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
        );
        assert_eq!(drive_mime(None, "a.zip"), "application/zip");
        assert_eq!(drive_mime(None, "a.heic"), "image/heic");
        assert_eq!(drive_mime(None, "a.mp4"), "video/mp4");
        assert_eq!(drive_mime(None, "a.svg"), "application/octet-stream");
        assert_eq!(
            drive_mime(Some("text/html"), "a.html"),
            "application/octet-stream"
        );
        assert_eq!(
            drive_mime(Some("image/svg+xml"), "a.svg"),
            "application/octet-stream"
        );
        assert_eq!(
            drive_mime(Some("application/pdf; charset=x"), "sem-extensao"),
            "application/pdf"
        );
        assert_eq!(
            download_name(&it(
                "FILE::com.apple.CloudDocs::AB-1",
                "..",
                None,
                "FILE",
                None
            )),
            "arquivo-AB-1"
        );
    }

    #[tokio::test]
    async fn a_logout_during_the_link_lookup_stops_the_download() {
        let r = rig("dlepoch", true);
        let hold = Arc::new(Semaphore::new(0));
        *r.fake.link_gate.lock().unwrap() = Some(hold.clone());
        let app = r.app.clone();
        let task = tokio::spawn(async move {
            json_of(call(&app, "/drive/items/FILE::a/download", "1", None).await).await
        });
        for _ in 0..400 {
            if r.fake.links.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(
            r.fake.links.load(Ordering::SeqCst),
            1,
            "a consulta do endereço não começou"
        );
        r.book.invalidate(Duration::from_millis(10)).await;
        hold.add_permits(10);
        let (code, v) = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (code, v["error"].clone()),
            (StatusCode::CONFLICT, json!("not_synced"))
        );
        assert_eq!(
            r.fake.server.hits.load(Ordering::SeqCst),
            0,
            "o arquivo não foi pedido à Apple"
        );
    }

    #[tokio::test]
    async fn a_cancelled_write_keeps_the_logout_gate_until_it_finishes() {
        let r = rig("cancelwrite", true);
        r.fake.script(
            "F::bola",
            Script::Items(vec![it("FILE::b1", "b1", Some("txt"), "FILE", Some(1))]),
        );
        let engine = Engine::open(&r.dir, None).unwrap();
        let lib_dir = engine.library_dir().unwrap();
        // A escrita fica presa dentro da tarefa bloqueante (já com a trava) até o teste soltar.
        let entered = Arc::new(AtomicUsize::new(0));
        let release = Arc::new(std::sync::atomic::AtomicBool::new(false));
        {
            let (e, rl) = (entered.clone(), release.clone());
            *r.deps.before_write.lock().unwrap() = Some(Arc::new(move || {
                e.fetch_add(1, Ordering::SeqCst);
                while !rl.load(Ordering::SeqCst) {
                    std::thread::sleep(Duration::from_millis(5));
                }
            }));
        }
        let task = tokio::spawn(refresh(
            r.deps.clone(),
            r.book.clone(),
            r.book.epoch(),
            lib_dir.clone(),
            "F::bola".into(),
        ));
        for _ in 0..400 {
            if entered.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(entered.load(Ordering::SeqCst), 1, "a gravação não começou");
        // O cliente desconecta: o pedido é cancelado, mas a escrita segue com a trava.
        task.abort();
        let _ = task.await;
        let gate = r.deps.gate.clone();
        assert!(
            tokio::time::timeout(Duration::from_millis(300), gate.lock())
                .await
                .is_err(),
            "o logout passou por cima de uma escrita em curso"
        );
        release.store(true, Ordering::SeqCst);
        let _released = tokio::time::timeout(Duration::from_secs(10), r.deps.gate.lock())
            .await
            .expect("a trava nunca soltou");
        assert_eq!(
            reader(&r).drive_children("F::bola").unwrap().len(),
            1,
            "a escrita terminou"
        );
    }

    #[tokio::test]
    async fn a_cancelled_opener_leaves_no_flight_behind() {
        let gate = Arc::new(Semaphore::new(0));
        let r = rig_with("flightdrop", true, Some(gate.clone()));
        let app = r.app.clone();
        let task = tokio::spawn(async move {
            call(&app, "/drive/items?parent=F::bola", "1", None)
                .await
                .status()
        });
        r.fake.wait_inflight(1).await;
        assert_eq!(r.deps.flights.lock().unwrap().len(), 1);
        task.abort();
        let _ = task.await;
        assert!(r.deps.flights.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_account_without_drive_gets_unavailable_not_not_synced() {
        let r = rig_full("nodrive", false, None, false);
        let (st, v) = get(&r.app, "/drive/items").await;
        assert_eq!(
            (st, v["error"].clone()),
            (StatusCode::CONFLICT, json!("unavailable"))
        );
        let (_, v) = get(&r.app, "/drive/items/FILE::a/download").await;
        assert_eq!(v["error"], "unavailable");
        // Outra empresa continua sendo 403, e com o Drive oferecido o 409 é `not_synced`.
        assert_eq!(
            json_of(call(&r.app, "/drive/items", "2", None).await)
                .await
                .0,
            StatusCode::FORBIDDEN
        );
        let r = rig("offered", false);
        assert_eq!(get(&r.app, "/drive/items").await.1["error"], "not_synced");
    }

    // ---- cota ----

    #[tokio::test]
    async fn storage_reports_usage_and_quota_without_the_first_sync() {
        let r = rig("storage", false);
        let (st, v) = get(&r.app, "/drive/storage").await;
        assert_eq!(
            (st, v),
            (StatusCode::OK, json!({ "usedBytes": 5, "totalBytes": 10 }))
        );
    }

    #[tokio::test]
    async fn storage_after_a_logout_in_flight_is_409() {
        let r = rig("storepoch", false);
        let hold = Arc::new(Semaphore::new(0));
        *r.fake.link_gate.lock().unwrap() = Some(hold.clone());
        let app = r.app.clone();
        let task = tokio::spawn(async move { get(&app, "/drive/storage").await });
        for _ in 0..400 {
            if r.fake.storage_calls.load(Ordering::SeqCst) >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(r.fake.storage_calls.load(Ordering::SeqCst), 1);
        r.book.invalidate(Duration::from_millis(10)).await;
        hold.add_permits(10);
        let (st, v) = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (st, v["error"].clone()),
            (StatusCode::CONFLICT, json!("not_synced"))
        );
    }
}
