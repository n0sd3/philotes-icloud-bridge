//! Escrita no iCloud Drive (Arquivos, etapas 1 e 2): `POST /drive/folders`,
//! `POST /drive/items/{id}/rename`, `POST /drive/items/{id}/move`, `POST /drive/items/{id}/trash`,
//! `POST /drive/trash/{id}/restore` e `POST /drive/upload`. Exclusão definitiva NÃO existe:
//! apagar sempre leva aos Apagados recentemente, de onde se recupera.
//!
//! Diferente de Lembretes (`reminders_write`), o Drive não tem fila de envio no motor: a escrita
//! vai à Apple dentro do pedido, pelas funções do crate (`quince_icloud::drive`, sem alteração).
//! O resto segue o mesmo molde: o pedido roda `detached` (o cliente desistir não corta a escrita
//! no meio), a época é anotada no começo e conferida antes de escrever e ao gravar a cópia local,
//! e a cópia local só é gravada sob a trava `gate` do Drive (a mesma do `/logout`).
//!
//! A promessa ao dono: se o item mudou em outro lugar desde que a tela o mostrou, a ação é
//! recusada com 409 `changed`. A tela manda o `etag` que mostrou; o bridge relê a pasta na Apple
//! logo antes de escrever e compara. Isso é necessário porque `rename` e `move_to` do crate
//! releem o etag e escrevem com o atual (e `drive::delete` repete com o etag novo no
//! ETAG_CONFLICT, por isso nunca é usado: apagar vai por `delete_as_shown`, que só apaga a versão
//! mostrada). O que sobra sem garantia: uma mudança feita entre a conferência daqui e a releitura
//! do próprio crate (milissegundos) passa. O etag de pasta muda quando algo dentro dela muda:
//! renomear, mover ou apagar uma pasta que recebeu arquivo em outro aparelho é recusado.
//!
//! Toda escrita relê a pasta-mãe (e o destino, no mover) e grava a cópia local; se a releitura
//! falhar, a pasta fica marcada como "nunca buscada" e a próxima abertura vai à Apple. Escritas
//! se serializam entre si por `DriveDeps::writes` (a vez é esperada por até [`TURN_WAIT`]; o
//! prazo conta desde a chegada do pedido); a `gate` só é segura na gravação do SQLite. Pedido
//! que termina em erro ou estoura o prazo depois de ir à Apple deixa as pastas que tocou
//! vencidas: a Apple pode ter feito a escrita.
//!
//! Sem resposta da Apple, nada se repete: a pasta é relida e, se a escrita aparece lá, é
//! sucesso; senão, 504 `unconfirmed` (a tela pede para conferir antes de tentar de novo).
//!
//! Envio (etapa 2): o crate só envia de um caminho em disco, e o nome no iCloud é o do arquivo.
//! O corpo chega cru, contado até [`UPLOAD_MAX_BYTES`], e vai para
//! `<estado>/drive-upload/<aleatório>/<nome>` (o `/tmp` de um container pode ser um tmpfs pequeno
//! que conta na memória), apagado ao fim em qualquer caminho e varrido na subida. Nome ocupado na pasta
//! relida é `name_taken`: o crate manda `allow_conflict` e a Apple renomearia ("x 2.pdf"), nunca
//! sobrescreveria; na corrida que sobra, o item volta com o nome que a Apple deu.
//!
//! D21: todo erro é um código fixo com `detail` vazio; nome de arquivo nunca vai a log.

use crate::drive_api::{
    check_drive_id, check_folder, fetched_key, folder_of, item_json, open_drive, subtree,
    write_folder, DriveDeps, ListError, WriteError,
};
use crate::notes_api::{bad_query, blocking, err};
use crate::server::{bad_body, detached, internal, ApiError, AppState};
use axum::body::Body;
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{header, HeaderMap, StatusCode};
use axum::Json;
use quince_core::drive::{DriveItem, ROOT};
use quince_core::fold::{composed, name_key};
use quince_core::Library;
use quince_icloud::drive::{Removed, TRASH};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;
use tokio::time::Instant;

/// Prazo de uma releitura de pasta em volta da escrita.
const READ_DEADLINE: Duration = Duration::from_secs(10);
/// Prazo de uma chamada de escrita (o `delete_as_shown` confere por até ~5 s depois).
const CALL_DEADLINE: Duration = Duration::from_secs(30);
/// Prazo do pedido inteiro, desde a chegada; o cliente deve esperar mais que isso (60 s).
const WRITE_DEADLINE: Duration = Duration::from_secs(50);
/// Espera máxima pela vez das escritas; depois, 503 `busy` (nada foi feito).
pub(crate) const TURN_WAIT: Duration = Duration::from_secs(10);
/// Prazo de um envio, desde a chegada; o cliente e qualquer proxy na frente devem esperar mais
/// que isso (85 s ou mais).
pub(crate) const UPLOAD_DEADLINE: Duration = Duration::from_secs(70);
/// O que fica do prazo do envio para reler a pasta quando a Apple não responde.
pub(crate) const RECHECK_RESERVE: Duration = Duration::from_secs(12);
/// Teto de um arquivo enviado (50 MB, base 1000 como a tela mostra).
pub const UPLOAD_MAX_BYTES: u64 = 50_000_000;
/// Pasta (dentro do estado) onde o arquivo espera o envio.
pub(crate) const STAGE_DIR: &str = "drive-upload";
const NAME_MAX_CHARS: usize = 255;
/// O nome vira nome de arquivo no disco (ext4: 255 bytes).
const NAME_MAX_BYTES: usize = 255;
const ETAG_MAX_CHARS: usize = 256;

fn changed() -> ApiError {
    err(StatusCode::CONFLICT, "changed")
}

fn not_found() -> ApiError {
    err(StatusCode::NOT_FOUND, "not_found")
}

fn timed_out() -> ApiError {
    err(StatusCode::GATEWAY_TIMEOUT, "apple_timeout")
}

/// A Apple não respondeu e a releitura não mostra a escrita: pode ter acontecido ou não.
fn unconfirmed() -> ApiError {
    err(StatusCode::GATEWAY_TIMEOUT, "unconfirmed")
}

fn api_of(e: WriteError) -> ApiError {
    match e {
        WriteError::Lost => unconfirmed(),
        WriteError::Refused => err(StatusCode::CONFLICT, "refused"),
        WriteError::Api(s, c) => err(s, c),
    }
}

/// Nome de item: aparado, regras do icloud.com (`typed_name`: vazio, começando com ponto,
/// com ":" ou quebra de linha), sem controle nem barra, até 255 caracteres.
fn clean_name(raw: &str) -> Result<String, ApiError> {
    let name = raw.trim();
    if quince_icloud::drive::typed_name(name).is_err()
        || name.chars().count() > NAME_MAX_CHARS
        || name.chars().any(|c| c.is_control() || c == '/')
    {
        return Err(err(StatusCode::BAD_REQUEST, "bad_name"));
    }
    Ok(name.to_string())
}

/// Nome de arquivo enviado: o de [`clean_name`], composto (NFC: o Mac manda acento
/// decomposto) e com até 255 bytes, porque vira o nome do arquivo no disco.
pub(crate) fn upload_name(raw: &str) -> Result<String, ApiError> {
    let name = composed(&clean_name(raw)?);
    if name.len() > NAME_MAX_BYTES || name == "." || name == ".." {
        return Err(err(StatusCode::BAD_REQUEST, "bad_name"));
    }
    Ok(name)
}

fn clean_etag(raw: &str) -> Result<&str, ApiError> {
    if raw.is_empty() || raw.chars().count() > ETAG_MAX_CHARS || raw.chars().any(char::is_control)
    {
        return Err(err(StatusCode::BAD_REQUEST, "bad_body"));
    }
    Ok(raw)
}

/// Já existe na pasta um item com este nome (sem caixa, como o iCloud compara)?
fn taken(items: &[DriveItem], name: &str, except: Option<&str>) -> bool {
    let key = name_key(name);
    items
        .iter()
        .any(|i| Some(i.drivewsid.as_str()) != except && name_key(&i.display_name()) == key)
}

/// Pastas em que o pedido já foi à Apple: vencem se ele terminar em erro.
#[derive(Default)]
struct Touched {
    all: bool,
    folders: Vec<String>,
}

/// O que um pedido de escrita guarda: a época anotada no começo, a pasta da biblioteca, o prazo
/// e as pastas tocadas.
struct Ctx {
    st: AppState,
    epoch: u64,
    lib_dir: PathBuf,
    until: Instant,
    touched: Arc<StdMutex<Touched>>,
}

impl Ctx {
    fn deps(&self) -> &DriveDeps {
        &self.st.drive
    }

    fn alive(&self) -> Result<(), ApiError> {
        if self.st.book.epoch() != self.epoch {
            return Err(err(StatusCode::CONFLICT, "not_synced"));
        }
        Ok(())
    }

    fn left(&self) -> Duration {
        self.until.saturating_duration_since(Instant::now())
    }

    /// Anota, logo antes de ir à Apple, que `folder` pode mudar (`None`: qualquer pasta), e
    /// sobe a geração: uma busca de pasta em voo não grava por cima.
    fn touch(&self, folder: Option<&str>) {
        let mut t = self.touched.lock().unwrap_or_else(|p| p.into_inner());
        match folder {
            Some(f) => t.folders.push(f.to_string()),
            None => t.all = true,
        }
        self.deps().wrote.fetch_add(1, Ordering::SeqCst);
    }

    /// A pasta como a Apple a tem agora.
    async fn fresh(&self, folder: &str) -> Result<Vec<DriveItem>, ApiError> {
        match tokio::time::timeout(READ_DEADLINE, self.deps().source.list(folder.into())).await {
            Err(_) => Err(timed_out()),
            Ok(Err(ListError::Gone)) => Err(not_found()),
            Ok(Err(ListError::Api(s, c))) => Err(err(s, c)),
            Ok(Ok(v)) => Ok(v),
        }
    }

    /// Grava a pasta na cópia local (ou, sem `items`, a marca como nunca buscada), sob a trava
    /// do logout e com a época conferida lá dentro.
    async fn store(&self, folder: &str, items: Option<Vec<DriveItem>>) -> Result<(), ApiError> {
        let f = folder.to_string();
        let now = (self.deps().now)();
        self.locked(move |dir| match items {
            Some(items) => write_folder(dir, &f, &items, now).map_err(|(s, c)| err(s, c)),
            None => expire(dir, Some(&f)),
        })
        .await
    }

    /// A raiz e toda pasta da cópia como nunca buscadas (ver `expire`).
    async fn expire_all(&self) -> Result<(), ApiError> {
        self.locked(|dir| expire(dir, None)).await
    }

    /// `work` na cópia local, sob a trava do logout e com a época conferida lá dentro.
    async fn locked(
        &self,
        work: impl FnOnce(&std::path::Path) -> Result<(), ApiError> + Send + 'static,
    ) -> Result<(), ApiError> {
        let gate = self.deps().gate.clone().lock_owned().await;
        let (book, epoch, dir) = (self.st.book.clone(), self.epoch, self.lib_dir.clone());
        blocking(move || {
            let _gate = gate;
            if book.epoch() != epoch {
                return Err(err(StatusCode::CONFLICT, "not_synced"));
            }
            work(&dir)
        })
        .await
    }

    /// Relê a pasta e grava; se a releitura falhar, a pasta vence (a próxima abertura busca).
    /// Devolve o que leu, se leu.
    async fn settle(&self, folder: &str) -> Result<Option<Vec<DriveItem>>, ApiError> {
        match self.fresh(folder).await {
            Ok(items) => {
                self.store(folder, Some(items.clone())).await?;
                Ok(Some(items))
            }
            Err(_) => {
                self.store(folder, None).await?;
                Ok(None)
            }
        }
    }

    /// O item como a tela o mostrou, conferido contra a Apple agora: sumiu → 404; outro etag →
    /// 409 `changed`. Nos dois casos a cópia local fica com o que a Apple tem. Devolve o item
    /// atual (com a pasta-mãe preenchida), a pasta-mãe e o que há nela.
    async fn as_shown(
        &self,
        cached: &DriveItem,
        etag: &str,
    ) -> Result<(DriveItem, String, Vec<DriveItem>), ApiError> {
        let parent = cached.parent_id.clone().unwrap_or_else(|| ROOT.into());
        let now = self.fresh(&parent).await?;
        let current = now
            .iter()
            .find(|i| i.drivewsid == cached.drivewsid)
            .cloned();
        match current {
            Some(mut c) if c.etag.as_deref() == Some(etag) => {
                c.parent_id = Some(parent.clone());
                Ok((c, parent, now))
            }
            other => {
                self.store(&parent, Some(now)).await?;
                Err(if other.is_some() { changed() } else { not_found() })
            }
        }
    }

    /// Depois de uma escrita que falhou, a pasta-mãe relida decide: mostra o efeito pedido
    /// (`done`: a escrita aconteceu e só a resposta se perdeu) → feito; o item mudou → 409
    /// `changed`; senão vale o erro original.
    async fn after_failure(
        &self,
        parent: &str,
        id: &str,
        etag: &str,
        e: WriteError,
        done: impl Fn(&[DriveItem]) -> bool,
    ) -> Result<(), ApiError> {
        match self.settle(parent).await? {
            Some(items) if done(&items) => Ok(()),
            Some(items)
                if items
                    .iter()
                    .find(|i| i.drivewsid == id)
                    .is_some_and(|i| i.etag.as_deref() != Some(etag)) =>
            {
                Err(changed())
            }
            _ => Err(api_of(e)),
        }
    }
}

fn store_failed<E>(_: E) -> ApiError {
    err(StatusCode::SERVICE_UNAVAILABLE, "store_failed")
}

/// Marca a pasta como nunca buscada (valor vazio; ver `drive_api::write_folder`). Sem pasta:
/// a raiz e toda pasta que a cópia conhece; cada uma custa uma leitura na Apple na próxima
/// abertura.
fn expire(lib_dir: &std::path::Path, folder: Option<&str>) -> Result<(), ApiError> {
    if !lib_dir.join("library.db").is_file() {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    let mut lib = Library::open(lib_dir).map_err(store_failed)?;
    let account = lib_dir
        .file_name()
        .map(|n| n.to_string_lossy().into_owned());
    if !quince_sync::pass::owned(&lib, account.as_deref()) {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    let folders: Vec<String> = match folder {
        Some(f) => vec![f.to_string()],
        None => subtree(&lib, ROOT)
            .map_err(store_failed)?
            .into_iter()
            .filter(|id| !id.starts_with("FILE::"))
            .collect(),
    };
    lib.atomically(|l| -> quince_icloud::Result<()> {
        for f in &folders {
            l.set_state(&fetched_key(f), "")?;
        }
        Ok(())
    })
    .map_err(store_failed)
}

/// A Apple troca o etag de uma pasta quando o que há nela muda (medido na conta real: a pasta
/// que recebeu arquivos foi recusada com `changed` ao ir para os Apagados). Por isso a pasta que
/// LISTA cada pasta tocada também vence, com ou sem erro; senão a tela renomeia, move ou apaga
/// a pasta com o etag velho e leva 409 na primeira tentativa.
fn expire_holders(lib_dir: &std::path::Path, folders: &[String]) -> Result<(), ApiError> {
    let holders: Vec<String> = {
        let lib = Library::open(lib_dir).map_err(store_failed)?;
        folders
            .iter()
            .filter(|f| f.as_str() != ROOT)
            .filter_map(|f| lib.drive_item(f).ok().flatten())
            .map(|i| i.parent_id.unwrap_or_else(|| ROOT.into()))
            .collect()
    };
    for h in &holders {
        expire(lib_dir, Some(h))?;
    }
    Ok(())
}

/// Abre o pedido: dona, conta e primeiro sync conferidos (`open_drive`), época anotada antes,
/// e a vez na fila das escritas (esperada por até [`TURN_WAIT`]). Roda `work` numa tarefa
/// própria, com `deadline` contado desde a chegada. Terminou em erro depois de ir à Apple: as
/// pastas tocadas vencem.
async fn write<T: Send + 'static, F>(
    st: AppState,
    headers: HeaderMap,
    deadline: Duration,
    work: impl FnOnce(Ctx, Library) -> F + Send + 'static,
) -> Result<T, ApiError>
where
    F: std::future::Future<Output = Result<T, ApiError>> + Send + 'static,
{
    detached(async move {
        let until = Instant::now() + deadline;
        let epoch = st.book.epoch();
        let (lib, _, lib_dir) = open_drive(&st, &headers).await?;
        let deps = st.drive.clone();
        let _turn = tokio::time::timeout(TURN_WAIT, deps.writes.lock())
            .await
            .map_err(|_| err(StatusCode::SERVICE_UNAVAILABLE, "busy"))?;
        let touched = Arc::new(StdMutex::new(Touched::default()));
        let ctx = |touched| Ctx {
            st: st.clone(),
            epoch,
            lib_dir: lib_dir.clone(),
            until,
            touched,
        };
        let out = tokio::time::timeout_at(until, work(ctx(touched.clone()), lib))
            .await
            .unwrap_or_else(|_| Err(timed_out()));
        let t = std::mem::take(&mut *touched.lock().unwrap_or_else(|p| p.into_inner()));
        if t.all || !t.folders.is_empty() {
            deps.wrote.fetch_add(1, Ordering::SeqCst);
            let c = ctx(Arc::default());
            // Melhor esforço: o resultado do pedido é o que importa.
            if out.is_err() && t.all {
                let _ = c.expire_all().await;
            }
            if out.is_err() {
                for f in &t.folders {
                    let _ = c.store(f, None).await;
                }
            }
            if !t.all {
                let folders = t.folders.clone();
                let _ = c.locked(move |dir| expire_holders(dir, &folders)).await;
            }
        }
        out
    })
    .await
}

/// Um item que a cópia local conhece (a tela só mostra o que a cópia tem).
async fn cached(lib: Library, id: String) -> Result<(DriveItem, Library), ApiError> {
    check_drive_id(&id)?;
    blocking(move || {
        let it = lib.drive_item(&id).map_err(internal)?.ok_or_else(not_found)?;
        Ok((it, lib))
    })
    .await
}

async fn call<T>(
    f: impl std::future::Future<Output = Result<T, WriteError>>,
) -> Result<T, WriteError> {
    tokio::time::timeout(CALL_DEADLINE, f)
        .await
        .unwrap_or(Err(WriteError::Lost))
}

fn ok() -> Json<Value> {
    Json(json!({ "ok": true }))
}

// ---- POST /drive/folders -------------------------------------------------------------------

#[derive(Deserialize)]
pub struct FolderBody {
    parent: Option<String>,
    name: String,
}

/// Nova pasta. O nome tem de estar livre na pasta (relida na Apple agora). Sem resposta da
/// Apple, a pasta é procurada pelo nome; não estando lá, 504 `unconfirmed` (nunca cria de novo:
/// a Apple pode ainda não listar a que criou, e sairiam duas).
pub async fn create_folder(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<FolderBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(body) = body.map_err(bad_body)?;
    let parent = folder_of(body.parent.as_deref())?;
    let name = clean_name(&body.name)?;
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        {
            let p = parent.clone();
            blocking(move || check_folder(&lib, &p)).await?;
        }
        let siblings = ctx.fresh(&parent).await?;
        if taken(&siblings, &name, None) {
            ctx.store(&parent, Some(siblings)).await?;
            return Err(err(StatusCode::CONFLICT, "name_taken"));
        }
        let wanted = composed(&name);
        let named = |items: &[DriveItem]| {
            items
                .iter()
                .find(|i| i.is_container() && composed(&i.name) == wanted)
                .cloned()
        };
        ctx.alive()?;
        ctx.touch(Some(&parent));
        let made = match call(ctx.deps().source.create_folder(parent.clone(), name.clone())).await {
            Ok(item) => item,
            Err(e) => {
                // Sem resposta (ou recusa): a releitura diz se ela já está lá.
                let now = ctx.settle(&parent).await?;
                match (now.as_deref().and_then(named), e) {
                    (Some(found), WriteError::Lost) => found,
                    (Some(_), _) => return Err(err(StatusCode::CONFLICT, "name_taken")),
                    (None, e) => return Err(api_of(e)),
                }
            }
        };
        ctx.settle(&parent).await?;
        Ok(Json(json!({ "item": item_json(&made) })))
    })
    .await
}

// ---- POST /drive/items/{id}/rename ---------------------------------------------------------

#[derive(Deserialize)]
pub struct RenameBody {
    etag: String,
    name: String,
}

pub async fn rename(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<RenameBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    check_drive_id(&id)?;
    let Json(body) = body.map_err(bad_body)?;
    let etag = clean_etag(&body.etag)?.to_string();
    let name = clean_name(&body.name)?;
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let (item, _) = cached(lib, id).await?;
        let (current, parent, siblings) = ctx.as_shown(&item, &etag).await?;
        if taken(&siblings, &name, Some(&current.drivewsid)) {
            return Err(err(StatusCode::CONFLICT, "name_taken"));
        }
        ctx.alive()?;
        ctx.touch(Some(&parent));
        let id = current.drivewsid.clone();
        let wanted = composed(&name);
        if let Err(e) = call(ctx.deps().source.rename(current, name)).await {
            // Renomeado e a resposta perdida: a pasta relida já mostra o nome novo.
            let done = |items: &[DriveItem]| {
                items
                    .iter()
                    .any(|i| i.drivewsid == id && composed(&i.display_name()) == wanted)
            };
            return ctx.after_failure(&parent, &id, &etag, e, done).await.map(|()| ok());
        }
        ctx.settle(&parent).await?;
        Ok(ok())
    })
    .await
}

// ---- POST /drive/items/{id}/move -----------------------------------------------------------

#[derive(Deserialize)]
pub struct MoveBody {
    etag: String,
    destination: String,
}

/// Mover para outra pasta conhecida. Não vale para a própria pasta-mãe, para o próprio item ou
/// algo dentro dele, nem para os Apagados recentemente (`bad_destination`); destino que saiu da
/// pasta-mãe dele (apagado ou movido em outro lugar) é `not_found`; nome ocupado no destino é
/// `name_taken`.
pub async fn move_item(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<MoveBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    check_drive_id(&id)?;
    let Json(body) = body.map_err(bad_body)?;
    let etag = clean_etag(&body.etag)?.to_string();
    if body.destination == TRASH {
        return Err(err(StatusCode::BAD_REQUEST, "bad_destination"));
    }
    let dest = folder_of(Some(&body.destination))?;
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let (item, lib) = cached(lib, id).await?;
        let dest_parent = {
            let (d, it) = (dest.clone(), item.clone());
            blocking(move || {
                check_folder(&lib, &d)?;
                let inside = subtree(&lib, &it.drivewsid).map_err(internal)?;
                let here = it.parent_id.as_deref().unwrap_or(ROOT);
                if here == d || inside.iter().any(|x| *x == d) {
                    return Err(err(StatusCode::BAD_REQUEST, "bad_destination"));
                }
                Ok(lib
                    .drive_item(&d)
                    .map_err(internal)?
                    .map(|x| x.parent_id.unwrap_or_else(|| ROOT.into())))
            })
            .await?
        };
        let (current, parent, _) = ctx.as_shown(&item, &etag).await?;
        // Uma pasta apagada em outro aparelho ainda se lista pelo id (está nos Apagados
        // recentemente): o destino tem de estar onde a cópia o tem.
        if let Some(dp) = dest_parent {
            let around = ctx.fresh(&dp).await?;
            if !around.iter().any(|i| i.drivewsid == dest) {
                ctx.store(&dp, Some(around)).await?;
                return Err(not_found());
            }
        }
        let there = ctx.fresh(&dest).await?;
        if taken(&there, &current.display_name(), None) {
            ctx.store(&dest, Some(there)).await?;
            return Err(err(StatusCode::CONFLICT, "name_taken"));
        }
        ctx.alive()?;
        ctx.touch(Some(&parent));
        ctx.touch(Some(&dest));
        let id = current.drivewsid.clone();
        if let Err(e) = call(ctx.deps().source.move_to(current, dest.clone())).await {
            let gone = |items: &[DriveItem]| !items.iter().any(|i| i.drivewsid == id);
            let out = ctx.after_failure(&parent, &id, &etag, e, gone).await;
            let landed = ctx.settle(&dest).await?;
            out?;
            // Saiu da origem: só é "movido" se está no destino.
            if !landed.is_some_and(|l| l.iter().any(|i| i.drivewsid == id)) {
                return Err(unconfirmed());
            }
            return Ok(ok());
        }
        // A origem antes do destino: a origem tira o item (e a subárvore dele) da cópia, o
        // destino o põe de volta, agora lá.
        ctx.settle(&parent).await?;
        ctx.settle(&dest).await?;
        Ok(ok())
    })
    .await
}

// ---- POST /drive/items/{id}/trash ----------------------------------------------------------

#[derive(Deserialize)]
pub struct EtagBody {
    etag: String,
}

/// Para os Apagados recentemente (a Apple guarda por 30 dias). Só a versão mostrada: arquivo de
/// outra versão a Apple recusa; pasta que mudou volta `Changed` e nada é apagado.
pub async fn trash(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<EtagBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    check_drive_id(&id)?;
    let Json(body) = body.map_err(bad_body)?;
    let etag = clean_etag(&body.etag)?.to_string();
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let (item, lib) = cached(lib, id).await?;
        let shown = {
            let i = item.drivewsid.clone();
            blocking(move || lib.drive_children(&i).map_err(internal)).await?
        };
        let (current, parent, _) = ctx.as_shown(&item, &etag).await?;
        ctx.alive()?;
        ctx.touch(Some(&parent));
        let id = current.drivewsid.clone();
        match call(ctx.deps().source.trash(current, shown)).await {
            Ok(Removed::Done) => {}
            Ok(Removed::Changed(_)) => {
                ctx.settle(&parent).await?;
                return Err(changed());
            }
            Err(e) => {
                let gone = |items: &[DriveItem]| !items.iter().any(|i| i.drivewsid == id);
                return ctx.after_failure(&parent, &id, &etag, e, gone).await.map(|()| ok());
            }
        }
        ctx.settle(&parent).await?;
        Ok(ok())
    })
    .await
}

// ---- POST /drive/trash/{id}/restore --------------------------------------------------------

/// Recuperar dos Apagados recentemente, para a pasta de onde saiu. O etag mostrado é conferido
/// contra a lista viva dos Apagados recentemente. A pasta de destino só é relida se a cópia a
/// conhece; se a Apple não diz para onde volta (pai `TRASH_ROOT`), toda pasta da cópia vence.
pub async fn restore(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<EtagBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    check_drive_id(&id)?;
    let Json(body) = body.map_err(bad_body)?;
    let etag = clean_etag(&body.etag)?.to_string();
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let now = tokio::time::timeout(READ_DEADLINE, ctx.deps().source.trash_list())
            .await
            .map_err(|_| timed_out())??;
        let item = now
            .into_iter()
            .map(|t| t.item)
            .find(|i| i.drivewsid == id)
            .ok_or_else(not_found)?;
        if item.etag.as_deref() != Some(etag.as_str()) {
            return Err(changed());
        }
        let back_to = {
            let p = item.parent_id.clone().filter(|p| p != TRASH);
            blocking(move || {
                Ok(p.filter(|p| p == ROOT || lib.drive_item(p).ok().flatten().is_some()))
            })
            .await?
        };
        ctx.alive()?;
        // Com erro, o destino (ou, sem destino conhecido, tudo) vence em `write`.
        ctx.touch(back_to.as_deref());
        call(ctx.deps().source.put_back(item)).await.map_err(api_of)?;
        match back_to {
            // Só grava a releitura que já mostra o item: a Apple pode demorar a pô-lo de volta,
            // e uma lista sem ele ficaria na cópia como fresca (teste real, 2026-12-08).
            Some(p) => match ctx.fresh(&p).await {
                Ok(items) if items.iter().any(|i| i.drivewsid == id) => {
                    ctx.store(&p, Some(items)).await?
                }
                _ => ctx.store(&p, None).await?,
            },
            None => ctx.expire_all().await?,
        }
        Ok(ok())
    })
    .await
}

// ---- POST /drive/upload --------------------------------------------------------------------

#[derive(Deserialize)]
pub struct UploadQuery {
    parent: Option<String>,
    name: String,
}

/// A pasta de espera de um envio; sai do disco com tudo dentro quando o pedido acaba, de
/// qualquer jeito (sucesso, erro, prazo, cliente que desistiu).
pub(crate) struct Staged(PathBuf);

impl Drop for Staged {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn stage_failed<E>(_: E) -> ApiError {
    // Sem o texto do erro: ele citaria o caminho, que leva o nome do arquivo.
    err(StatusCode::SERVICE_UNAVAILABLE, "store_failed")
}

pub(crate) fn too_large() -> ApiError {
    err(StatusCode::PAYLOAD_TOO_LARGE, "too_large")
}

/// Grava o corpo em `<estado>/drive-upload/<aleatório>/<nome>` (pastas 0700, arquivo 0600),
/// contando os bytes: passou do teto → 413 `too_large`; diferente do `Content-Length` → 400.
/// Os primeiros `head` bytes (anexo de nota: o texto de base) ficam na memória, fora do arquivo
/// e do teto; corpo menor que `head` → 400.
pub(crate) async fn stage(
    state_dir: &Path,
    name: &str,
    declared: Option<u64>,
    body: Body,
    head: usize,
) -> Result<(Staged, PathBuf, u64, Vec<u8>), ApiError> {
    use futures_util::StreamExt;
    use tokio::io::AsyncWriteExt;
    static SEQ: AtomicU64 = AtomicU64::new(0);
    let root = state_dir.join(STAGE_DIR);
    let mut root_builder = std::fs::DirBuilder::new();
    root_builder.recursive(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        root_builder.mode(0o700);
    }
    root_builder.create(&root).map_err(stage_failed)?;
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let dir = root.join(format!(
        "{}-{nanos:x}-{}",
        std::process::id(),
        SEQ.fetch_add(1, Ordering::SeqCst)
    ));
    #[cfg_attr(not(unix), allow(unused_mut))]
    let mut dir_builder = std::fs::DirBuilder::new();
    #[cfg(unix)]
    {
        use std::os::unix::fs::DirBuilderExt;
        dir_builder.mode(0o700);
    }
    dir_builder.create(&dir).map_err(stage_failed)?;
    let guard = Staged(dir.clone());
    let path = dir.join(name);
    let mut file_opts = std::fs::OpenOptions::new();
    file_opts.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        file_opts.mode(0o600);
    }
    let file = file_opts.open(&path).map_err(stage_failed)?;
    let mut file = tokio::fs::File::from_std(file);
    let mut total: u64 = 0;
    let mut first: Vec<u8> = Vec::with_capacity(head);
    let mut chunks = body.into_data_stream();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|_| err(StatusCode::BAD_REQUEST, "bad_body"))?;
        let taken = (head - first.len()).min(chunk.len());
        first.extend_from_slice(&chunk[..taken]);
        let chunk = &chunk[taken..];
        total += chunk.len() as u64;
        if total > UPLOAD_MAX_BYTES {
            return Err(too_large());
        }
        file.write_all(chunk).await.map_err(stage_failed)?;
    }
    file.flush().await.map_err(stage_failed)?;
    if first.len() != head || declared.is_some_and(|d| d != head as u64 + total) {
        return Err(err(StatusCode::BAD_REQUEST, "bad_body"));
    }
    Ok((guard, path, total, first))
}

/// Envia um arquivo (corpo cru) para a pasta `parent` com o nome `name`. Nunca sobrescreve:
/// nome já na pasta relida → 409 `name_taken`. Sem resposta da Apple (prazo, rede, bytes
/// parados): a pasta relida com o arquivo de mesmo nome e tamanho é sucesso; senão 504
/// `unconfirmed`. Nada se repete aqui (o crate já repete o envio sem duplicar).
pub async fn upload(
    State(st): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<UploadQuery>, QueryRejection>,
    body: Body,
) -> Result<Json<Value>, ApiError> {
    let Query(q) = query.map_err(bad_query)?;
    let parent = folder_of(q.parent.as_deref())?;
    let name = upload_name(&q.name)?;
    let declared = match headers.get(header::CONTENT_LENGTH) {
        None => None,
        Some(v) => Some(
            v.to_str()
                .ok()
                .and_then(|s| s.parse::<u64>().ok())
                .ok_or_else(|| err(StatusCode::BAD_REQUEST, "bad_body"))?,
        ),
    };
    if declared.is_some_and(|d| d > UPLOAD_MAX_BYTES) {
        return Err(too_large());
    }
    // Antes de ler o corpo: só a dona grava no disco do bridge.
    open_drive(&st, &headers).await?;
    let state_dir = st.engine.lock().await.dir.clone();
    // O corpo inteiro no disco antes da vez das escritas (não prende as outras).
    let (staged, path, size, _) = stage(&state_dir, &name, declared, body, 0).await?;
    write(st, headers, UPLOAD_DEADLINE, move |ctx, lib| async move {
        let _staged = staged;
        {
            let p = parent.clone();
            blocking(move || check_folder(&lib, &p)).await?;
        }
        let siblings = ctx.fresh(&parent).await?;
        if taken(&siblings, &name, None) {
            ctx.store(&parent, Some(siblings)).await?;
            return Err(err(StatusCode::CONFLICT, "name_taken"));
        }
        ctx.alive()?;
        ctx.touch(Some(&parent));
        let budget = ctx.left().saturating_sub(RECHECK_RESERVE);
        let sent = tokio::time::timeout(budget, ctx.deps().source.upload(parent.clone(), path))
            .await
            .unwrap_or(Err(WriteError::Lost));
        let made = match sent {
            Ok(item) => item,
            Err(e) => {
                // A Apple pode ter arquivado sem a resposta chegar: o nome estava livre, então
                // um arquivo com ele e este tamanho é este.
                let now = ctx.settle(&parent).await?.unwrap_or_default();
                let wanted = name_key(&name);
                match now.into_iter().find(|i| {
                    !i.is_container()
                        && name_key(&i.display_name()) == wanted
                        && i.size == Some(size as i64)
                }) {
                    Some(found) => return Ok(Json(json!({ "item": item_json(&found) }))),
                    None => return Err(api_of(e)),
                }
            }
        };
        ctx.settle(&parent).await?;
        Ok(Json(json!({ "item": item_json(&made) })))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drive_api::tests::{
        call as http, get, ids, it, json_of, reader, rig, Mode, Rig, Script, TOKEN,
    };
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use std::sync::Arc;
    use tokio::sync::Semaphore;
    use tower::ServiceExt;

    async fn post(r: &Rig, uri: &str, body: Value) -> (StatusCode, Value) {
        post_as(r, uri, "1", body).await
    }

    async fn post_as(r: &Rig, uri: &str, company: &str, body: Value) -> (StatusCode, Value) {
        let req = HttpRequest::builder()
            .method("POST")
            .uri(uri)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        json_of(r.app.clone().oneshot(req).await.unwrap()).await
    }

    fn synced(name: &str) -> Rig {
        let r = rig(name, true);
        r.fake.mirror();
        r
    }

    fn names(r: &Rig, folder: &str) -> Vec<String> {
        let mut v: Vec<String> = reader(r)
            .drive_children(folder)
            .unwrap()
            .iter()
            .map(DriveItem::display_name)
            .collect();
        v.sort();
        v
    }

    fn code(v: &Value) -> &str {
        v["error"].as_str().unwrap_or("")
    }

    #[tokio::test]
    async fn the_list_carries_the_etag_the_writes_check() {
        let r = synced("w-etag");
        let (_, v) = get(&r.app, "/drive/items").await;
        let pdf = v["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == "FILE::pdf")
            .unwrap();
        assert_eq!(pdf["etag"], "e-FILE::pdf");
    }

    #[tokio::test]
    async fn rename_checks_the_shown_version_then_writes_and_refreshes() {
        let r = synced("w-rename");
        let (st, v) = post(
            &r,
            "/drive/items/FILE::pdf/rename",
            json!({ "etag": "e-FILE::pdf", "name": "novo.pdf" }),
        )
        .await;
        assert_eq!((st, v), (StatusCode::OK, json!({ "ok": true })));
        assert_eq!(r.fake.writes(), ["rename FILE::pdf"]);
        assert!(names(&r, ROOT).contains(&"novo.pdf".to_string()));
        assert!(!names(&r, ROOT).contains(&"relatório.pdf".to_string()));
        // A versão mostrada era a anterior: recusado, nada escrito, e a cópia fica com a nova.
        let (st, v) = post(
            &r,
            "/drive/items/FILE::pdf/rename",
            json!({ "etag": "e-FILE::pdf", "name": "outro.pdf" }),
        )
        .await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "changed"));
        assert_eq!(r.fake.writes().len(), 1);
        let lib = reader(&r);
        assert_eq!(
            lib.drive_item("FILE::pdf").unwrap().unwrap().etag.as_deref(),
            Some("e-FILE::pdf+")
        );
    }

    #[tokio::test]
    async fn a_change_made_elsewhere_refuses_every_action() {
        let r = synced("w-elsewhere");
        // Em outro aparelho: o PDF e a pasta Zebra mudaram depois que a tela os mostrou.
        let mut root = crate::drive_api::tests::root_seed();
        for i in &mut root {
            if i.drivewsid == "FILE::pdf" || i.drivewsid == "F::zebra" {
                i.etag = Some("outra".into());
            }
        }
        r.fake.script(ROOT, Script::Items(root));
        for (uri, body) in [
            (
                "/drive/items/FILE::pdf/rename",
                json!({ "etag": "e-FILE::pdf", "name": "x.pdf" }),
            ),
            (
                "/drive/items/FILE::pdf/move",
                json!({ "etag": "e-FILE::pdf", "destination": "F::bola" }),
            ),
            (
                "/drive/items/FILE::pdf/trash",
                json!({ "etag": "e-FILE::pdf" }),
            ),
            (
                "/drive/items/F::zebra/trash",
                json!({ "etag": "e-F::zebra" }),
            ),
        ] {
            let (st, v) = post(&r, uri, body).await;
            assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "changed"), "{uri}");
        }
        assert!(r.fake.writes().is_empty(), "nada foi escrito");
        assert!(reader(&r).drive_item("F::z2").unwrap().is_some());
    }

    #[tokio::test]
    async fn a_late_apple_refusal_after_a_change_is_changed_too() {
        let r = synced("w-late");
        // A Apple recusa (ETAG_CONFLICT dentro do 200) e, relida, a versão já é outra.
        r.fake.modes.lock().unwrap().push(Mode::Refused);
        let mut root = crate::drive_api::tests::root_seed();
        let (st, v) = {
            let fake = r.fake.clone();
            let hold = Arc::new(Semaphore::new(0));
            *fake.write_hold.lock().unwrap() = Some(hold.clone());
            let app_r = &r;
            let req = post(
                app_r,
                "/drive/items/FILE::notas/rename",
                json!({ "etag": "e-FILE::notas", "name": "n2.txt" }),
            );
            let bump = async {
                for _ in 0..400 {
                    if !fake.writes().is_empty() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                for i in &mut root {
                    if i.drivewsid == "FILE::notas" {
                        i.etag = Some("outra".into());
                    }
                }
                fake.script(ROOT, Script::Items(root));
                hold.add_permits(1);
            };
            let (out, ()) = tokio::join!(req, bump);
            out
        };
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "changed"));
        // Recusa sem mudança: `refused`.
        r.fake.modes.lock().unwrap().push(Mode::Refused);
        *r.fake.write_hold.lock().unwrap() = None;
        let (st, v) = post(
            &r,
            "/drive/items/FILE::html/rename",
            json!({ "etag": "e-FILE::html", "name": "p.html" }),
        )
        .await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "refused"));
    }

    #[tokio::test]
    async fn names_are_checked_before_anything_is_written() {
        let r = synced("w-names");
        for bad in ["", "   ", ".oculto", "a:b", "a/b", "a\nb"] {
            let (st, v) = post(
                &r,
                "/drive/items/FILE::pdf/rename",
                json!({ "etag": "e-FILE::pdf", "name": bad }),
            )
            .await;
            assert_eq!((st, code(&v)), (StatusCode::BAD_REQUEST, "bad_name"), "{bad:?}");
        }
        let (st, v) = post(
            &r,
            "/drive/items/FILE::pdf/rename",
            json!({ "etag": "e-FILE::pdf", "name": "x".repeat(256) }),
        )
        .await;
        assert_eq!((st, code(&v)), (StatusCode::BAD_REQUEST, "bad_name"));
        // Nome de outro item da pasta, sem caixa: ocupado. O próprio nome em outra caixa vale.
        let (st, v) = post(
            &r,
            "/drive/items/FILE::pdf/rename",
            json!({ "etag": "e-FILE::pdf", "name": "NOTAS.TXT" }),
        )
        .await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "name_taken"));
        let (st, v) = post(&r, "/drive/folders", json!({ "name": "zebra" })).await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "name_taken"));
        let (st, v) = post(&r, "/drive/items/FILE::pdf/rename", json!({ "etag": "", "name": "a" })).await;
        assert_eq!((st, code(&v)), (StatusCode::BAD_REQUEST, "bad_body"));
        assert!(r.fake.writes().is_empty());
        let (st, _) = post(
            &r,
            "/drive/items/FILE::pdf/rename",
            json!({ "etag": "e-FILE::pdf", "name": "Relatório.PDF" }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    #[tokio::test]
    async fn move_lands_under_the_destination_and_refuses_bad_destinations() {
        let r = synced("w-move");
        // Zebra (com Dentro/fundo) para dentro de bola.
        let (st, _) = post(
            &r,
            "/drive/items/F::zebra/move",
            json!({ "etag": "e-F::zebra", "destination": "F::bola" }),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let lib = reader(&r);
        assert_eq!(
            lib.drive_item("F::zebra").unwrap().unwrap().parent_id.as_deref(),
            Some("F::bola")
        );
        assert!(!names(&r, ROOT).contains(&"Zebra".to_string()));
        let (_, v) = get(&r.app, "/drive/items?parent=F::bola").await;
        assert_eq!(ids(&v), ["F::zebra"]);
        // Destinos que não valem: a própria pasta-mãe, o próprio item, algo dentro dele, a
        // lixeira e pasta desconhecida.
        let r = synced("w-move2");
        for (dest, want) in [
            ("root", (StatusCode::BAD_REQUEST, "bad_destination")),
            ("F::zebra", (StatusCode::BAD_REQUEST, "bad_destination")),
            ("F::z2", (StatusCode::BAD_REQUEST, "bad_destination")),
            ("TRASH_ROOT", (StatusCode::BAD_REQUEST, "bad_destination")),
            ("F::nunca", (StatusCode::NOT_FOUND, "not_found")),
            ("FILE::a", (StatusCode::BAD_REQUEST, "bad_query")),
        ] {
            let (st, v) = post(
                &r,
                "/drive/items/F::zebra/move",
                json!({ "etag": "e-F::zebra", "destination": dest }),
            )
            .await;
            assert_eq!((st, code(&v)), want, "{dest}");
        }
        // Nome já ocupado no destino.
        r.fake
            .script("F::bola", Script::Items(vec![it("F::outra", "ZEBRA", None, "FOLDER", None)]));
        let (st, v) = post(
            &r,
            "/drive/items/F::zebra/move",
            json!({ "etag": "e-F::zebra", "destination": "F::bola" }),
        )
        .await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "name_taken"));
        assert!(r.fake.writes().is_empty());
    }

    #[tokio::test]
    async fn trash_takes_the_item_and_its_subtree_out_of_the_copy() {
        let r = synced("w-trash");
        let (st, _) = post(&r, "/drive/items/F::zebra/trash", json!({ "etag": "e-F::zebra" })).await;
        assert_eq!(st, StatusCode::OK);
        let lib = reader(&r);
        for gone in ["F::zebra", "F::z2", "FILE::deep"] {
            assert!(lib.drive_item(gone).unwrap().is_none(), "{gone}");
        }
        // Está nos Apagados recentemente e volta de lá; com etag velho, não.
        let (st, v) = get(&r.app, "/drive/trash").await;
        assert_eq!((st, ids(&v)), (StatusCode::OK, vec!["F::zebra".to_string()]));
        assert!(v["items"][0]["expiresAt"].is_string());
        let (st, v) = post(&r, "/drive/trash/F::zebra/restore", json!({ "etag": "velho" })).await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "changed"));
        let (st, _) = post(&r, "/drive/trash/F::zebra/restore", json!({ "etag": "e-F::zebra" })).await;
        assert_eq!(st, StatusCode::OK);
        // A Apple não diz com certeza para onde volta: a raiz vence e a próxima abertura busca.
        let (_, v) = get(&r.app, "/drive/items").await;
        assert!(ids(&v).contains(&"F::zebra".to_string()));
        assert!(r.fake.items_of(TRASH).is_empty());
        let (st, v) = post(&r, "/drive/trash/F::zebra/restore", json!({ "etag": "e-F::zebra" })).await;
        assert_eq!((st, code(&v)), (StatusCode::NOT_FOUND, "not_found"));
    }

    /// Teste real (2026-12-08): recuperado, o item não aparecia na pasta de origem, que a cópia
    /// tinha como fresca. A Apple lista os apagados sob `TRASH_ROOT`, sem a pasta de origem.
    #[tokio::test]
    async fn a_restored_item_shows_in_its_folder_even_when_apple_hides_the_origin() {
        let r = synced("w-restore-origin");
        let (_, v) = get(&r.app, "/drive/items?parent=F::zebra").await;
        assert_eq!(ids(&v), vec!["F::z2".to_string()]);
        let (st, _) = post(&r, "/drive/items/F::z2/trash", json!({ "etag": "e-F::z2" })).await;
        assert_eq!(st, StatusCode::OK);
        let (_, v) = get(&r.app, "/drive/items?parent=F::zebra").await;
        assert!(ids(&v).is_empty());
        assert_eq!(r.fake.items_of(TRASH)[0].parent_id.as_deref(), Some(TRASH));
        let (st, _) = post(&r, "/drive/trash/F::z2/restore", json!({ "etag": "e-F::z2" })).await;
        assert_eq!(st, StatusCode::OK);
        let (_, v) = get(&r.app, "/drive/items?parent=F::zebra").await;
        assert_eq!(ids(&v), vec!["F::z2".to_string()]);
    }

    #[tokio::test]
    async fn a_folder_lost_in_flight_is_looked_up_by_name_and_never_created_twice() {
        let r = synced("w-create");
        // Criada, mas a resposta se perdeu: achada pelo nome, sem segunda criação.
        r.fake.modes.lock().unwrap().push(Mode::LostAfter);
        let (st, v) = post(&r, "/drive/folders", json!({ "parent": "root", "name": " Contratos " })).await;
        assert_eq!(st, StatusCode::OK, "{v}");
        assert_eq!(v["item"]["name"], "Contratos");
        assert_eq!(r.fake.writes().len(), 1);
        assert!(names(&r, ROOT).contains(&"Contratos".to_string()));
        // Sem resposta e fora da lista relida (a Apple pode só não listá-la ainda): nada se
        // repete; 504 `unconfirmed` e a pasta vence.
        r.fake.modes.lock().unwrap().push(Mode::LostBefore);
        let (st, v) = post(&r, "/drive/folders", json!({ "parent": "F::bola", "name": "Notas" })).await;
        assert_eq!((st, code(&v)), (StatusCode::GATEWAY_TIMEOUT, "unconfirmed"));
        assert_eq!(r.fake.writes().len(), 2);
        assert_eq!(state_of(&r, "F::bola").as_deref(), Some(""));
    }

    fn state_of(r: &Rig, folder: &str) -> Option<String> {
        reader(r).state(&fetched_key(folder)).unwrap()
    }

    /// Revisão da etapa 1: escrita feita na Apple com a resposta perdida não é "mudou em outro
    /// lugar".
    #[tokio::test]
    async fn a_write_done_but_unanswered_counts_as_done() {
        let r = synced("w-lost-after");
        r.fake.modes.lock().unwrap().push(Mode::LostAfter);
        let (st, v) = post(
            &r,
            "/drive/items/FILE::pdf/rename",
            json!({ "etag": "e-FILE::pdf", "name": "novo.pdf" }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{v}");
        assert!(names(&r, ROOT).contains(&"novo.pdf".to_string()));
        r.fake.modes.lock().unwrap().push(Mode::LostAfter);
        let (st, v) = post(&r, "/drive/items/F::c1/trash", json!({ "etag": "e-F::c1" })).await;
        assert_eq!(st, StatusCode::OK, "{v}");
        r.fake.modes.lock().unwrap().push(Mode::LostAfter);
        let (st, v) = post(
            &r,
            "/drive/items/F::c2/move",
            json!({ "etag": "e-F::c2", "destination": "F::bola" }),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{v}");
        let (_, v) = get(&r.app, "/drive/items?parent=F::bola").await;
        assert_eq!(ids(&v), ["F::c2"]);
    }

    /// Revisão da etapa 1: uma pasta apagada em outro aparelho não é destino de mover.
    #[tokio::test]
    async fn a_destination_trashed_elsewhere_is_not_found() {
        let r = synced("w-dest-gone");
        r.fake.edit(ROOT, |v| v.retain(|i| i.drivewsid != "F::bola"));
        let (st, v) = post(
            &r,
            "/drive/items/FILE::pdf/move",
            json!({ "etag": "e-FILE::pdf", "destination": "F::bola" }),
        )
        .await;
        assert_eq!((st, code(&v)), (StatusCode::NOT_FOUND, "not_found"));
        assert!(r.fake.writes().is_empty());
    }

    /// Revisão da etapa 1: recuperar com erro deixa vencido o que pode ter mudado.
    #[tokio::test]
    async fn a_failed_restore_expires_where_the_item_may_have_gone() {
        let r = synced("w-restore-fail");
        let (st, _) = post(&r, "/drive/items/F::z2/trash", json!({ "etag": "e-F::z2" })).await;
        assert_eq!(st, StatusCode::OK);
        get(&r.app, "/drive/items?parent=root").await; // a raiz venceu com a lixeira: relida
        assert_ne!(state_of(&r, ROOT).as_deref(), Some(""));
        r.fake.modes.lock().unwrap().push(Mode::Refused);
        let (st, v) = post(&r, "/drive/trash/F::z2/restore", json!({ "etag": "e-F::z2" })).await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "refused"));
        assert_eq!(state_of(&r, ROOT).as_deref(), Some(""));
        assert_eq!(state_of(&r, "F::zebra").as_deref(), Some(""));
    }

    async fn send(
        r: &Rig,
        query: &str,
        company: &str,
        bytes: Vec<u8>,
        declared: Option<u64>,
    ) -> (StatusCode, Value) {
        let mut b = HttpRequest::builder()
            .method("POST")
            .uri(format!("/drive/upload?{query}"))
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company)
            .header("content-type", "application/octet-stream");
        if let Some(d) = declared {
            b = b.header("content-length", d.to_string());
        }
        json_of(r.app.clone().oneshot(b.body(Body::from(bytes)).unwrap()).await.unwrap()).await
    }

    fn staged_left(r: &Rig) -> usize {
        std::fs::read_dir(r.dir.join(STAGE_DIR)).map_or(0, |d| d.count())
    }

    #[tokio::test]
    async fn an_upload_is_filed_under_its_name_and_never_over_another() {
        let r = synced("w-upload");
        let (st, v) = send(&r, "parent=root&name=Relat%C3%B3rio%20final.pdf", "1", b"%PDF-".to_vec(), Some(5)).await;
        assert_eq!(st, StatusCode::OK, "{v}");
        assert_eq!((v["item"]["name"].as_str(), v["item"]["size"].as_i64()), (Some("Relatório final.pdf"), Some(5)));
        assert!(names(&r, ROOT).contains(&"Relatório final.pdf".to_string()));
        // Acento decomposto (Mac) chega composto.
        let (st, v) = send(&r, "parent=F::bola&name=Cafe%CC%81.txt", "1", b"x".to_vec(), None).await;
        assert_eq!((st, v["item"]["name"].as_str()), (StatusCode::OK, Some("Café.txt")));
        assert_eq!(names(&r, "F::bola"), ["Café.txt"]);
        // Mesmo nome em outra caixa: recusado antes de ir à Apple.
        let (st, v) = send(&r, "name=relat%C3%B3rio%20FINAL.pdf", "1", b"y".to_vec(), None).await;
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "name_taken"));
        assert_eq!(r.fake.writes().len(), 2);
        // Nome ruim, teto (declarado e contado), tamanho que não bate, outra empresa.
        for q in ["name=a%2Fb", "name=.x", "name=", "parent=FILE::pdf&name=a"] {
            let (st, _) = send(&r, q, "1", b"z".to_vec(), None).await;
            assert_eq!(st.as_u16() / 100, 4, "{q}");
        }
        let (st, v) = send(&r, "name=g.bin", "1", b"z".to_vec(), Some(UPLOAD_MAX_BYTES + 1)).await;
        assert_eq!((st, code(&v)), (StatusCode::PAYLOAD_TOO_LARGE, "too_large"));
        let big = vec![0u8; UPLOAD_MAX_BYTES as usize + 1];
        let (st, v) = send(&r, "name=g.bin", "1", big, None).await;
        assert_eq!((st, code(&v)), (StatusCode::PAYLOAD_TOO_LARGE, "too_large"));
        let (st, v) = send(&r, "name=h.bin", "1", b"zz".to_vec(), Some(3)).await;
        assert_eq!((st, code(&v)), (StatusCode::BAD_REQUEST, "bad_body"));
        let (st, v) = send(&r, "name=i.bin", "2", b"z".to_vec(), None).await;
        assert_eq!((st, code(&v)), (StatusCode::FORBIDDEN, "not_owner"));
        assert_eq!(r.fake.writes().len(), 2);
        assert_eq!(staged_left(&r), 0, "nada fica no disco");
    }

    /// Medido na conta real: depois de enviar a uma pasta, apagá-la com o etag da lista da
    /// pasta de cima dava 409 `changed` na primeira vez.
    #[tokio::test]
    async fn the_folder_that_received_a_file_is_listed_again_with_its_new_etag() {
        let r = synced("w-upload-holder");
        let (st, v) = send(&r, "parent=F::bola&name=a.txt", "1", b"abc".to_vec(), None).await;
        assert_eq!(st, StatusCode::OK, "{v}");
        assert_eq!(state_of(&r, ROOT).as_deref(), Some(""), "a raiz vence");
        let (_, v) = get(&r.app, "/drive/items?parent=root").await;
        let etag = v["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == "F::bola")
            .and_then(|i| i["etag"].as_str())
            .unwrap()
            .to_string();
        assert_eq!(etag, "e-F::bola+");
        let (st, v) = post(&r, "/drive/items/F::bola/trash", json!({ "etag": etag })).await;
        assert_eq!(st, StatusCode::OK, "{v}");
    }

    #[tokio::test]
    async fn an_unanswered_upload_is_found_by_name_and_size_or_unconfirmed() {
        let r = synced("w-upload-lost");
        r.fake.modes.lock().unwrap().push(Mode::LostAfter);
        let (st, v) = send(&r, "name=a.txt", "1", b"abc".to_vec(), None).await;
        assert_eq!((st, v["item"]["name"].as_str()), (StatusCode::OK, Some("a.txt")), "{v}");
        r.fake.modes.lock().unwrap().push(Mode::LostBefore);
        let (st, v) = send(&r, "parent=F::bola&name=b.txt", "1", b"abc".to_vec(), None).await;
        assert_eq!((st, code(&v)), (StatusCode::GATEWAY_TIMEOUT, "unconfirmed"));
        assert_eq!(r.fake.writes().len(), 2, "nada repetido");
        assert_eq!(state_of(&r, "F::bola").as_deref(), Some(""));
        assert_eq!(staged_left(&r), 0);
    }

    #[tokio::test]
    async fn a_logout_during_the_write_stores_nothing() {
        let r = synced("w-logout");
        let hold = Arc::new(Semaphore::new(0));
        *r.fake.write_hold.lock().unwrap() = Some(hold.clone());
        let task = {
            let app = r.app.clone();
            tokio::spawn(async move {
                let req = HttpRequest::builder()
                    .method("POST")
                    .uri("/drive/items/FILE::pdf/trash")
                    .header("authorization", format!("Bearer {TOKEN}"))
                    .header("x-company-id", "1")
                    .header("content-type", "application/json")
                    .body(Body::from(json!({ "etag": "e-FILE::pdf" }).to_string()))
                    .unwrap();
                json_of(app.oneshot(req).await.unwrap()).await
            })
        };
        for _ in 0..400 {
            if !r.fake.writes().is_empty() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        r.book.invalidate(Duration::from_millis(50)).await;
        {
            let _gate = r.deps.gate.lock().await;
            std::fs::remove_dir_all(r.dir.join("libraries")).unwrap();
        }
        hold.add_permits(10);
        let (st, v) = tokio::time::timeout(Duration::from_secs(10), task)
            .await
            .unwrap()
            .unwrap();
        assert_eq!((st, code(&v)), (StatusCode::CONFLICT, "not_synced"));
        assert!(!r.dir.join("libraries").exists(), "a gravação recriou a biblioteca");
    }

    #[tokio::test]
    async fn only_the_owner_company_writes_and_ids_are_checked() {
        let r = synced("w-owner");
        for uri in [
            "/drive/folders",
            "/drive/items/FILE::pdf/rename",
            "/drive/items/FILE::pdf/move",
            "/drive/items/FILE::pdf/trash",
            "/drive/trash/FILE::pdf/restore",
        ] {
            let body = json!({ "etag": "e-FILE::pdf", "name": "x", "destination": "F::bola" });
            let (st, v) = post_as(&r, uri, "2", body).await;
            assert_eq!((st, code(&v)), (StatusCode::FORBIDDEN, "not_owner"), "{uri}");
        }
        let (st, v) = post(&r, "/drive/items/%2E%2E/trash", json!({ "etag": "e" })).await;
        assert_eq!((st, code(&v)), (StatusCode::BAD_REQUEST, "bad_id"));
        let (st, _) = post(&r, "/drive/items/FILE::nunca/trash", json!({ "etag": "e" })).await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        assert!(r.fake.writes().is_empty());
    }

    #[tokio::test]
    async fn recents_are_listed_live_and_downloadable() {
        let r = synced("w-recents");
        let mut doc = it("FILE::recente", "carta", Some("pdf"), "FILE", Some(1000));
        doc.parent_id = Some("F::longe".into());
        r.fake.script(
            "RECENTS",
            Script::Items(vec![doc, it("F::pasta", "pasta", None, "FOLDER", None)]),
        );
        let (st, v) = get(&r.app, "/drive/recents").await;
        assert_eq!((st, ids(&v)), (StatusCode::OK, vec!["FILE::recente".to_string()]));
        assert!(v["items"][0]["openedAt"].is_string());
        let res = http(&r.app, "/drive/items/FILE::recente/download", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
    }
}
