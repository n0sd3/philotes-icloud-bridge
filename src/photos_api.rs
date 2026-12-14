//! Rotas de leitura de Fotos (B4): `/photos/counts`, `/photos`, `/photos/albums`,
//! `/photos/albums/{id}`, `/photos/{id}/thumb` e `/photos/{id}/original`. Só leitura: nada é
//! escrito no iCloud, e o agendador só traz as descrições (metadados) das fotos.
//!
//! As listas leem a cópia local como as de Notas (`open_reader`, 409 `not_synced` até o
//! primeiro pass de **fotos** gravar o marcador). Foto escondida ou apagada não aparece em
//! lista nenhuma, e a miniatura e o original dela também são 404.
//!
//! Imagens: o crate só sabe baixar um arquivo inteiro para o disco (`fetch_to_file`), sem
//! `Range` e sem entregar o fluxo. Por isso o bridge pega do crate só o que ele faz de
//! protocolo (`photos::links`: a consulta ao CloudKit que dá os endereços, que expiram e nunca
//! são guardados) e faz ele mesmo o GET com o cliente da sessão (que só alcança a Apple):
//! - miniatura: baixada inteira (pequena, com teto), gravada no cache em disco e servida;
//! - original: repassada como fluxo, sem juntar o arquivo na memória, com `Range` repassado.
//!
//! Nada sensível em erro/log: o endereço de download é um link assinado, então todo erro de
//! rede vira um código fixo com `detail` vazio.

use crate::notes_api::{bad_query, blocking, err, open_reader_dirs, DEFAULT_LIMIT, MAX_LIMIT};
use crate::photo_cache::ThumbCache;
use crate::server::{ApiError, AppState, Engine};
use crate::sync::iso;
use axum::body::{Body, Bytes};
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{header, HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::Json;
use quince_core::photos::{After, Album, Kind, Photo, Source, View};
use quince_core::Library;
use quince_icloud::photos::Links;
use quince_icloud::shared_collections::Place;
use futures_util::{StreamExt, TryStreamExt};
use serde::Deserialize;
use sha2::{Digest, Sha256};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{Mutex, OnceCell, Semaphore};

const SERVICE: &str = quince_sync::pass::PHOTOS;
const MAX_ID_LEN: usize = 128;
/// Uma miniatura maior que isso não é miniatura: vira erro em vez de memória.
const MAX_THUMB_BYTES: usize = 16 << 20;
/// Prazo para baixar uma miniatura inteira (o original não tem: é fluxo).
const THUMB_DEADLINE: Duration = Duration::from_secs(60);
const CACHE_DIR: &str = "photo-cache";
/// Quantas miniaturas se resolvem e baixam ao mesmo tempo.
const THUMB_PERMITS: usize = 6;
/// Fim de qualquer id no keyset (maior que todos), para começar um mês pelo fim.
const ID_MAX: &str = "\u{10FFFF}";

// ---- ponto de troca da rede ---------------------------------------------------------------

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Endereços de download de uma foto e o cliente HTTP que os alcança.
pub struct Resolved {
    pub http: reqwest::Client,
    pub links: Links,
}

/// De onde vêm os endereços. O crate não deixa trocar a URL base (o cliente da sessão só
/// alcança a Apple, e a consulta ao CloudKit usa esse mesmo cliente), então os testes trocam
/// esta peça inteira por um servidor local falso.
pub trait LinkSource: Send + Sync {
    fn resolve(&self, photo: Photo, place: Option<Place>) -> BoxFut<'_, Result<Option<Resolved>, ApiError>>;
}

/// A implementação de produção: consulta o CloudKit com a sessão do `Engine`.
pub struct AppleLinks {
    pub engine: Arc<Mutex<Engine>>,
}

impl LinkSource for AppleLinks {
    fn resolve(&self, photo: Photo, place: Option<Place>) -> BoxFut<'_, Result<Option<Resolved>, ApiError>> {
        Box::pin(async move {
            // Com o mutex só o tempo de copiar o que a consulta precisa; a rede vem depois.
            let (http, root, params) = {
                let mut e = self.engine.lock().await;
                if !e.connected().await {
                    return Err(err(StatusCode::CONFLICT, "not_connected"));
                }
                let Some(root) = e.client.session().service_url("ckdatabasews") else {
                    return Err(err(StatusCode::SERVICE_UNAVAILABLE, "not_offered"));
                };
                (e.client.http().clone(), root, e.client.service_params())
            };
            let found = quince_icloud::photos::links(&http, &root, params, place.as_ref(), &photo.master, &photo.id)
                .await
                // Sem o texto do erro: ele pode carregar endereço assinado.
                .map_err(|_| err(StatusCode::BAD_GATEWAY, "apple_error"))?;
            Ok(found.map(|links| Resolved { http, links }))
        })
    }
}

/// Resultado de uma miniatura em voo: os bytes e o tipo, ou o erro (status e código fixos).
type Flight = Result<(Bytes, &'static str), (StatusCode, &'static str)>;

/// O que as rotas de imagem usam além da biblioteca.
pub struct PhotosDeps {
    pub source: Arc<dyn LinkSource>,
    pub cache: ThumbCache,
    /// Limita as miniaturas resolvidas/baixadas ao mesmo tempo.
    permits: Semaphore,
    /// Miniaturas em voo por (época, nome do cache): pedidos iguais esperam o mesmo download.
    flights: std::sync::Mutex<HashMap<String, Arc<OnceCell<Flight>>>>,
}

impl PhotosDeps {
    pub fn new(source: Arc<dyn LinkSource>, cache: ThumbCache) -> Self {
        Self {
            source,
            cache,
            permits: Semaphore::new(THUMB_PERMITS),
            flights: std::sync::Mutex::new(HashMap::new()),
        }
    }

    pub fn production(engine: Arc<Mutex<Engine>>) -> Self {
        Self::new(Arc::new(AppleLinks { engine }), ThumbCache::from_env())
    }
}

// ---- validações ---------------------------------------------------------------------------

/// Id vindo da URL, antes de tocar disco ou rede.
pub(crate) fn check_id(id: &str) -> Result<(), ApiError> {
    check_id_max(id, MAX_ID_LEN)
}

/// [`check_id`] com outro teto de comprimento (os ids do Drive são mais longos).
pub(crate) fn check_id_max(id: &str, max: usize) -> Result<(), ApiError> {
    let bad = id.is_empty()
        || id.len() > max
        || id == "."
        || id == ".."
        || id.chars().any(|c| c == '/' || c == '\\' || c.is_control());
    if bad {
        Err(err(StatusCode::BAD_REQUEST, "bad_id"))
    } else {
        Ok(())
    }
}

// ---- calendário (mês no fuso do SKYKEEP_TZ) -----------------------------------------------

/// Dias desde 1970-01-01 de uma data civil (calendário gregoriano proléptico).
pub(crate) fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let mp = (m + 9) % 12;
    let doy = (153 * mp + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

/// `YYYY-MM` → (ano, mês); outra coisa é `None`.
fn parse_month(raw: &str) -> Option<(i64, i64)> {
    let (y, m) = raw.split_once('-')?;
    if y.len() != 4 || m.len() != 2 || !y.bytes().all(|b| b.is_ascii_digit()) || !m.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (y, m): (i64, i64) = (y.parse().ok()?, m.parse().ok()?);
    ((1970..=9999).contains(&y) && (1..=12).contains(&m)).then_some((y, m))
}

/// `[início, fim)` em segundos Unix UTC do mês civil `(ano, mês)` no fuso de deslocamento
/// `offset` (segundos a leste de Greenwich).
pub(crate) fn month_bounds(year: i64, month: i64, offset: i64) -> (i64, i64) {
    let (ny, nm) = if month == 12 { (year + 1, 1) } else { (year, month + 1) };
    (
        days_from_civil(year, month, 1) * 86_400 - offset,
        days_from_civil(ny, nm, 1) * 86_400 - offset,
    )
}

// ---- listas -------------------------------------------------------------------------------

fn item(p: &Photo) -> Value {
    let video = p.kind == Kind::Video;
    let mut v = json!({
        "id": p.id,
        "takenAt": iso(p.taken_at),
        "kind": if video { "video" } else { "photo" },
        "width": p.width,
        "height": p.height,
        "favorite": p.favorite,
    });
    if video {
        if let Some(d) = p.duration.filter(|d| d.is_finite() && *d >= 0.0) {
            v["durationMs"] = json!((d * 1000.0).round() as i64);
        }
    }
    v
}

fn album_json(a: &Album, count: i64) -> Value {
    json!({ "id": a.id, "name": a.name, "count": count })
}

fn albums_of(lib: &Library) -> Result<Vec<Value>, ApiError> {
    Ok(lib
        .albums_counted()
        .map_err(crate::server::internal)?
        .iter()
        .filter(|(a, _, _)| !a.folder)
        .map(|(a, n, _)| album_json(a, *n))
        .collect())
}

pub async fn counts(State(st): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let (lib, _, _) = open_reader_dirs(&st, &headers, SERVICE).await?;
    blocking(move || {
        let n = |v| lib.photo_count(v).map_err(crate::server::internal);
        Ok(Json(json!({
            "all": n(View::Library)?,
            "favorites": n(View::Favorites)?,
            "videos": n(View::Videos)?,
            "screenshots": n(View::Screenshots)?,
            "albums": albums_of(&lib)?,
        })))
    })
    .await
}

#[derive(Deserialize)]
pub struct ListQuery {
    view: Option<String>,
    month: Option<String>,
    limit: Option<i64>,
    cursor: Option<String>,
}

fn view_of(raw: Option<&str>) -> Result<View, ApiError> {
    match raw.filter(|v| !v.is_empty()) {
        None | Some("all") => Ok(View::Library),
        Some("favorites") => Ok(View::Favorites),
        Some("videos") => Ok(View::Videos),
        Some("screenshots") => Ok(View::Screenshots),
        Some(_) => Err(err(StatusCode::BAD_REQUEST, "bad_query")),
    }
}

/// Cursor `v2:` = hex de `<takenAt>:<id>` do último item entregue (o keyset do crate).
const CURSOR_V2: &str = "v2:";

fn encode_cursor(p: &Photo) -> String {
    format!("{CURSOR_V2}{}", hex(format!("{}:{}", p.taken_at, p.id).as_bytes()))
}

/// `None` sem cursor; `v1:` (o antigo, por posição), lixo ou id estranho são `bad_cursor`.
fn decode_cursor(raw: Option<&str>) -> Result<Option<After>, ApiError> {
    let bad = || err(StatusCode::BAD_REQUEST, "bad_cursor");
    let Some(raw) = raw.filter(|c| !c.is_empty()) else { return Ok(None) };
    let digits = raw.strip_prefix(CURSOR_V2).ok_or_else(bad)?;
    if digits.len() % 2 != 0 || !digits.is_ascii() {
        return Err(bad());
    }
    let bytes: Vec<u8> = (0..digits.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&digits[i..i + 2], 16))
        .collect::<Result<_, _>>()
        .map_err(|_| bad())?;
    let text = String::from_utf8(bytes).map_err(|_| bad())?;
    let (key, id) = text.split_once(':').ok_or_else(bad)?;
    let key: i64 = key.parse().map_err(|_| bad())?;
    check_id(id).map_err(|_| bad())?;
    Ok(Some(After { key, id: id.to_string() }))
}

/// Uma página de `source` pelo keyset do crate (`photo_page`): só lê `limit + 1` linhas, em vez
/// de montar o índice da visão inteira. Com `range` (mês, `[de, até)`), a ordem é decrescente:
/// começa pelo fim do mês (um `after` sintético) e para ao passar do início. Álbum não tem
/// keyset no crate: ele caminha até a foto do cursor dentro do álbum (pequeno), por id.
fn page_of(lib: &Library, source: &Source, after: Option<After>, range: Option<(i64, i64)>, limit: usize) -> Result<Value, ApiError> {
    let start = match range {
        Some((_, to)) if after.as_ref().map_or(true, |a| a.key >= to) => Some(After { key: to, id: ID_MAX.into() }),
        _ => after,
    };
    let mut photos = lib.photo_page(source, None, start.as_ref(), limit.saturating_add(1)).map_err(crate::server::internal)?;
    if let Some((from, _)) = range {
        let keep = photos.iter().take_while(|p| p.taken_at >= from).count();
        photos.truncate(keep);
    }
    let more = photos.len() > limit;
    photos.truncate(limit);
    let next = if more { photos.last().map(encode_cursor) } else { None };
    let items: Vec<Value> = photos.iter().map(item).collect();
    Ok(json!({ "items": items, "nextCursor": next }))
}

pub async fn list(
    State(st): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(bad_query)?;
    let after = decode_cursor(query.cursor.as_deref())?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT) as usize;
    let view = view_of(query.view.as_deref())?;
    let month = match query.month.as_deref().filter(|m| !m.is_empty()) {
        None => None,
        Some(m) => {
            let (y, mo) = parse_month(m).ok_or_else(|| err(StatusCode::BAD_REQUEST, "bad_query"))?;
            Some(month_bounds(y, mo, st.clock.offset()))
        }
    };
    let (lib, _, _) = open_reader_dirs(&st, &headers, SERVICE).await?;
    blocking(move || Ok(Json(page_of(&lib, &Source::View(view), after, month, limit)?))).await
}

pub async fn albums(State(st): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let (lib, _, _) = open_reader_dirs(&st, &headers, SERVICE).await?;
    blocking(move || Ok(Json(json!({ "items": albums_of(&lib)? })))).await
}

#[derive(Deserialize)]
pub struct AlbumQuery {
    limit: Option<i64>,
    cursor: Option<String>,
}

pub async fn album(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    query: Result<Query<AlbumQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    check_id(&id)?;
    let Query(query) = query.map_err(bad_query)?;
    let after = decode_cursor(query.cursor.as_deref())?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT) as usize;
    let (lib, _, _) = open_reader_dirs(&st, &headers, SERVICE).await?;
    blocking(move || {
        // Pasta de álbuns e id desconhecido são o mesmo 404.
        let known = lib
            .albums()
            .map_err(crate::server::internal)?
            .iter()
            .any(|a| a.id == id && !a.folder);
        if !known {
            return Err(err(StatusCode::NOT_FOUND, "not_found"));
        }
        // Ordem do álbum (a do app: posição no álbum, depois a data).
        Ok(Json(page_of(&lib, &Source::Album(id), after, None, limit)?))
    })
    .await
}

// ---- imagens ------------------------------------------------------------------------------

/// A foto que as listas mostram (nem escondida nem apagada) e onde a Apple a guarda.
fn visible_photo(lib: &Library, id: &str) -> Result<(Photo, Option<Place>), ApiError> {
    let photo = lib
        .photo(id)
        .map_err(crate::server::internal)?
        .filter(|p| !p.hidden && !p.deleted)
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "not_found"))?;
    let place = quince_sync::photos::library_place(lib, id).map_err(crate::server::internal)?;
    Ok((photo, place))
}

/// Parte do nome de arquivo do cache vinda de texto livre: só `[A-Za-z0-9_-]`.
pub(crate) fn name_part(raw: &str) -> String {
    raw.chars().map(|c| if c.is_ascii_alphanumeric() || c == '-' || c == '_' { c } else { '_' }).collect()
}

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

/// Nome do arquivo no cache: SHA-256 (hex) de (conta, id, tamanho, versão da foto), cada campo
/// com o comprimento na frente para dois conjuntos de campos nunca darem a mesma entrada.
fn cache_name(account: &str, id: &str, size: Size, tag: Option<&str>) -> String {
    let mut h = Sha256::new();
    for part in [account, id, size.letter().to_string().as_str(), tag.unwrap_or("")] {
        h.update((part.len() as u64).to_le_bytes());
        h.update(part.as_bytes());
    }
    hex(&h.finalize())
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum Size {
    S,
    M,
}

impl Size {
    fn letter(self) -> char {
        match self {
            Size::S => 's',
            Size::M => 'm',
        }
    }
    /// `s`: miniatura, senão média; `m`: média, senão miniatura. Nunca o original (poderia
    /// ser um vídeo de gigabytes).
    fn pick(self, l: &Links) -> Option<String> {
        match self {
            Size::S => l.thumb.clone().or_else(|| l.medium.clone()),
            Size::M => l.medium.clone().or_else(|| l.thumb.clone()),
        }
    }
}

#[derive(Deserialize)]
pub struct ThumbQuery {
    size: Option<String>,
}

/// O tipo da imagem pelos primeiros bytes (a miniatura é entregue com o tipo real, não com o
/// que o servidor disse).
pub(crate) fn sniff_image(b: &[u8]) -> Option<&'static str> {
    if b.starts_with(&[0xFF, 0xD8, 0xFF]) {
        Some("image/jpeg")
    } else if b.starts_with(&[0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A]) {
        Some("image/png")
    } else if b.starts_with(b"GIF87a") || b.starts_with(b"GIF89a") {
        Some("image/gif")
    } else if b.len() >= 12 && &b[0..4] == b"RIFF" && &b[8..12] == b"WEBP" {
        Some("image/webp")
    } else if b.len() >= 12 && &b[4..8] == b"ftyp" {
        match &b[8..12] {
            b"avif" | b"avis" => Some("image/avif"),
            b"heic" | b"heix" | b"hevc" | b"hevx" | b"heim" | b"heis" | b"mif1" | b"msf1" => Some("image/heic"),
            _ => None,
        }
    } else {
        None
    }
}

fn image_response(bytes: Bytes, mime: &'static str) -> Response {
    let mut r = Response::new(Body::from(bytes));
    let h = r.headers_mut();
    h.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
    h.insert(header::CACHE_CONTROL, HeaderValue::from_static("private, max-age=86400"));
    h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
    r
}

fn upstream_unreachable() -> ApiError {
    err(StatusCode::BAD_GATEWAY, "apple_unreachable")
}

fn tuple(e: ApiError) -> (StatusCode, &'static str) {
    (e.0, e.1)
}

/// GET no endereço assinado. O 330 da Apple (outro endereço em `Location`) é seguido uma vez,
/// como o crate faz. `identity` para o tamanho e as faixas valerem para o arquivo como ele é.
pub(crate) async fn get_upstream(http: &reqwest::Client, url: &str, range: Option<&str>) -> Result<reqwest::Response, ApiError> {
    let send = |u: String| {
        let mut rb = http.get(u).header(header::ACCEPT_ENCODING, "identity");
        if let Some(r) = range {
            rb = rb.header(header::RANGE, r);
        }
        rb.send()
    };
    let mut res = send(url.to_string()).await.map_err(|_| upstream_unreachable())?;
    if res.status().as_u16() == 330 {
        let moved = res
            .headers()
            .get(header::LOCATION)
            .and_then(|l| l.to_str().ok())
            .and_then(|l| res.url().join(l).ok());
        if let Some(moved) = moved {
            res = send(moved.to_string()).await.map_err(|_| upstream_unreachable())?;
        }
    }
    Ok(res)
}

pub async fn thumb(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    query: Result<Query<ThumbQuery>, QueryRejection>,
) -> Result<Response, ApiError> {
    check_id(&id)?;
    let Query(query) = query.map_err(bad_query)?;
    let size = match query.size.as_deref().filter(|s| !s.is_empty()) {
        None | Some("s") => Size::S,
        Some("m") => Size::M,
        Some(_) => return Err(err(StatusCode::BAD_REQUEST, "bad_query")),
    };
    // Anotada antes de abrir: um logout daqui em diante invalida tudo o que este pedido fizer.
    let epoch = st.book.epoch();
    let (lib, state_dir, lib_dir) = open_reader_dirs(&st, &headers, SERVICE).await?;
    let lookup = id.clone();
    let (photo, place) = blocking(move || visible_photo(&lib, &lookup)).await?;
    let account = lib_dir.file_name().map(|n| n.to_string_lossy().into_owned()).unwrap_or_default();
    let name = cache_name(&account, &id, size, photo.change_tag.as_deref());
    let root = state_dir.join(CACHE_DIR);

    // Pedidos iguais (mesma época e mesma miniatura) esperam um só download.
    let deps = st.photos.clone();
    let key = format!("{epoch}:{name}");
    let cell = deps.flights.lock().unwrap_or_else(|p| p.into_inner()).entry(key.clone()).or_default().clone();
    let out = cell
        .get_or_init(|| fetch_thumb(deps.clone(), st.book.clone(), epoch, root, name, photo, place, size))
        .await
        .clone();
    {
        let mut m = deps.flights.lock().unwrap_or_else(|p| p.into_inner());
        if m.get(&key).is_some_and(|c| Arc::ptr_eq(c, &cell)) {
            m.remove(&key);
        }
    }
    let (bytes, mime) = out.map_err(|(s, c)| err(s, c))?;
    // Logout no meio do pedido: nada é servido.
    if st.book.epoch() != epoch {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    Ok(image_response(bytes, mime))
}

/// O trabalho de uma miniatura: cache em disco, senão (com vaga no semáforo) resolve o endereço,
/// baixa inteira e grava no cache.
#[allow(clippy::too_many_arguments)]
async fn fetch_thumb(
    deps: Arc<PhotosDeps>,
    book: Arc<crate::sync::SyncBook>,
    epoch: u64,
    root: std::path::PathBuf,
    name: String,
    photo: Photo,
    place: Option<Place>,
    size: Size,
) -> Flight {
    let cached = {
        let (d, r, n) = (deps.clone(), root.clone(), name.clone());
        blocking(move || Ok(d.cache.get(&r, &n))).await.map_err(tuple)?
    };
    if let Some(bytes) = cached {
        if let Some(mime) = sniff_image(&bytes) {
            return Ok((Bytes::from(bytes), mime));
        }
    }
    let _permit = deps.permits.acquire().await.map_err(|_| (StatusCode::INTERNAL_SERVER_ERROR, "internal"))?;
    let resolved = deps
        .source
        .resolve(photo, place)
        .await
        .map_err(tuple)?
        .ok_or((StatusCode::NOT_FOUND, "not_found"))?;
    let url = size.pick(&resolved.links).ok_or((StatusCode::NOT_FOUND, "no_thumb"))?;
    let fetched = tokio::time::timeout(THUMB_DEADLINE, async {
        let mut res = get_upstream(&resolved.http, &url, None).await.map_err(tuple)?;
        if !res.status().is_success() {
            return Err((StatusCode::BAD_GATEWAY, "apple_error"));
        }
        let hinted = res.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()).map(str::to_string);
        let mut buf: Vec<u8> = Vec::new();
        while let Some(chunk) = res.chunk().await.map_err(|_| tuple(upstream_unreachable()))? {
            if buf.len() + chunk.len() > MAX_THUMB_BYTES {
                return Err((StatusCode::BAD_GATEWAY, "apple_error"));
            }
            buf.extend_from_slice(&chunk);
        }
        Ok((Bytes::from(buf), hinted))
    })
    .await
    .map_err(|_| (StatusCode::GATEWAY_TIMEOUT, "apple_timeout"))??;
    let (bytes, hinted) = fetched;
    let sniffed = sniff_image(&bytes);
    // Sem assinatura conhecida só vale um tipo `image/*` declarado, e não vai para o cache.
    let mime = sniffed
        .or_else(|| hinted.as_deref().and_then(image_mime))
        .ok_or((StatusCode::BAD_GATEWAY, "apple_error"))?;
    // Logout no meio do download: nada é servido nem gravado.
    if book.epoch() != epoch {
        return Err((StatusCode::CONFLICT, "not_synced"));
    }
    if sniffed.is_some() {
        let (d, b, held) = (deps.clone(), book.clone(), bytes.clone());
        let _ = blocking(move || Ok(d.cache.put(&root, &name, &held, &|| b.epoch() == epoch))).await;
    }
    Ok((bytes, mime))
}

/// O `image/*` de um Content-Type declarado, se for um tipo simples e conhecido pelo nome.
fn image_mime(declared: &str) -> Option<&'static str> {
    match declared.split(';').next()?.trim().to_ascii_lowercase().as_str() {
        "image/jpeg" | "image/jpg" => Some("image/jpeg"),
        "image/png" => Some("image/png"),
        "image/gif" => Some("image/gif"),
        "image/webp" => Some("image/webp"),
        "image/heic" => Some("image/heic"),
        "image/avif" => Some("image/avif"),
        _ => None,
    }
}

// ---- original -----------------------------------------------------------------------------

/// Uma faixa pedida, já validada na sintaxe.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Spec {
    /// `a-b` ou `a-`.
    From(u64, Option<u64>),
    /// `-n`: os últimos n bytes.
    Suffix(u64),
}

impl Spec {
    pub(crate) fn header(self) -> String {
        match self {
            Spec::From(a, Some(b)) => format!("bytes={a}-{b}"),
            Spec::From(a, None) => format!("bytes={a}-"),
            Spec::Suffix(n) => format!("bytes=-{n}"),
        }
    }
}

/// O pedido de faixa do cliente.
#[derive(Debug, PartialEq)]
pub(crate) enum RangeReq {
    /// Sem `Range`: o arquivo todo.
    Whole,
    Slice(Spec),
    /// Mal formada ou com mais de uma faixa: 416. Só a sintaxe é conferida aqui; se a faixa
    /// cai além do fim, quem decide é a Apple (ou, se ela ignorar o `Range`, o fatiamento local).
    Unsatisfiable,
}

/// `bytes=a-b`, `bytes=a-` ou `bytes=-n`; só uma faixa.
pub(crate) fn parse_range(raw: Option<&HeaderValue>) -> RangeReq {
    let Some(raw) = raw else { return RangeReq::Whole };
    let Some(spec) = raw.to_str().ok().and_then(|s| s.trim().strip_prefix("bytes=")) else {
        return RangeReq::Unsatisfiable;
    };
    let spec = spec.trim();
    if spec.contains(',') {
        return RangeReq::Unsatisfiable;
    }
    let Some((a, b)) = spec.split_once('-') else { return RangeReq::Unsatisfiable };
    let (a, b) = (a.trim(), b.trim());
    let num = |s: &str| -> Option<u64> { (!s.is_empty() && s.bytes().all(|c| c.is_ascii_digit())).then(|| s.parse().ok()).flatten() };
    match (a.is_empty(), b.is_empty()) {
        (true, true) => RangeReq::Unsatisfiable,
        (true, false) => match num(b) {
            Some(n) if n > 0 => RangeReq::Slice(Spec::Suffix(n)),
            _ => RangeReq::Unsatisfiable,
        },
        (false, open) => {
            let Some(start) = num(a) else { return RangeReq::Unsatisfiable };
            if open {
                return RangeReq::Slice(Spec::From(start, None));
            }
            match num(b) {
                Some(end) if end >= start => RangeReq::Slice(Spec::From(start, Some(end))),
                _ => RangeReq::Unsatisfiable,
            }
        }
    }
}

pub(crate) fn range_not_satisfiable(total: Option<u64>) -> Response {
    let mut r = (StatusCode::RANGE_NOT_SATISFIABLE, Json(json!({ "error": "bad_range", "detail": "" }))).into_response();
    if let Some(s) = total {
        if let Ok(v) = HeaderValue::from_str(&format!("bytes */{s}")) {
            r.headers_mut().insert(header::CONTENT_RANGE, v);
        }
    }
    r
}

/// Pula `skip` bytes do fluxo e entrega no máximo `take`; depois disso o fluxo acaba (e a
/// conexão com a Apple é largada).
fn slice_stream<S>(stream: S, skip: u64, take: u64) -> impl futures_util::Stream<Item = Result<Bytes, std::io::Error>>
where
    S: futures_util::Stream<Item = Result<Bytes, std::io::Error>>,
{
    stream
        .scan((skip, take), |st, item| {
            let out = match item {
                Err(e) => Some(Err(e)),
                Ok(b) => {
                    if st.1 == 0 {
                        return std::future::ready(None);
                    }
                    let len = b.len() as u64;
                    if st.0 >= len {
                        st.0 -= len;
                        None
                    } else {
                        let mut b = b.slice(st.0 as usize..);
                        st.0 = 0;
                        if b.len() as u64 > st.1 {
                            b.truncate(st.1 as usize);
                        }
                        st.1 -= b.len() as u64;
                        Some(Ok(b))
                    }
                }
            };
            std::future::ready(Some(out))
        })
        .filter_map(std::future::ready)
}

/// A extensão (sem ponto) e o tipo MIME de um UTI conhecido.
fn uti_info(uti: &str) -> Option<(&'static str, &'static str)> {
    Some(match uti {
        "public.jpeg" => ("jpg", "image/jpeg"),
        "public.png" => ("png", "image/png"),
        "com.compuserve.gif" => ("gif", "image/gif"),
        "public.heic" => ("heic", "image/heic"),
        "public.heif" => ("heif", "image/heif"),
        "public.tiff" => ("tiff", "image/tiff"),
        "org.webmproject.webp" => ("webp", "image/webp"),
        "com.adobe.raw-image" => ("dng", "image/x-adobe-dng"),
        "com.apple.quicktime-movie" => ("mov", "video/quicktime"),
        "public.mpeg-4" => ("mp4", "video/mp4"),
        "com.apple.m4v-video" => ("m4v", "video/x-m4v"),
        "public.avi" => ("avi", "video/x-msvideo"),
        "com.adobe.pdf" => ("pdf", "application/pdf"),
        _ => return None,
    })
}

/// O tipo MIME pela extensão do nome de arquivo (quando o UTI não é conhecido).
pub(crate) fn ext_mime(name: &str) -> Option<&'static str> {
    let ext = name.rsplit_once('.')?.1.to_ascii_lowercase();
    Some(match ext.as_str() {
        "jpg" | "jpeg" => "image/jpeg",
        "png" => "image/png",
        "gif" => "image/gif",
        "heic" => "image/heic",
        "heif" => "image/heif",
        "tif" | "tiff" => "image/tiff",
        "webp" => "image/webp",
        "dng" => "image/x-adobe-dng",
        "mov" => "video/quicktime",
        "mp4" => "video/mp4",
        "m4v" => "video/x-m4v",
        "avi" => "video/x-msvideo",
        _ => return None,
    })
}

/// Tipos que o original pode declarar; qualquer outro vira `application/octet-stream`.
pub(crate) const MIME_ALLOWED: &[&str] = &[
    "image/jpeg",
    "image/heic",
    "image/heif",
    "image/png",
    "image/gif",
    "image/webp",
    "image/tiff",
    "image/x-adobe-dng",
    "image/dng",
    "image/x-canon-cr2",
    "image/x-canon-cr3",
    "image/x-nikon-nef",
    "image/x-sony-arw",
    "video/quicktime",
    "video/mp4",
];

/// O tipo a declarar: o do servidor da Apple, se estiver na lista permitida; senão o do
/// UTI/extensão, se estiver nela; senão `application/octet-stream`.
fn original_mime(upstream: Option<&str>, photo: &Photo) -> &'static str {
    let allowed = |m: &str| MIME_ALLOWED.iter().copied().find(|a| *a == m);
    let declared = upstream.and_then(|u| allowed(u.split(';').next()?.trim().to_ascii_lowercase().as_str()));
    let own = photo
        .uti
        .as_deref()
        .and_then(uti_info)
        .map(|(_, m)| m)
        .or_else(|| photo.filename.as_deref().and_then(ext_mime))
        .and_then(allowed);
    declared.or(own).unwrap_or("application/octet-stream")
}

/// Nome de arquivo para o download: sem caminho, aspas, `\`, controles; sem ser só pontos.
pub(crate) fn sanitize_filename(raw: &str) -> Option<String> {
    let base = raw.rsplit(['/', '\\']).next().unwrap_or("");
    let mut out: String = base
        .chars()
        .filter(|c| !c.is_control() && !matches!(c, '"' | '\'' | '\\' | '/' | ';' | '%' | '<' | '>' | '|' | ':' | '*' | '?'))
        .collect();
    out = out.trim().trim_start_matches('.').trim().to_string();
    // Teto em bytes, sem cortar um caractere ao meio.
    while out.len() > 150 {
        out.pop();
    }
    (!out.is_empty() && out.chars().any(|c| c != '.')).then_some(out)
}

/// `Content-Disposition: attachment` com `filename=` ASCII e `filename*=UTF-8''…`.
pub(crate) fn disposition(photo: &Photo) -> String {
    let ext = photo.uti.as_deref().and_then(uti_info).map_or(
        if photo.kind == Kind::Video { "mov" } else { "bin" },
        |(e, _)| e,
    );
    let name = photo
        .filename
        .as_deref()
        .and_then(sanitize_filename)
        .map(|n| if n.rsplit_once('.').is_some_and(|(b, e)| !b.is_empty() && !e.is_empty()) { n } else { format!("{n}.{ext}") })
        .unwrap_or_else(|| format!("foto-{}.{ext}", name_part(&photo.id)));
    content_disposition(&name)
}

/// `attachment` com o nome (já sem caminho nem controles) em `filename=` ASCII e
/// `filename*=UTF-8''…`.
pub(crate) fn content_disposition(name: &str) -> String {
    let ascii: String = name.chars().map(|c| if c.is_ascii() { c } else { '_' }).collect();
    let mut star = String::new();
    for b in name.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'.' | b'_' | b'~') {
            star.push(b as char);
        } else {
            star.push_str(&format!("%{b:02X}"));
        }
    }
    format!("attachment; filename=\"{ascii}\"; filename*=UTF-8''{star}")
}

pub async fn original(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Result<Response, ApiError> {
    file(st, headers, id, false).await
}

/// A foto como o iPhone a mostra, em tamanho cheio: a versão editada, quando há uma
/// (o original é sempre como foi tirada).
pub async fn full(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Result<Response, ApiError> {
    file(st, headers, id, true).await
}

async fn file(st: AppState, headers: HeaderMap, id: String, full: bool) -> Result<Response, ApiError> {
    check_id(&id)?;
    let epoch = st.book.epoch();
    let (lib, _, _) = open_reader_dirs(&st, &headers, SERVICE).await?;
    let (photo, place) = blocking(move || visible_photo(&lib, &id)).await?;
    // Só a sintaxe é conferida aqui; a Apple decide se a faixa cabe no arquivo.
    let spec = match parse_range(headers.get(header::RANGE)) {
        RangeReq::Unsatisfiable => return Ok(range_not_satisfiable(None)),
        RangeReq::Whole => None,
        RangeReq::Slice(s) => Some(s),
    };
    let disp = disposition(&photo);
    let for_mime = photo.clone();
    let resolved = st
        .photos
        .source
        .resolve(photo, place)
        .await?
        .ok_or_else(|| err(StatusCode::NOT_FOUND, "not_found"))?;
    // Logout durante a consulta: o fluxo nem chega a abrir.
    if st.book.epoch() != epoch {
        return Err(err(StatusCode::CONFLICT, "not_synced"));
    }
    let links = resolved.links;
    // A Apple não dá JPEG cheio de GIF/WebP: o original é o que o navegador mostra (e anima).
    let plain = matches!(for_mime.uti.as_deref(), Some("com.compuserve.gif" | "org.webmproject.webp"));
    let (url, missing) = if full { (links.full.clone().or_else(|| links.original.clone().filter(|_| plain)), "no_full") } else { (links.original.clone(), "no_original") };
    let url = url.ok_or_else(|| err(StatusCode::NOT_FOUND, missing))?;
    let up = get_upstream(&resolved.http, &url, spec.map(Spec::header).as_deref()).await?;
    // O `full` é um JPEG da Apple, salvo quando é o próprio original (JPEG ou PNG).
    let mime = if full && links.original.as_ref() != Some(&url) {
        "image/jpeg"
    } else {
        original_mime(up.headers().get(header::CONTENT_TYPE).and_then(|v| v.to_str().ok()), &for_mime)
    };
    respond_stream(up, spec, mime, &disp).await
}

/// Entrega a resposta da Apple ao cliente como fluxo (o que `original` e o download do Drive
/// têm em comum): `spec` é o `Range` já validado, `mime` o tipo a declarar e `disp` o
/// `Content-Disposition`. Repassa 206/416 da Apple; se ela ignorar o `Range`, fatia aqui.
pub(crate) async fn respond_stream(
    up: reqwest::Response,
    spec: Option<Spec>,
    mime: &'static str,
    disp: &str,
) -> Result<Response, ApiError> {
    let status = up.status().as_u16();
    let total_of = |cr: &str| cr.rsplit('/').next().and_then(|n| n.parse::<u64>().ok());
    let upstream_cr = up
        .headers()
        .get(header::CONTENT_RANGE)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if status == 416 {
        return Ok(range_not_satisfiable(upstream_cr.as_deref().and_then(total_of)));
    }
    if status != 200 && status != 206 {
        return Err(err(StatusCode::BAD_GATEWAY, "apple_error"));
    }
    let length = up.content_length();
    let stream = up.bytes_stream().map_err(|_| std::io::Error::other("apple_stream"));
    // (status, Content-Range, Content-Length, Accept-Ranges, corpo)
    let (code, content_range, content_length, accept_ranges, body) = if status == 206 {
        // A Apple fez a faixa, e sem `Content-Range` o cliente não saberia onde ela cai.
        let Some(cr) = upstream_cr.filter(|c| HeaderValue::from_str(c).is_ok()) else {
            return Err(err(StatusCode::BAD_GATEWAY, "apple_error"));
        };
        (StatusCode::PARTIAL_CONTENT, Some(cr), length, true, Body::from_stream(stream))
    } else {
        match (spec, length) {
            // A Apple ignorou o `Range`: a faixa sai do fluxo inteiro, aqui.
            (Some(spec), Some(total)) => {
                let (start, end) = match spec {
                    Spec::From(a, _) if a >= total => return Ok(range_not_satisfiable(Some(total))),
                    Spec::From(a, b) => (a, b.map_or(total - 1, |b| b.min(total - 1))),
                    Spec::Suffix(_) if total == 0 => return Ok(range_not_satisfiable(Some(0))),
                    Spec::Suffix(n) => (total.saturating_sub(n), total - 1),
                };
                let len = end - start + 1;
                (
                    StatusCode::PARTIAL_CONTENT,
                    Some(format!("bytes {start}-{end}/{total}")),
                    Some(len),
                    true,
                    Body::from_stream(slice_stream(stream, start, len)),
                )
            }
            // Sem o total não há como fatiar nem anunciar faixas: o arquivo todo, sem `Accept-Ranges`.
            (Some(_), None) => (StatusCode::OK, None, None, false, Body::from_stream(stream)),
            (None, _) => (StatusCode::OK, None, length, length.is_some(), Body::from_stream(stream)),
        }
    };
    let mut out = Response::builder().status(code);
    {
        let h = out.headers_mut().expect("builder sem erro");
        h.insert(header::CONTENT_TYPE, HeaderValue::from_static(mime));
        if let Ok(v) = HeaderValue::from_str(disp) {
            h.insert(header::CONTENT_DISPOSITION, v);
        }
        if accept_ranges {
            h.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
        }
        h.insert(header::CACHE_CONTROL, HeaderValue::from_static("private, no-store"));
        h.insert("x-content-type-options", HeaderValue::from_static("nosniff"));
        if let Some(len) = content_length {
            h.insert(header::CONTENT_LENGTH, HeaderValue::from(len));
        }
        if let Some(cr) = content_range.and_then(|c| HeaderValue::from_str(&c).ok()) {
            h.insert(header::CONTENT_RANGE, cr);
        }
    }
    // Fluxo: cada pedaço vai ao cliente conforme chega; o arquivo nunca é juntado na memória, e
    // o erro do `reqwest` (que pode citar o endereço assinado) não chega ao hyper.
    out.body(body).map_err(crate::server::internal)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reminders_api::Clock;
    use crate::server::router_with_photos;
    use crate::sync::{synced_key, SyncBook};
    use axum::body::HttpBody;
    use axum::http::Request as HttpRequest;
    use axum::Router;
    use quince_core::photos::Photo;
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::path::{Path, PathBuf};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::mpsc;
    use std::sync::Mutex as StdMutex;
    use tower::ServiceExt;

    const TOKEN: &str = "t0123456789abcdef0123456789abcdef";
    const JPG_S: &[u8] = b"\xFF\xD8\xFF\xE0small-thumb-bytes";
    const JPG_M: &[u8] = b"\xFF\xD8\xFF\xE0medium-thumb-bytes-longer";

    fn orig_bytes() -> Vec<u8> {
        (0..1000u32).map(|i| (i % 251) as u8).collect()
    }

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bridge-photos-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    // ---- servidor HTTP falso em 127.0.0.1 (porta efêmera), sem rede externa ----

    struct Gate {
        tx: StdMutex<mpsc::Sender<()>>,
        rx: StdMutex<mpsc::Receiver<()>>,
    }
    impl Gate {
        fn new() -> Self {
            let (tx, rx) = mpsc::channel();
            Self { tx: StdMutex::new(tx), rx: StdMutex::new(rx) }
        }
        fn open(&self) {
            let _ = self.tx.lock().unwrap().send(());
        }
        fn wait(&self) {
            let _ = self.rx.lock().unwrap().recv_timeout(Duration::from_secs(10));
        }
    }

    struct Fake {
        thumb_hits: AtomicUsize,
        medium_hits: AtomicUsize,
        resolves: AtomicUsize,
        gated_started: AtomicUsize,
        ranges: StdMutex<Vec<String>>,
        gate: Gate,
        stream_gate: Gate,
        base: StdMutex<String>,
    }

    impl Fake {
        fn start() -> Arc<Fake> {
            let fake = Arc::new(Fake {
                thumb_hits: AtomicUsize::new(0),
                medium_hits: AtomicUsize::new(0),
                resolves: AtomicUsize::new(0),
                gated_started: AtomicUsize::new(0),
                ranges: StdMutex::new(Vec::new()),
                gate: Gate::new(),
                stream_gate: Gate::new(),
                base: StdMutex::new(String::new()),
            });
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            *fake.base.lock().unwrap() = format!("http://{}", listener.local_addr().unwrap());
            let f = fake.clone();
            std::thread::spawn(move || {
                for conn in listener.incoming() {
                    let Ok(conn) = conn else { break };
                    let f = f.clone();
                    std::thread::spawn(move || f.handle(conn));
                }
            });
            fake
        }

        fn url(&self, path: &str) -> String {
            format!("{}{path}", self.base.lock().unwrap())
        }

        fn handle(&self, mut s: std::net::TcpStream) {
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
            let range = text
                .lines()
                .find_map(|l| l.to_ascii_lowercase().starts_with("range:").then(|| l[6..].trim().to_string()));
            let head = |status: &str, ctype: &str, len: usize, extra: &str| {
                format!("HTTP/1.1 {status}\r\nContent-Type: {ctype}\r\nContent-Length: {len}\r\n{extra}Connection: close\r\n\r\n")
            };
            match path.as_str() {
                "/thumb" => {
                    self.thumb_hits.fetch_add(1, Ordering::SeqCst);
                    let _ = s.write_all(head("200 OK", "image/jpeg", JPG_S.len(), "").as_bytes());
                    let _ = s.write_all(JPG_S);
                }
                "/medium" => {
                    self.medium_hits.fetch_add(1, Ordering::SeqCst);
                    let _ = s.write_all(head("200 OK", "image/jpeg", JPG_M.len(), "").as_bytes());
                    let _ = s.write_all(JPG_M);
                }
                "/gated" => {
                    self.gated_started.fetch_add(1, Ordering::SeqCst);
                    self.gate.wait();
                    let _ = s.write_all(head("200 OK", "image/jpeg", JPG_S.len(), "").as_bytes());
                    let _ = s.write_all(JPG_S);
                }
                "/stream" => {
                    let _ = s.write_all(head("200 OK", "application/octet-stream", 10, "").as_bytes());
                    let _ = s.write_all(b"01234");
                    let _ = s.flush();
                    self.stream_gate.wait();
                    let _ = s.write_all(b"56789");
                }
                // A Apple que ignora o `Range`: sempre 200 com o arquivo todo.
                "/origno" => {
                    let all = orig_bytes();
                    if let Some(r) = &range {
                        self.ranges.lock().unwrap().push(r.clone());
                    }
                    let _ = s.write_all(head("200 OK", "application/octet-stream", all.len(), "").as_bytes());
                    let _ = s.write_all(&all);
                }
                // 206 sem `Content-Range`.
                "/origbad" => {
                    let _ = s.write_all(head("206 Partial Content", "application/octet-stream", 5, "").as_bytes());
                    let _ = s.write_all(b"01234");
                }
                "/orig" => {
                    let all = orig_bytes();
                    let total = all.len();
                    if let Some(r) = &range {
                        self.ranges.lock().unwrap().push(r.clone());
                        let spec = r.trim_start_matches("bytes=");
                        let (a, b) = spec.split_once('-').unwrap_or(("", ""));
                        let (start, end) = if a.is_empty() {
                            let n: usize = b.parse().unwrap_or(0);
                            (total.saturating_sub(n), total - 1)
                        } else {
                            (a.parse().unwrap_or(0), b.parse().unwrap_or(total - 1).min(total - 1))
                        };
                        if start >= total {
                            let h = head("416 Range Not Satisfiable", "text/plain", 0, &format!("Content-Range: bytes */{total}\r\n"));
                            let _ = s.write_all(h.as_bytes());
                            return;
                        }
                        let body = &all[start..=end];
                        let h = head("206 Partial Content", "application/octet-stream", body.len(), &format!("Content-Range: bytes {start}-{end}/{total}\r\n"));
                        let _ = s.write_all(h.as_bytes());
                        let _ = s.write_all(body);
                    } else {
                        let _ = s.write_all(head("200 OK", "application/octet-stream", total, "").as_bytes());
                        let _ = s.write_all(&all);
                    }
                }
                _ => {
                    let _ = s.write_all(head("404 Not Found", "text/plain", 0, "").as_bytes());
                }
            }
        }
    }

    struct FakeLinks(Arc<Fake>);

    impl LinkSource for FakeLinks {
        fn resolve(&self, photo: Photo, _place: Option<Place>) -> BoxFut<'_, Result<Option<Resolved>, ApiError>> {
            Box::pin(async move {
                self.0.resolves.fetch_add(1, Ordering::SeqCst);
                let f = &self.0;
                let links = match photo.id.as_str() {
                    "gated" => Links { thumb: Some(f.url("/gated")), ..Links::default() },
                    "stream" => Links { original: Some(f.url("/stream")), ..Links::default() },
                    "norange" => Links { original: Some(f.url("/origno")), ..Links::default() },
                    "badcr" => Links { original: Some(f.url("/origbad")), ..Links::default() },
                    _ => Links {
                        thumb: Some(f.url("/thumb")),
                        medium: Some(f.url("/medium")),
                        original: Some(f.url("/orig")),
                        full: Some(f.url("/medium")),
                        ..Links::default()
                    },
                };
                let http = reqwest::Client::builder().no_proxy().build().unwrap();
                Ok(Some(Resolved { http, links }))
            })
        }
    }

    // ---- biblioteca ----

    #[allow(clippy::too_many_arguments)]
    fn photo(id: &str, at: i64, kind: Kind, fav: bool, subtype: i64, name: Option<&str>, uti: &str) -> Photo {
        Photo {
            id: id.into(),
            master: format!("{id}-master"),
            taken_at: at,
            added_at: Some(at),
            kind,
            width: 4000,
            height: 3000,
            duration: (kind == Kind::Video).then_some(12.5),
            filename: name.map(str::to_string),
            size: Some(1000),
            uti: Some(uti.into()),
            favorite: fav,
            hidden: false,
            deleted: false,
            deleted_at: None,
            expunge_at: None,
            title: None,
            caption: None,
            rating: 0,
            keywords: vec![],
            latitude: None,
            longitude: None,
            rendered: 0,
            subtype,
            burst: None,
            burst_pick: false,
            burst_count: 0,
            live_size: None,
            change_tag: Some(format!("tag-{id}")),
        }
    }

    struct Rig {
        app: Router,
        dir: PathBuf,
        book: Arc<SyncBook>,
        fake: Arc<Fake>,
    }

    /// Conta conectada (dsid 42, dona 1). A biblioteca (se `synced`) tem, no fuso -03:00:
    /// novembro = p1 (30/11 23:30 local, já dia 1 em UTC), ta, tb (empatadas), p4 (captura de
    /// tela); dezembro = p3 (vídeo favorito), p2. Mais uma escondida e uma apagada.
    fn rig(name: &str, synced: bool, cache_bytes: u64) -> Rig {
        let dir = temp_dir(name);
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st"}"#,
        )
        .unwrap();
        std::fs::write(dir.join("owner"), "1").unwrap();
        let engine = Engine::open(&dir, None).unwrap();
        if synced {
            let lib_dir = engine.library_dir().expect("dsid no session.json");
            let mut lib = Library::open(&lib_dir).unwrap();
            let mut hidden = photo("hid", 1_701_500_100, Kind::Image, false, 0, None, "public.jpeg");
            hidden.hidden = true;
            let mut gone = photo("del", 1_701_500_200, Kind::Image, false, 0, None, "public.jpeg");
            gone.deleted = true;
            lib.put_photos(&[
                photo("p1", 1_701_397_800, Kind::Image, false, 0, Some("../../etc/passwd"), "public.jpeg"),
                photo("p2", 1_701_401_400, Kind::Image, false, 0, Some("Fé \"ão\"\r\nSet-Cookie: x.heic"), "public.heic"),
                photo("p3", 1_701_500_000, Kind::Video, true, 0, None, "com.apple.quicktime-movie"),
                photo("p4", 1_699_600_000, Kind::Image, false, 3, Some(".."), "public.png"),
                photo("ta", 1_701_300_000, Kind::Image, false, 0, None, "public.jpeg"),
                photo("tb", 1_701_300_000, Kind::Image, false, 0, None, "public.jpeg"),
                photo("gated", 1_701_300_100, Kind::Image, false, 0, None, "public.jpeg"),
                photo("stream", 1_701_300_200, Kind::Image, false, 0, Some("fluxo.jpg"), "public.jpeg"),
                photo("norange", 1_697_000_000, Kind::Image, false, 0, Some("a.jpg"), "public.jpeg"),
                photo("badcr", 1_696_900_000, Kind::Image, false, 0, Some("b.jpg"), "public.jpeg"),
                hidden,
                gone,
            ])
            .unwrap();
            let album = |id: &str, name: &str, pos: i64, folder: bool| Album {
                id: id.into(),
                name: name.into(),
                position: pos,
                change_tag: None,
                folder,
                parent: None,
                sort: None,
                sort_ascending: true,
            };
            lib.replace_albums(&[album("A1", "Viagem", 1, false), album("F1", "Pasta", 2, true)]).unwrap();
            lib.put_album_items(&[
                ("A1".into(), "p3".into(), 0),
                ("A1".into(), "p1".into(), 1),
                ("A1".into(), "hid".into(), 2),
            ])
            .unwrap();
            lib.set_state(&synced_key("photos"), "2023-11-14T22:13:20Z").unwrap();
        }
        let fake = Fake::start();
        let deps = Arc::new(PhotosDeps::new(Arc::new(FakeLinks(fake.clone())), ThumbCache::new(cache_bytes)));
        let book = Arc::new(SyncBook::open(&dir, 900));
        let engine = Arc::new(Mutex::new(engine));
        let app = router_with_photos(engine, book.clone(), TOKEN.into(), Clock::fixed(1_701_400_000, -3 * 3600), deps);
        Rig { app, dir, book, fake }
    }

    async fn call(app: &Router, uri: &str, company: &str, range: Option<&str>) -> Response {
        let mut b = HttpRequest::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company);
        if let Some(r) = range {
            b = b.header("range", r);
        }
        app.clone().oneshot(b.body(Body::empty()).unwrap()).await.unwrap()
    }

    async fn json_of(res: Response) -> (StatusCode, Value) {
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn get(app: &Router, uri: &str) -> (StatusCode, Value) {
        json_of(call(app, uri, "1", None).await).await
    }

    fn ids(v: &Value) -> Vec<String> {
        v["items"].as_array().unwrap().iter().map(|i| i["id"].as_str().unwrap().to_string()).collect()
    }

    fn cache_files(dir: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(dir.join(CACHE_DIR))
            .map(|d| d.flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect())
            .unwrap_or_default();
        v.sort();
        v
    }

    // ---- listas ----

    #[tokio::test]
    async fn counts_views_and_albums() {
        let r = rig("counts", true, 1 << 20);
        let (st, v) = get(&r.app, "/photos/counts").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["all"], 10);
        assert_eq!(v["favorites"], 1);
        assert_eq!(v["videos"], 1);
        assert_eq!(v["screenshots"], 1);
        // Pasta de álbuns não é álbum; a escondida não conta.
        assert_eq!(v["albums"], json!([{ "id": "A1", "name": "Viagem", "count": 2 }]));
        let (_, v) = get(&r.app, "/photos/albums").await;
        assert_eq!(v["items"], json!([{ "id": "A1", "name": "Viagem", "count": 2 }]));
    }

    #[tokio::test]
    async fn list_orders_by_date_then_id_and_shapes_items() {
        let r = rig("list", true, 1 << 20);
        let (st, v) = get(&r.app, "/photos").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ids(&v), ["p3", "p2", "p1", "stream", "gated", "ta", "tb", "p4", "norange", "badcr"]);
        assert_eq!(v["nextCursor"], Value::Null);
        let video = &v["items"][0];
        assert_eq!(video["kind"], "video");
        assert_eq!(video["durationMs"], 12500);
        assert_eq!(video["favorite"], true);
        assert_eq!(video["width"], 4000);
        assert_eq!(video["takenAt"], iso(1_701_500_000));
        let still = &v["items"][1];
        assert_eq!(still["kind"], "photo");
        assert!(still.get("durationMs").is_none());
    }

    #[tokio::test]
    async fn views_months_and_pagination() {
        let r = rig("views", true, 1 << 20);
        assert_eq!(ids(&get(&r.app, "/photos?view=favorites").await.1), ["p3"]);
        assert_eq!(ids(&get(&r.app, "/photos?view=videos").await.1), ["p3"]);
        assert_eq!(ids(&get(&r.app, "/photos?view=screenshots").await.1), ["p4"]);
        assert_eq!(ids(&get(&r.app, "/photos?view=all").await.1).len(), 10);
        // O mês é o do fuso local (-03:00): p1 (23:30 de 30/11) é novembro, embora já seja
        // dezembro em UTC; p2 (00:30 de 1/12) é dezembro.
        assert_eq!(
            ids(&get(&r.app, "/photos?month=2023-11").await.1),
            ["p1", "stream", "gated", "ta", "tb", "p4"]
        );
        assert_eq!(ids(&get(&r.app, "/photos?month=2023-12").await.1), ["p3", "p2"]);
        assert_eq!(ids(&get(&r.app, "/photos?month=2023-10").await.1), ["norange", "badcr"]);
        assert_eq!(ids(&get(&r.app, "/photos?month=2023-09").await.1), Vec::<String>::new());
        // Mês paginado de 2 em 2: o cursor carrega a chave do último item e a página para no início do mês.
        let mut seen = Vec::new();
        let mut cursor = String::new();
        loop {
            let (st, v) = get(&r.app, &format!("/photos?month=2023-11&limit=2{cursor}")).await;
            assert_eq!(st, StatusCode::OK);
            seen.extend(ids(&v));
            match v["nextCursor"].as_str() {
                Some(c) => {
                    assert!(c.starts_with("v2:"), "{c}");
                    cursor = format!("&cursor={c}");
                }
                None => break,
            }
        }
        assert_eq!(seen, ["p1", "stream", "gated", "ta", "tb", "p4"]);
        assert_eq!(ids(&get(&r.app, "/photos?view=videos&month=2023-11").await.1), Vec::<String>::new());
        // Páginas de 3: sem repetir nem pular, e o empate (ta/tb) fica estável.
        let mut seen = Vec::new();
        let mut cursor = String::new();
        loop {
            let uri = format!("/photos?limit=3{}", if cursor.is_empty() { String::new() } else { format!("&cursor={cursor}") });
            let (st, v) = get(&r.app, &uri).await;
            assert_eq!(st, StatusCode::OK);
            seen.extend(ids(&v));
            match v["nextCursor"].as_str() {
                Some(c) => cursor = c.to_string(),
                None => break,
            }
        }
        assert_eq!(seen, ["p3", "p2", "p1", "stream", "gated", "ta", "tb", "p4", "norange", "badcr"]);
        // Álbum: na ordem do álbum, sem a escondida; pasta e id desconhecido são 404.
        let (st, v) = get(&r.app, "/photos/albums/A1").await;
        assert_eq!((st, ids(&v)), (StatusCode::OK, vec!["p3".to_string(), "p1".to_string()]));
        let (_, v) = get(&r.app, "/photos/albums/A1?limit=1").await;
        assert_eq!(ids(&v), ["p3"]);
        let (_, v2) = get(&r.app, &format!("/photos/albums/A1?limit=1&cursor={}", v["nextCursor"].as_str().unwrap())).await;
        assert_eq!((ids(&v2), v2["nextCursor"].clone()), (vec!["p1".to_string()], Value::Null));
        assert_eq!(get(&r.app, "/photos/albums/F1").await.0, StatusCode::NOT_FOUND);
        assert_eq!(get(&r.app, "/photos/albums/nada").await.0, StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn bad_queries_are_400() {
        let r = rig("badq", true, 1 << 20);
        for uri in [
            "/photos?view=hidden",
            "/photos?view=1%20OR%201",
            "/photos?month=2023-13",
            "/photos?month=2023-00",
            "/photos?month=23-11",
            "/photos?month=2023-1",
            "/photos?month=abc",
            "/photos?cursor=lixo",
            "/photos?cursor=v1:3",
            "/photos?cursor=v2:zz",
            "/photos?cursor=v2:2f2f",
            "/photos?limit=x",
            "/photos/albums/A1?cursor=v1:-3",
            "/photos/albums/A1?cursor=v1:1",
        ] {
            let (st, v) = get(&r.app, uri).await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{uri}");
            assert!(v["error"] == "bad_query" || v["error"] == "bad_cursor", "{uri}: {v}");
        }
    }

    #[tokio::test]
    async fn not_synced_company_and_service_isolation() {
        let r = rig("gate", false, 1 << 20);
        for uri in ["/photos/counts", "/photos", "/photos/albums", "/photos/albums/A1", "/photos/p1/thumb", "/photos/p1/original"] {
            let (st, v) = get(&r.app, uri).await;
            assert_eq!(st, StatusCode::CONFLICT, "{uri}");
            assert_eq!(v["error"], "not_synced");
        }
        assert_eq!(r.fake.resolves.load(Ordering::SeqCst), 0);
        // Marcador de outro serviço não libera as fotos.
        let engine = Engine::open(&r.dir, None).unwrap();
        let mut lib = Library::open(&engine.library_dir().unwrap()).unwrap();
        lib.set_state(&synced_key("notes"), "x").unwrap();
        lib.set_state(&synced_key("reminders"), "x").unwrap();
        drop(lib);
        assert_eq!(get(&r.app, "/photos/counts").await.0, StatusCode::CONFLICT);
        // Outra empresa não lê nada, e sem token nem chega.
        let r = rig("gate2", true, 1 << 20);
        let (st, v) = json_of(call(&r.app, "/photos/counts", "2", None).await).await;
        assert_eq!((st, v["error"].clone()), (StatusCode::FORBIDDEN, json!("not_owner")));
        let req = HttpRequest::builder().uri("/photos/p1/thumb").header("x-company-id", "1").body(Body::empty()).unwrap();
        assert_eq!(r.app.clone().oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
    }

    // ---- ids ----

    #[tokio::test]
    async fn bad_ids_never_reach_disk_or_network() {
        let r = rig("ids", true, 1 << 20);
        for uri in [
            "/photos/%2E%2E/thumb",
            "/photos/%2E/thumb",
            "/photos/a%2Fb/thumb",
            "/photos/a%5Cb/original",
            "/photos/%00x/original",
            "/photos/%0Ax/thumb",
            "/photos/albums/%2E%2E",
            "/photos/albums/a%2Fb",
        ] {
            let (st, v) = get(&r.app, uri).await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{uri}");
            assert_eq!(v["error"], "bad_id");
        }
        assert_eq!(r.fake.resolves.load(Ordering::SeqCst), 0);
        assert!(cache_files(&r.dir).is_empty());
        assert!(!r.dir.join(CACHE_DIR).exists());
        // Desconhecida, escondida e apagada: 404, ainda sem rede.
        for id in ["nada", "hid", "del"] {
            for what in ["thumb", "original"] {
                assert_eq!(get(&r.app, &format!("/photos/{id}/{what}")).await.0, StatusCode::NOT_FOUND, "{id}/{what}");
            }
        }
        assert_eq!(r.fake.resolves.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn id_check_rules() {
        assert!(check_id("AbC_123-x=").is_ok());
        for bad in ["", ".", "..", "a/b", "a\\b", "a\nb", "a\0b", &"x".repeat(200)] {
            assert!(check_id(bad).is_err(), "{bad:?}");
        }
    }

    // ---- miniaturas ----

    #[tokio::test]
    async fn thumb_is_fetched_once_cached_privately_and_served_with_its_real_type() {
        let r = rig("thumb", true, 1 << 20);
        let res = call(&r.app, "/photos/p1/thumb?size=s", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_TYPE], "image/jpeg");
        assert_eq!(res.headers()[header::CACHE_CONTROL], "private, max-age=86400");
        let body = axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap();
        assert_eq!(&body[..], JPG_S);
        assert_eq!(r.fake.thumb_hits.load(Ordering::SeqCst), 1);
        // Segundo pedido: do disco, sem consultar a Apple de novo.
        let res = call(&r.app, "/photos/p1/thumb", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(&axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap()[..], JPG_S);
        assert_eq!((r.fake.thumb_hits.load(Ordering::SeqCst), r.fake.resolves.load(Ordering::SeqCst)), (1, 1));
        // Tamanho m é outra entrada.
        let res = call(&r.app, "/photos/p1/thumb?size=m", "1", None).await;
        assert_eq!(&axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap()[..], JPG_M);
        assert_eq!(r.fake.medium_hits.load(Ordering::SeqCst), 1);
        assert_eq!(cache_files(&r.dir).len(), 2);
        // Modos do cache: pasta 0700, arquivos 0600.
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mode = |p: &Path| std::fs::metadata(p).unwrap().permissions().mode() & 0o777;
            assert_eq!(mode(&r.dir.join(CACHE_DIR)), 0o700);
            for f in cache_files(&r.dir) {
                assert_eq!(mode(&r.dir.join(CACHE_DIR).join(f)), 0o600);
            }
        }
        // Tamanho inválido.
        let (st, v) = get(&r.app, "/photos/p1/thumb?size=xl").await;
        assert_eq!((st, v["error"].clone()), (StatusCode::BAD_REQUEST, json!("bad_query")));
    }

    #[tokio::test]
    async fn thumb_cache_respects_its_limit_dropping_the_least_recent() {
        // Cada miniatura tem 24 bytes; o teto cabe uma só (40).
        let r = rig("lru", true, 40);
        for id in ["p1", "p2"] {
            let res = call(&r.app, &format!("/photos/{id}/thumb"), "1", None).await;
            assert_eq!(res.status(), StatusCode::OK);
        }
        assert_eq!(r.fake.thumb_hits.load(Ordering::SeqCst), 2);
        assert_eq!(cache_files(&r.dir).len(), 1);
        // p1 foi descartada: busca de novo.
        let res = call(&r.app, "/photos/p1/thumb", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(r.fake.thumb_hits.load(Ordering::SeqCst), 3);
    }

    #[tokio::test]
    async fn a_download_in_flight_when_logout_happens_neither_serves_nor_writes() {
        let r = rig("inflight", true, 1 << 20);
        let app = r.app.clone();
        let task = tokio::spawn(async move { call(&app, "/photos/gated/thumb", "1", None).await.status() });
        for _ in 0..200 {
            if r.fake.gated_started.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        assert_eq!(r.fake.gated_started.load(Ordering::SeqCst), 1, "o download não começou");
        // O que o `/logout` faz com o livro: nova época (o pass em curso para).
        r.book.invalidate(Duration::from_millis(50)).await;
        r.fake.gate.open();
        let st = tokio::time::timeout(Duration::from_secs(10), task).await.unwrap().unwrap();
        assert_eq!(st, StatusCode::CONFLICT);
        assert!(cache_files(&r.dir).is_empty(), "o cache foi regravado depois do logout");
    }

    // ---- originais ----

    async fn text(res: Response) -> Vec<u8> {
        axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap().to_vec()
    }

    #[tokio::test]
    async fn full_serves_the_edited_picture_not_the_original() {
        let r = rig("full", true, 1 << 20);
        let res = call(&r.app, "/photos/p1/full", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_TYPE], "image/jpeg");
        assert!(text(res).await.ends_with("medium-thumb-bytes-longer".as_bytes()));
        let res = call(&r.app, "/photos/norange/full", "1", None).await;
        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn original_streams_whole_and_by_range() {
        let r = rig("orig", true, 1 << 20);
        let all = orig_bytes();
        let res = call(&r.app, "/photos/p1/original", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_LENGTH], "1000");
        assert_eq!(res.headers()[header::ACCEPT_RANGES], "bytes");
        // O servidor da Apple disse `octet-stream`: vale o tipo do UTI.
        assert_eq!(res.headers()[header::CONTENT_TYPE], "image/jpeg");
        assert_eq!(text(res).await, all);

        let res = call(&r.app, "/photos/p1/original", "1", Some("bytes=0-99")).await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 0-99/1000");
        assert_eq!(res.headers()[header::CONTENT_LENGTH], "100");
        assert_eq!(text(res).await, &all[..100]);

        let res = call(&r.app, "/photos/p1/original", "1", Some("bytes=900-")).await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 900-999/1000");
        assert_eq!(text(res).await, &all[900..]);

        let res = call(&r.app, "/photos/p1/original", "1", Some("bytes=-50")).await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 950-999/1000");
        assert_eq!(text(res).await, &all[950..]);

        // A faixa foi repassada à Apple como veio (normalizada).
        assert_eq!(*r.fake.ranges.lock().unwrap(), ["bytes=0-99", "bytes=900-", "bytes=-50"]);

        // Sintaxe inválida: 416 já aqui, sem ir à Apple e sem total (não se conhece o tamanho).
        let before = r.fake.resolves.load(Ordering::SeqCst);
        for bad in ["bytes=5-2", "bytes=0-1,5-6", "items=0-5", "bytes=abc", "bytes=-0", "bytes=-"] {
            let res = call(&r.app, "/photos/p1/original", "1", Some(bad)).await;
            assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE, "{bad}");
            assert!(res.headers().get(header::CONTENT_RANGE).is_none(), "{bad}");
        }
        assert_eq!(r.fake.resolves.load(Ordering::SeqCst), before);
        // Além do fim: quem decide é a Apple (aqui, o servidor falso), que informa o total.
        let res = call(&r.app, "/photos/p1/original", "1", Some("bytes=2000-")).await;
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes */1000");
        assert_eq!(r.fake.ranges.lock().unwrap().last().unwrap(), "bytes=2000-");
    }

    #[tokio::test]
    async fn original_slices_locally_when_apple_ignores_range_and_rejects_a_bad_206() {
        let r = rig("norange", true, 1 << 20);
        let all = orig_bytes();
        let res = call(&r.app, "/photos/norange/original", "1", Some("bytes=10-19")).await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 10-19/1000");
        assert_eq!(res.headers()[header::CONTENT_LENGTH], "10");
        assert_eq!(text(res).await, &all[10..20]);
        let res = call(&r.app, "/photos/norange/original", "1", Some("bytes=-50")).await;
        assert_eq!(res.status(), StatusCode::PARTIAL_CONTENT);
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 950-999/1000");
        assert_eq!(text(res).await, &all[950..]);
        let res = call(&r.app, "/photos/norange/original", "1", Some("bytes=990-5000")).await;
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes 990-999/1000");
        assert_eq!(text(res).await, &all[990..]);
        let res = call(&r.app, "/photos/norange/original", "1", Some("bytes=1000-")).await;
        assert_eq!(res.status(), StatusCode::RANGE_NOT_SATISFIABLE);
        assert_eq!(res.headers()[header::CONTENT_RANGE], "bytes */1000");
        // Sem `Range`: o arquivo todo.
        let res = call(&r.app, "/photos/norange/original", "1", None).await;
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(text(res).await, all);
        // 206 sem Content-Range: erro, nada de corpo.
        let (st, v) = json_of(call(&r.app, "/photos/badcr/original", "1", Some("bytes=0-4")).await).await;
        assert_eq!((st, v["error"].clone()), (StatusCode::BAD_GATEWAY, json!("apple_error")));
    }

    #[tokio::test]
    async fn simultaneous_requests_for_one_thumb_download_it_once() {
        let r = rig("flight", true, 1 << 20);
        let mk = |app: Router| tokio::spawn(async move { call(&app, "/photos/gated/thumb", "1", None).await });
        let (a, b) = (mk(r.app.clone()), mk(r.app.clone()));
        for _ in 0..200 {
            if r.fake.gated_started.load(Ordering::SeqCst) > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // Dá tempo de o segundo pedido chegar e esperar o primeiro.
        tokio::time::sleep(Duration::from_millis(300)).await;
        r.fake.gate.open();
        for t in [a, b] {
            let res = tokio::time::timeout(Duration::from_secs(10), t).await.unwrap().unwrap();
            assert_eq!(res.status(), StatusCode::OK);
            assert_eq!(&text(res).await[..], JPG_S);
        }
        assert_eq!(r.fake.gated_started.load(Ordering::SeqCst), 1);
        assert_eq!(r.fake.resolves.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn original_is_not_buffered_before_it_reaches_the_client() {
        let r = rig("stream", true, 1 << 20);
        let res = tokio::time::timeout(Duration::from_secs(10), call(&r.app, "/photos/stream/original", "1", None))
            .await
            .expect("os cabeçalhos esperaram o arquivo todo");
        assert_eq!(res.status(), StatusCode::OK);
        assert_eq!(res.headers()[header::CONTENT_LENGTH], "10");
        let mut body = res.into_body();
        let first = tokio::time::timeout(
            Duration::from_secs(10),
            std::future::poll_fn(|cx| std::pin::Pin::new(&mut body).poll_frame(cx)),
        )
        .await
        .expect("o primeiro pedaço esperou o resto do arquivo")
        .unwrap()
        .unwrap();
        assert_eq!(&first.into_data().ok().unwrap()[..], b"01234");
        // O resto só sai da Apple depois; chega por fim.
        r.fake.stream_gate.open();
        let rest = tokio::time::timeout(Duration::from_secs(10), axum::body::to_bytes(body, 1 << 20))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(&rest[..], b"56789");
    }

    #[tokio::test]
    async fn download_name_is_sanitized() {
        let r = rig("names", true, 1 << 20);
        let disp = |res: &Response| res.headers()[header::CONTENT_DISPOSITION].to_str().unwrap().to_string();
        // Caminho some, sem extensão ganha a do UTI.
        let d = disp(&call(&r.app, "/photos/p1/original", "1", Some("bytes=0-0")).await);
        assert_eq!(d, "attachment; filename=\"passwd.jpg\"; filename*=UTF-8''passwd.jpg");
        // Aspas, CR/LF e acento: um cabeçalho só, sem aspas soltas, com UTF-8 em `filename*`.
        let d = disp(&call(&r.app, "/photos/p2/original", "1", Some("bytes=0-0")).await);
        assert!(!d.contains('\r') && !d.contains('\n'), "{d:?}");
        assert!(d.starts_with("attachment; filename=\"F_ "), "{d}");
        assert!(d.contains("filename*=UTF-8''F%C3%A9%20"), "{d}");
        let ascii = d.split("filename=\"").nth(1).unwrap().split('"').next().unwrap();
        assert!(ascii.is_ascii() && !ascii.contains(['/', '\\', ';']), "{d}");
        assert!(d.matches('"').count() == 2, "{d}");
        // Sem nome: foto-<id>.<ext>; nome só de pontos também.
        let d = disp(&call(&r.app, "/photos/p3/original", "1", Some("bytes=0-0")).await);
        assert_eq!(d, "attachment; filename=\"foto-p3.mov\"; filename*=UTF-8''foto-p3.mov");
        let d = disp(&call(&r.app, "/photos/p4/original", "1", Some("bytes=0-0")).await);
        assert_eq!(d, "attachment; filename=\"foto-p4.png\"; filename*=UTF-8''foto-p4.png");
    }

    #[test]
    fn filename_and_range_helpers() {
        assert_eq!(sanitize_filename("a/b\\c.png").as_deref(), Some("c.png"));
        assert_eq!(sanitize_filename("..").as_deref(), None);
        assert_eq!(sanitize_filename("\"\r\n").as_deref(), None);
        assert_eq!(sanitize_filename(&"é".repeat(300)).unwrap().len() <= 150, true);
        let h = |s: &'static str| HeaderValue::from_static(s);
        assert_eq!(parse_range(None), RangeReq::Whole);
        assert_eq!(parse_range(Some(&h("bytes=0-4"))), RangeReq::Slice(Spec::From(0, Some(4))));
        assert_eq!(parse_range(Some(&h("bytes=10-"))), RangeReq::Slice(Spec::From(10, None)));
        assert_eq!(parse_range(Some(&h("bytes=-5"))), RangeReq::Slice(Spec::Suffix(5)));
        assert_eq!(parse_range(Some(&h("bytes=-0"))), RangeReq::Unsatisfiable);
        assert_eq!(original_mime(Some("text/html"), &photo("x", 0, Kind::Image, false, 0, None, "public.jpeg")), "image/jpeg");
        assert_eq!(original_mime(Some("text/html"), &photo("x", 0, Kind::Image, false, 0, None, "com.adobe.pdf")), "application/octet-stream");
    }

    #[test]
    fn month_math_and_sniffing() {
        // 1º de dezembro de 2023 00:00 UTC = 1701388800.
        assert_eq!(days_from_civil(2023, 12, 1) * 86_400, 1_701_388_800);
        assert_eq!(days_from_civil(1970, 1, 1), 0);
        assert_eq!(days_from_civil(2024, 3, 1) - days_from_civil(2024, 2, 1), 29);
        let (a, b) = month_bounds(2023, 11, -3 * 3600);
        assert_eq!((a, b), (1_698_807_600, 1_701_399_600));
        assert_eq!(month_bounds(2023, 12, 0).1, days_from_civil(2024, 1, 1) * 86_400);
        assert_eq!(parse_month("2023-11"), Some((2023, 11)));
        assert_eq!(parse_month("2023-1"), None);
        assert_eq!(parse_month("2023-13"), None);
        assert_eq!(sniff_image(JPG_S), Some("image/jpeg"));
        assert_eq!(sniff_image(b"<html>"), None);
        assert_eq!(sniff_image(b"\x00\x00\x00\x18ftypheic...."), Some("image/heic"));
    }
}
