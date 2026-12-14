//! Escrita de Notas (N2): `POST /notes` (criar), `POST /notes/{id}/save`, `POST /notes/{id}/move`,
//! `POST /notes/{id}/trash`, `POST /notes/{id}/restore`, `POST /notes/folders` e
//! `POST /notes/folders/{id}/rename` e `POST /notes/{id}/attach` (arquivo na nota).
//!
//! A promessa ao dono é não perder texto. As regras, na ordem em que valem:
//!
//! - Apagar NUNCA é definitivo: vai para Apagados Recentemente por `move_cloudkit` (o mesmo
//!   registro que o ramo comum de `delete_cloudkit`). `delete_cloudkit` nunca é chamado: com o
//!   `Note` local dizendo "na lixeira" (cópia velha) ele marcaria `Deleted` 1, sem volta.
//! - Toda escrita relê o registro na Apple antes: nota (ou pasta, ou pasta de destino)
//!   compartilhada é recusada (`shared`), apagada some (`not_found`).
//! - Salvar manda `base` (o texto que a Apple devolveu por último à tela). Se a Apple mudou desde
//!   então, a crate junta as duas edições (`merge_edits` NÃO recusa mais nada: no mesmo ponto, ela
//!   guarda os dois textos). A recusa "mesmo trecho" é daqui, por linha ([`same_place`]), antes de
//!   chamar a crate; sobra a corrida de uma edição do telefone entre a releitura daqui e a da
//!   crate (milissegundos), em que a crate guarda os dois textos — nada se perde.
//! - Sem resposta da Apple, nada se repete aqui: a nota é relida e, se ela tem o que se esperava,
//!   é sucesso; senão 504 `note_unconfirmed` (a tela reenvia com `sent`, e um envio que tinha
//!   chegado vira base, não conflito).
//! - Criar usa o nome de registro escolhido pela tela (UUID maiúsculo): reenviar não duplica
//!   (`create_cloudkit_named` procura o nome antes). Pasta nova não tem essa garantia (a crate
//!   sorteia o nome): sem resposta, 504 e o próximo pass mostra se ela existe.
//!
//! Escritas se serializam entre si ([`WRITES`]); a cópia local só é gravada sob a trava `gate`
//! (a do `/logout`) e com a época conferida. Depois de toda escrita o pass de Notas fica devido
//! já: um pass que estava em voo pode gravar o estado de antes por cima, e o seguinte o corrige.
//!
//! D21: erro é código fixo com `detail` vazio; texto e título de nota nunca vão a log.

use crate::notes_api::{blocking, err, open_reader_dirs, KNOWN_STYLES};
use crate::server::{bad_body, detached, internal, ApiError, AppState};
use axum::body::Body;
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use quince_core::notes::{Note, NoteFolder, TRASH_FOLDER};
use quince_core::Library;
use quince_icloud::ckdocument::{self as doc, Run};
use quince_icloud::cloudkit::{field, ZoneClient};
use quince_icloud::notes::{self as notes, DEFAULT_FOLDER};
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::Duration;
use tokio::sync::Mutex;
use tokio::time::Instant;

const CONTAINER: &str = "com.apple.notes";
const ZONE: &str = "Notes";
/// Prazo de uma releitura na Apple.
const READ_DEADLINE: Duration = Duration::from_secs(10);
/// Prazo de uma chamada de escrita (a crate relê e tenta até 3 vezes no conflito de versão).
const CALL_DEADLINE: Duration = Duration::from_secs(30);
/// Prazo do pedido inteiro, desde a chegada; o cliente deve esperar mais que isso (60 s).
const WRITE_DEADLINE: Duration = Duration::from_secs(50);
/// Espera máxima pela vez das escritas; depois, 503 `notes_busy` (nada foi feito).
const TURN_WAIT: Duration = Duration::from_secs(10);
/// Teto do texto de uma nota (unidades UTF-16); a crate recusa documento > 700 KB inline.
const BODY_MAX_UNITS: usize = 300_000;
const RUNS_MAX: usize = 100_000;
const ID_MAX_CHARS: usize = 128;
const FOLDER_NAME_MAX_CHARS: usize = 120;
const OBJECT: u16 = 0xFFFC;

/// Uma escrita de Notas por vez (a conferência e a escrita de um pedido não se intercalam).
static WRITES: Mutex<()> = Mutex::const_new(());

fn bad(code: &'static str) -> ApiError {
    err(StatusCode::BAD_REQUEST, code)
}

fn conflict(code: &'static str) -> ApiError {
    err(StatusCode::CONFLICT, code)
}

fn not_found() -> ApiError {
    err(StatusCode::NOT_FOUND, "not_found")
}

fn unconfirmed() -> ApiError {
    err(StatusCode::GATEWAY_TIMEOUT, "note_unconfirmed")
}

fn store_failed<E>(_: E) -> ApiError {
    err(StatusCode::SERVICE_UNAVAILABLE, "store_failed")
}

/// Id de nota ou pasta: ASCII curto (UUID, `DefaultFolder-CloudKit`), nada que vire caminho.
fn check_id(id: &str) -> Result<(), ApiError> {
    if id.is_empty()
        || id.len() > ID_MAX_CHARS
        || !id.chars().all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '_' | '.' | ':'))
    {
        return Err(bad("bad_id"));
    }
    Ok(())
}

/// O nome que a tela escolhe para uma nota nova: UUID maiúsculo, como a Apple nomeia (a crate
/// explica por que a forma importa: o registro por usuário deriva dele).
fn check_new_note_id(id: &str) -> Result<(), ApiError> {
    let groups: Vec<&str> = id.split('-').collect();
    let ok = groups.iter().map(|g| g.len()).eq([8, 4, 4, 4, 12])
        && groups
            .iter()
            .all(|g| g.chars().all(|c| c.is_ascii_digit() || ('A'..='F').contains(&c)));
    if !ok {
        return Err(bad("bad_id"));
    }
    Ok(())
}

fn check_text(body: &str) -> Result<(), ApiError> {
    // A tela só manda `\n`; `\r` mudaria o tamanho dos runs na conversão da crate.
    if body.encode_utf16().count() > BODY_MAX_UNITS || body.contains('\r') {
        return Err(bad("bad_body"));
    }
    Ok(())
}

/// Os runs descrevem `body` inteiro, só com estilos que o editor conhece, e cada anexo é um run
/// de um U+FFFC (todo U+FFFC é um anexo). Devolve os ids dos anexos, em ordem.
fn check_runs(body: &str, runs: &[Run]) -> Result<Vec<String>, ApiError> {
    check_text(body)?;
    let units: Vec<u16> = body.encode_utf16().collect();
    if runs.len() > RUNS_MAX
        || runs.iter().try_fold(0u64, |s, r| s.checked_add(r.length)) != Some(units.len() as u64)
        || runs.iter().any(|r| r.style.is_some_and(|s| !KNOWN_STYLES.contains(&s)))
    {
        return Err(bad("bad_runs"));
    }
    let mut ids = Vec::new();
    let mut at = 0usize;
    for r in runs {
        if let Some(id) = &r.attachment {
            if r.length != 1 || units.get(at) != Some(&OBJECT) {
                return Err(bad("bad_runs"));
            }
            ids.push(id.clone());
        }
        at += r.length as usize;
    }
    if units.iter().filter(|&&u| u == OBJECT).count() != ids.len() {
        return Err(bad("bad_runs"));
    }
    Ok(ids)
}

fn sorted(mut v: Vec<String>) -> Vec<String> {
    v.sort();
    v
}

/// Nome de pasta: aparado, sem controle, até [`FOLDER_NAME_MAX_CHARS`].
fn clean_folder_name(raw: &str) -> Result<String, ApiError> {
    let name = raw.trim();
    if name.is_empty()
        || name.chars().count() > FOLDER_NAME_MAX_CHARS
        || name.chars().any(char::is_control)
    {
        return Err(bad("bad_name"));
    }
    Ok(name.to_string())
}

// ---- conflito no mesmo trecho --------------------------------------------------------------

/// As mudanças que levam `base` a `other`, por linha: cada uma é o intervalo `[s, e)` de linhas
/// de `base` trocado (`s == e`: linhas acrescentadas antes da linha `s`).
fn line_hunks(base: &[&str], other: &[&str]) -> Vec<(usize, usize)> {
    let pre = base.iter().zip(other).take_while(|(a, b)| a == b).count();
    let max_suf = base.len().min(other.len()) - pre;
    let suf = base
        .iter()
        .rev()
        .zip(other.iter().rev())
        .take(max_suf)
        .take_while(|(a, b)| a == b)
        .count();
    let (b, o) = (&base[pre..base.len() - suf], &other[pre..other.len() - suf]);
    if b.is_empty() && o.is_empty() {
        return Vec::new();
    }
    if b.len().saturating_mul(o.len()) > 1_000_000 {
        // Grande demais para comparar linha a linha: uma troca só (mais recusas, nunca menos).
        return vec![(pre, pre + b.len())];
    }
    let w = o.len() + 1;
    let mut lcs = vec![0u32; (b.len() + 1) * w];
    for i in (0..b.len()).rev() {
        for j in (0..o.len()).rev() {
            lcs[i * w + j] = if b[i] == o[j] {
                lcs[(i + 1) * w + j + 1] + 1
            } else {
                lcs[(i + 1) * w + j].max(lcs[i * w + j + 1])
            };
        }
    }
    let mut out = Vec::new();
    let (mut i, mut j) = (0, 0);
    let mut open: Option<usize> = None;
    while i < b.len() || j < o.len() {
        if i < b.len() && j < o.len() && b[i] == o[j] {
            if let Some(s) = open.take() {
                out.push((pre + s, pre + i));
            }
            i += 1;
            j += 1;
        } else {
            open.get_or_insert(i);
            if j < o.len() && (i == b.len() || lcs[i * w + j + 1] >= lcs[(i + 1) * w + j]) {
                j += 1;
            } else {
                i += 1;
            }
        }
    }
    if let Some(s) = open {
        out.push((pre + s, pre + i));
    }
    out
}

/// Duas mudanças se tocam: linhas trocadas em comum, acréscimos no mesmo ponto, ou um acréscimo
/// encostado (ou dentro) das linhas que o outro trocou — onde a junção por caractere da crate
/// guardaria os dois textos um ao lado do outro.
fn clash((s1, e1): (usize, usize), (s2, e2): (usize, usize)) -> bool {
    match (s1 == e1, s2 == e2) {
        (true, true) => s1 == s2,
        (true, false) => s2 <= s1 && s1 <= e2,
        (false, true) => s1 <= s2 && s2 <= e1,
        (false, false) => s1 < e2 && s2 < e1,
    }
}

/// `mine` e `theirs` mudaram, cada um, o mesmo trecho de `base`. Parágrafos diferentes (linhas
/// separadas) se juntam; o mesmo parágrafo é recusado e o texto fica na tela de quem salvou.
pub(crate) fn same_place(base: &str, mine: &str, theirs: &str) -> bool {
    if mine == base || theirs == base || mine == theirs {
        return false;
    }
    let b: Vec<&str> = base.split('\n').collect();
    let m = line_hunks(&b, &mine.split('\n').collect::<Vec<_>>());
    let t = line_hunks(&b, &theirs.split('\n').collect::<Vec<_>>());
    m.iter().any(|&x| t.iter().any(|&y| clash(x, y)))
}

/// Os parágrafos (texto com o `\n` do fim) e a formatação de cada um; `None` se os runs não
/// cobrem o texto.
fn paragraphs(text: &str, runs: &[Run]) -> Option<Vec<(String, Vec<Run>)>> {
    let units: Vec<u16> = text.encode_utf16().collect();
    let mut per: Vec<&Run> = Vec::with_capacity(units.len());
    for r in runs {
        for _ in 0..r.length {
            per.push(r);
        }
    }
    if per.len() != units.len() {
        return None;
    }
    let mut out = Vec::new();
    let mut start = 0;
    for i in 0..units.len() {
        if units[i] != u16::from(b'\n') && i + 1 != units.len() {
            continue;
        }
        let mut pr: Vec<Run> = Vec::new();
        for r in &per[start..=i] {
            match pr.last_mut() {
                Some(l) if *l == Run { length: l.length, ..(*r).clone() } => l.length += 1,
                _ => pr.push(Run { length: 1, ..(*r).clone() }),
            }
        }
        out.push((String::from_utf16(&units[start..=i]).ok()?, pr));
        start = i + 1;
    }
    Some(out)
}

/// Os runs de um parágrafo ajustados a `len` unidades: o `\n` do fim pode faltar ou sobrar
/// quando a linha deixou de ser (ou passou a ser) a última da nota.
fn fit(mut runs: Vec<Run>, len: u64) -> Vec<Run> {
    let have: u64 = runs.iter().map(|r| r.length).sum();
    if have + 1 == len {
        let last = runs.last().cloned().unwrap_or_default();
        runs.push(Run { length: 1, link: None, attachment: None, ..last });
    } else if have == len + 1 {
        if let Some(l) = runs.last_mut() {
            l.length -= 1;
        }
        runs.retain(|r| r.length > 0);
    }
    runs
}

/// A formatação do texto juntado: cada parágrafo com a de quem o escreveu. A crate vestiria as
/// linhas novas do outro aparelho com a formatação da vizinha (um item de checklist feito no
/// telefone viraria texto comum); aqui a linha do telefone fica com a dele, a minha com a minha
/// e a que só o telefone reestilizou com a do telefone. `None` = parágrafo sem dono: recusa.
pub(crate) fn merged_runs(
    base: (&str, &[Run]),
    mine: (&str, &[Run]),
    theirs: (&str, &[Run]),
    merged: &str,
) -> Option<Vec<Run>> {
    use std::collections::{HashMap, VecDeque};
    let key = |t: &str| t.strip_suffix('\n').unwrap_or(t).to_string();
    let take = |(t, r): (&str, &[Run])| -> Option<HashMap<String, VecDeque<Vec<Run>>>> {
        let mut by: HashMap<String, VecDeque<Vec<Run>>> = HashMap::new();
        for (p, pr) in paragraphs(t, r)? {
            by.entry(key(&p)).or_default().push_back(pr);
        }
        Some(by)
    };
    let (mut b, mut m, mut th) = (take(base)?, take(mine)?, take(theirs)?);
    let mut out = Vec::new();
    let units: Vec<u16> = merged.encode_utf16().collect();
    let mut start = 0;
    for i in 0..units.len() {
        if units[i] != u16::from(b'\n') && i + 1 != units.len() {
            continue;
        }
        let k = key(&String::from_utf16(&units[start..=i]).ok()?);
        let n = (i + 1 - start) as u64;
        // Comparadas no tamanho da linha juntada: só o `\n` do fim não é reestilizar.
        let pop = |map: &mut HashMap<String, VecDeque<Vec<Run>>>| {
            map.get_mut(&k).and_then(VecDeque::pop_front).map(|r| fit(r, n))
        };
        let chosen = match (pop(&mut b), pop(&mut m), pop(&mut th)) {
            (Some(bb), Some(mm), Some(tt)) if mm == bb && tt != bb => tt,
            (_, Some(mm), _) => mm,
            (_, None, Some(tt)) => tt,
            _ => return None,
        };
        out.extend(chosen);
        start = i + 1;
    }
    Some(out)
}

// ---- o registro na Apple -------------------------------------------------------------------

/// Nota ou pasta compartilhada: a crate só conhece a zona privada, e escrever numa nota que
/// outra pessoa também edita não foi provado. Recusa por `share` no registro e por campo
/// `Share*` (folga: o que não se conhece não é escrito).
fn shared(record: &Value) -> bool {
    record.get("share").is_some_and(|v| !v.is_null())
        || record
            .get("fields")
            .and_then(Value::as_object)
            .is_some_and(|f| f.keys().any(|k| k.starts_with("Share")))
}

/// A primeira pasta de `Folders` (a que o telefone lê), senão `Folder` (como a crate).
fn folder_of(record: &Value) -> Option<String> {
    record
        .pointer("/fields/Folders/value")
        .and_then(Value::as_array)
        .and_then(|l| l.iter().find_map(|e| e.get("recordName")?.as_str().map(str::to_string)))
        .or_else(|| field::reference(record, "Folder"))
}

/// O que a Apple guarda da nota agora.
struct Held {
    folder: Option<String>,
    tag: String,
    record: Value,
}

/// O registro, conferido: apagado de vez → 404; compartilhado → 409 `shared`.
fn held(record: Option<Value>) -> Result<Held, ApiError> {
    let record = record.ok_or_else(not_found)?;
    if field::flag(&record, "Deleted") {
        return Err(not_found());
    }
    if shared(&record) {
        return Err(conflict("shared"));
    }
    let tag = record
        .get("recordChangeTag")
        .and_then(Value::as_str)
        .ok_or_else(not_found)?
        .to_string();
    Ok(Held { folder: folder_of(&record), tag, record })
}

/// O texto da nota como a crate o lê para salvar (as quebras de linha como o telefone as
/// desenha). `None`: não há o que reescrever com segurança (arquivo, trancada, ilegível).
fn their_text(record: &Value) -> Option<String> {
    if record.pointer("/fields/TextDataAsset").is_some() {
        return None;
    }
    let encoded = record.pointer("/fields/TextDataEncrypted/value")?.as_str()?;
    doc::stored_text_from_base64(doc::with_apple_line_breaks_in_base64(encoded).as_ref())
}

/// A nota como a tela a mostra, montada do registro da Apple: texto e runs crus (como o pass os
/// guardaria), título e resumo.
struct View {
    body: String,
    raw: Vec<Run>,
    title: String,
    snippet: Option<String>,
    modified: Option<i64>,
    created: Option<i64>,
}

fn view(record: &Value) -> Option<View> {
    let body = field::document_text(record, "TextDataEncrypted")
        .map(|b| doc::apple_line_breaks(&b).into_owned())?;
    let raw = record
        .pointer("/fields/TextDataEncrypted/value")
        .and_then(Value::as_str)
        .map(doc::shown_runs_from_base64)
        .unwrap_or_default();
    let (t, s) = notes::title_and_snippet(&body);
    let words = |name| field::document_text(record, name).map(|t| notes::words_only(&t)).filter(|t| !t.is_empty());
    Some(View {
        title: words("TitleEncrypted").unwrap_or(t),
        snippet: words("SnippetEncrypted").or((!s.is_empty()).then_some(s)),
        modified: field::timestamp_seconds(record, "ModificationDate"),
        created: field::timestamp_seconds(record, "CreationDate"),
        body,
        raw,
    })
}

// ---- o pedido ------------------------------------------------------------------------------

/// O que uma chamada à Apple precisa, copiado do `Engine`.
struct Apple {
    http: reqwest::Client,
    /// O cliente de envio de arquivo (anexo), vigiado enquanto os bytes vão.
    uploads: reqwest::Client,
    root: String,
    params: Vec<(String, String)>,
}

/// Erro da crate → código fixo (o texto dela pode citar a resposta da Apple). `None`: sem
/// resposta (pode ter acontecido).
fn apple_error(e: &quince_icloud::Error) -> Option<ApiError> {
    use quince_icloud::Error as E;
    Some(match e {
        E::Network(_) | E::Stalled => return None,
        E::ReauthRequired => conflict("not_connected"),
        E::NeedsDeviceApproval => conflict("paused"),
        E::Busy(_) => err(StatusCode::SERVICE_UNAVAILABLE, "apple_busy"),
        E::NotFound => not_found(),
        E::Refused(_) | E::Conflict => conflict("note_refused"),
        E::Protocol(_) => err(StatusCode::BAD_GATEWAY, "apple_error"),
        _ => err(StatusCode::BAD_GATEWAY, "apple_error"),
    })
}

struct Ctx {
    st: AppState,
    epoch: u64,
    /// Fim do prazo do pedido.
    until: Instant,
    lib_dir: PathBuf,
    apple: Apple,
}

impl Ctx {
    fn zone(&self) -> ZoneClient<'_> {
        ZoneClient::new(&self.apple.http, &self.apple.root, CONTAINER, self.apple.params.clone())
    }

    /// Registros pelo nome, agora, na Apple (ausente = não existe).
    async fn lookup(&self, names: Vec<String>) -> Result<std::collections::HashMap<String, Value>, ApiError> {
        match tokio::time::timeout(READ_DEADLINE, self.zone().lookup_records(ZONE, &names)).await {
            Err(_) => Err(err(StatusCode::GATEWAY_TIMEOUT, "apple_timeout")),
            Ok(Err(e)) => Err(apple_error(&e).unwrap_or_else(|| err(StatusCode::BAD_GATEWAY, "apple_unreachable"))),
            Ok(Ok(found)) => Ok(found),
        }
    }

    async fn note(&self, id: &str) -> Result<Option<Value>, ApiError> {
        Ok(self.lookup(vec![id.to_string()]).await?.remove(id))
    }

    /// A pasta e as que a contêm (pela cópia local) não são compartilhadas. Pasta que a Apple
    /// não tem como registro (a "Notas" padrão em contas antigas) não conta.
    async fn folder_free(&self, folder: &str) -> Result<(), ApiError> {
        let dir = self.lib_dir.clone();
        let f = folder.to_string();
        let chain = blocking(move || {
            let lib = Library::open_reader(&dir).map_err(store_failed)?;
            let all = lib.note_folders().map_err(internal)?;
            let mut chain = vec![f.clone()];
            let mut at = f;
            for _ in 0..16 {
                match all.iter().find(|x| x.guid == at).and_then(|x| x.parent_guid.clone()) {
                    Some(p) if !chain.contains(&p) => {
                        chain.push(p.clone());
                        at = p;
                    }
                    _ => break,
                }
            }
            Ok(chain)
        })
        .await?;
        let found = self.lookup(chain).await?;
        if found.values().any(shared) {
            return Err(conflict("shared"));
        }
        Ok(())
    }

    /// `work` na cópia local, sob a trava do logout e com a época e a conta conferidas.
    async fn local<E>(
        &self,
        work: impl FnOnce(&mut Library) -> Result<(), E> + Send + 'static,
    ) -> Result<(), ApiError> {
        let gate = self.st.drive.gate.clone().lock_owned().await;
        let (book, epoch, dir) = (self.st.book.clone(), self.epoch, self.lib_dir.clone());
        blocking(move || {
            let _gate = gate;
            if book.epoch() != epoch {
                return Err(conflict("not_synced"));
            }
            let mut lib = Library::open(&dir).map_err(store_failed)?;
            let account = dir.file_name().map(|n| n.to_string_lossy().into_owned());
            if !quince_sync::pass::owned(&lib, account.as_deref()) {
                return Err(conflict("not_synced"));
            }
            work(&mut lib).map_err(store_failed)
        })
        .await
    }

    fn left(&self) -> Duration {
        self.until.saturating_duration_since(Instant::now())
    }

    fn alive(&self) -> Result<(), ApiError> {
        if self.st.book.epoch() != self.epoch {
            return Err(conflict("not_synced"));
        }
        Ok(())
    }
}

async fn call<T>(f: impl std::future::Future<Output = quince_icloud::Result<T>>) -> Result<T, Option<ApiError>> {
    call_for(CALL_DEADLINE, f).await
}

async fn call_for<T>(
    deadline: Duration,
    f: impl std::future::Future<Output = quince_icloud::Result<T>>,
) -> Result<T, Option<ApiError>> {
    match tokio::time::timeout(deadline, f).await {
        Err(_) => Err(None),
        Ok(Ok(v)) => Ok(v),
        Ok(Err(e)) => Err(apple_error(&e)),
    }
}

/// Abre o pedido: dona, conta e primeiro pass de Notas conferidos, época anotada antes, a vez
/// das escritas (até [`TURN_WAIT`]) e a sessão. Roda `work` com o prazo contado desde a chegada.
/// Foi à Apple (ou pode ter ido): o pass de Notas fica devido já.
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
        let (lib, _, lib_dir) = open_reader_dirs(&st, &headers, quince_sync::pass::NOTES).await?;
        let _turn = tokio::time::timeout(TURN_WAIT, WRITES.lock())
            .await
            .map_err(|_| err(StatusCode::SERVICE_UNAVAILABLE, "notes_busy"))?;
        let apple = {
            let mut e = st.engine.lock().await;
            if !e.connected().await {
                return Err(conflict("not_connected"));
            }
            if e.client.data_access_missing().contains(&quince_sync::pass::NOTES) {
                return Err(conflict("paused"));
            }
            let root = e
                .client
                .session()
                .service_url("ckdatabasews")
                .ok_or_else(|| err(StatusCode::SERVICE_UNAVAILABLE, "not_offered"))?;
            Apple {
                http: e.client.http().clone(),
                uploads: e.client.uploads().clone(),
                root,
                params: e.client.service_params(),
            }
        };
        let book = st.book.clone();
        let ctx = Ctx { st, epoch, until, lib_dir, apple };
        let out = tokio::time::timeout_at(until, work(ctx, lib))
            .await
            .unwrap_or_else(|_| Err(err(StatusCode::GATEWAY_TIMEOUT, "note_unconfirmed")));
        if epoch == book.epoch() {
            book.soon(quince_sync::pass::NOTES, crate::server::now());
        }
        out
    })
    .await
}

/// A nota que a cópia local conhece (a tela só mostra o que ela tem).
async fn cached(lib: Library, id: String) -> Result<Note, ApiError> {
    blocking(move || lib.note(&id).map_err(internal)?.ok_or_else(not_found)).await
}

/// Uma pasta da cópia local que pode receber notas (não a lixeira).
async fn usable_folder(lib_dir: &PathBuf, folder: &str) -> Result<(), ApiError> {
    if folder == TRASH_FOLDER {
        return Err(bad("bad_folder"));
    }
    let (dir, f) = (lib_dir.clone(), folder.to_string());
    blocking(move || {
        let lib = Library::open_reader(&dir).map_err(store_failed)?;
        let known = lib.note_folders().map_err(internal)?.iter().any(|x| x.guid == f);
        if known || f == DEFAULT_FOLDER {
            Ok(())
        } else {
            Err(bad("bad_folder"))
        }
    })
    .await
}

/// A nota relida na Apple, como a tela a mostra, guardada na cópia local.
async fn settle(ctx: &Ctx, note: Note, record: &Value) -> Result<Value, ApiError> {
    let v = view(record).ok_or_else(|| err(StatusCode::GATEWAY_TIMEOUT, "note_unconfirmed"))?;
    let folder = folder_of(record);
    let etag = record.get("recordChangeTag").and_then(Value::as_str).map(str::to_string);
    settle_view(ctx, note, v, folder, etag).await
}

async fn settle_view(
    ctx: &Ctx,
    note: Note,
    v: View,
    folder: Option<String>,
    etag: Option<String>,
) -> Result<Value, ApiError> {
    let raw = serde_json::to_string(&v.raw).map_err(internal)?;
    let fresh = Note {
        folder_guid: folder.or(note.folder_guid),
        title: v.title.clone(),
        snippet: v.snippet.clone(),
        body: Some(v.body.clone()),
        modified_at: v.modified.or(note.modified_at),
        created_at: note.created_at.or(v.created),
        etag,
        runs: Some(raw.clone()),
        ..note
    };
    let stored = fresh.clone();
    ctx.local(move |lib| lib.put_notes(&[stored])).await?;
    let mut out = crate::notes_api::detail(&fresh, Some(&v.body), Some(&raw));
    out["ok"] = json!(true);
    Ok(out)
}

// ---- POST /notes/{id}/save -----------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Sent {
    body: String,
    runs: Vec<Run>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SaveBody {
    /// O texto que a Apple devolveu por último à tela, e a formatação dele.
    base: String,
    base_runs: Vec<Run>,
    body: String,
    runs: Vec<Run>,
    /// Um envio anterior sem resposta: se a Apple tem exatamente ele, ele é a base.
    sent: Option<Sent>,
}

pub async fn save(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<SaveBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    check_id(&id)?;
    let Json(b) = body.map_err(bad_body)?;
    let mine_ids = check_runs(&b.body, &b.runs)?;
    let base_ids = check_runs(&b.base, &b.base_runs)?;
    // Anexo não se cria, não se apaga e não se repete pelo editor: só muda de lugar com o texto.
    if sorted(mine_ids) != sorted(base_ids.clone()) {
        return Err(bad("bad_runs"));
    }
    if let Some(s) = &b.sent {
        if sorted(check_runs(&s.body, &s.runs)?) != sorted(base_ids) {
            return Err(bad("bad_runs"));
        }
    }
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let note = cached(lib, id.clone()).await?;
        if note.locked {
            return Err(conflict("read_only"));
        }
        let h = held(ctx.note(&id).await?)?;
        if h.folder.as_deref() == Some(TRASH_FOLDER) {
            return Err(conflict("in_trash"));
        }
        if let Some(f) = &h.folder {
            ctx.folder_free(f).await?;
        }
        let theirs = their_text(&h.record).ok_or_else(|| conflict("read_only"))?;
        // A base: a da tela; ou o envio sem resposta, se foi ele que chegou.
        let (base, base_runs) = match b.sent {
            Some(s) if b.base != theirs && s.body == theirs => (s.body, s.runs),
            _ => (b.base, b.base_runs),
        };
        if base != theirs && same_place(&base, &b.body, &theirs) {
            // A cópia local fica com o texto da Apple: "recarregar" na tela abre a versão nova.
            let _ = settle(&ctx, note, &h.record).await;
            return Err(conflict("note_conflict"));
        }
        // Junção feita aqui (texto da crate, formatação por parágrafo, ver `merged_runs`); a
        // crate recebe a versão da Apple como base e só escreve o resultado.
        let (write_base, write_base_runs, expected, runs) = if base == theirs {
            (base, base_runs, b.body.clone(), b.runs.clone())
        } else {
            let shown = view(&h.record).filter(|v| v.body == theirs).ok_or_else(|| conflict("note_conflict"))?;
            let merged = notes::merge_edits(&base, &b.body, &theirs).ok_or_else(|| conflict("note_conflict"))?;
            let runs = merged_runs((&base, &base_runs), (&b.body, &b.runs), (&theirs, &shown.raw), &merged)
                .ok_or_else(|| conflict("note_conflict"))?;
            check_runs(&merged, &runs)?;
            (theirs.clone(), shown.raw, merged, runs)
        };
        ctx.alive()?;
        let a = &ctx.apple;
        let sent = call(notes::edit_rich_cloudkit_from(
            &a.http,
            &a.root,
            a.params.clone(),
            &note,
            Some(&write_base),
            &expected,
            Some(&runs),
            Some(&write_base_runs),
        ))
        .await;
        let record = match sent {
            Ok(_) => ctx.note(&id).await.ok().flatten().ok_or_else(unconfirmed)?,
            Err(Some(e)) => return Err(e),
            Err(None) => {
                // Sem resposta: vale o que a Apple tem.
                let now = ctx.note(&id).await.map_err(|_| unconfirmed())?.ok_or_else(unconfirmed)?;
                let text = their_text(&now);
                let runs_ok = now
                    .pointer("/fields/TextDataEncrypted/value")
                    .and_then(Value::as_str)
                    .is_some_and(|e| notes::same_formatting(&expected, &runs, &doc::runs_from_base64(e)));
                if text.as_deref() != Some(expected.as_str()) || !runs_ok {
                    return Err(unconfirmed());
                }
                now
            }
        };
        let mut out = settle(&ctx, note, &record).await?;
        out["merged"] = json!(out["body"].as_str() != Some(b.body.as_str()));
        Ok(Json(out))
    })
    .await
}

// ---- POST /notes/{id}/attach ---------------------------------------------------------------

/// Teto do cabeçalho do anexo (o texto de base em JSON): 300 mil unidades UTF-16 cabem.
const ATTACH_HEAD_MAX_BYTES: usize = 2_000_000;

#[derive(Deserialize)]
pub struct AttachQuery {
    name: String,
    /// Bytes do cabeçalho JSON no início do corpo; o resto é o arquivo.
    head: usize,
}

#[derive(Deserialize)]
struct AttachHead {
    /// O texto que a Apple devolveu por último à tela (já salva: a tela salva antes).
    base: String,
    /// Onde vai o arquivo, em unidades UTF-16 de `base`.
    at: u64,
    /// Os anexos que a tela conhece (os de `base`), para achar um envio anterior sem resposta.
    attachments: Vec<String>,
}

/// O registro de anexo `r` é este arquivo nesta nota (o tamanho e o tipo que a crate grava).
fn same_file(r: &Value, note: &str, size: u64, uti: &str) -> bool {
    field::record_type(r).as_deref() == Some("Attachment")
        && !field::flag(r, "Deleted")
        && field::reference(r, "Note").as_deref() == Some(note)
        // A Apple devolve `FileSize` como DOUBLE (a crate grava INT64): número, de um jeito ou de outro.
        && r.pointer("/fields/FileSize/value").and_then(Value::as_f64) == Some(size as f64)
        && field::string(r, "UTI").as_deref() == Some(uti)
}

/// Um anexo que a Apple tem na nota, que a tela não conhecia e que é este arquivo: um envio
/// anterior chegou sem a resposta. Repetir criaria um segundo.
async fn landed(
    ctx: &Ctx,
    id: &str,
    record: &Value,
    known: &[String],
    size: u64,
    uti: &str,
) -> Result<Option<String>, ApiError> {
    let new: Vec<String> = record
        .pointer("/fields/TextDataEncrypted/value")
        .and_then(Value::as_str)
        .map(doc::runs_from_base64)
        .unwrap_or_default()
        .into_iter()
        .filter_map(|r| r.attachment)
        .filter(|a| !known.contains(a))
        .collect();
    if new.is_empty() {
        return Ok(None);
    }
    let found = ctx.lookup(new.clone()).await?;
    Ok(new.into_iter().find(|a| found.get(a).is_some_and(|r| same_file(r, id, size, uti))))
}

/// Põe um arquivo (foto, PDF, qualquer um) na nota, como o telefone: `attach_file_cloudkit` da
/// crate, numa linha própria em `at` de `base`; se a Apple mudou desde `base`, o lugar anda com
/// a outra edição ou a crate recusa (`attach_moved`). Corpo = `head` bytes de JSON
/// ([`AttachHead`]) + o arquivo, com o teto e a pasta de espera do envio do Drive.
/// Nunca dois: antes de escrever, e sem resposta da Apple, um anexo novo do mesmo tamanho e tipo
/// que a tela não conhecia é este arquivo (sucesso sem escrever de novo).
pub async fn attach(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    query: Result<Query<AttachQuery>, QueryRejection>,
    body: Body,
) -> Result<Json<Value>, ApiError> {
    use crate::drive_write::{stage, too_large, upload_name, RECHECK_RESERVE, UPLOAD_DEADLINE, UPLOAD_MAX_BYTES};
    check_id(&id)?;
    let Query(q) = query.map_err(crate::notes_api::bad_query)?;
    let name = upload_name(&q.name)?;
    if q.head == 0 || q.head > ATTACH_HEAD_MAX_BYTES {
        return Err(bad("bad_body"));
    }
    let declared = match headers.get(axum::http::header::CONTENT_LENGTH) {
        None => None,
        Some(v) => Some(v.to_str().ok().and_then(|s| s.parse::<u64>().ok()).ok_or_else(|| bad("bad_body"))?),
    };
    if declared.is_some_and(|d| d > UPLOAD_MAX_BYTES + q.head as u64) {
        return Err(too_large());
    }
    // Antes de ler o corpo: só a dona grava no disco do bridge.
    open_reader_dirs(&st, &headers, quince_sync::pass::NOTES).await?;
    let state_dir = st.engine.lock().await.dir.clone();
    let (staged, path, size, head) = stage(&state_dir, &name, declared, body, q.head).await?;
    let h: AttachHead = serde_json::from_slice(&head).map_err(|_| bad("bad_body"))?;
    check_text(&h.base)?;
    let base_units = h.base.encode_utf16().count() as u64;
    let objects = h.base.encode_utf16().filter(|&u| u == OBJECT).count();
    if size == 0 || h.at > base_units || objects != h.attachments.len() {
        return Err(bad("bad_body"));
    }
    let uti = notes::attach::uti_for(&name);
    write(st, headers, UPLOAD_DEADLINE, move |ctx, lib| async move {
        let _staged = staged;
        let note = cached(lib, id.clone()).await?;
        if note.locked {
            return Err(conflict("read_only"));
        }
        let hd = held(ctx.note(&id).await?)?;
        if hd.folder.as_deref() == Some(TRASH_FOLDER) {
            return Err(conflict("in_trash"));
        }
        if let Some(f) = &hd.folder {
            ctx.folder_free(f).await?;
        }
        let theirs = their_text(&hd.record).ok_or_else(|| conflict("read_only"))?;
        if let Some(found) = landed(&ctx, &id, &hd.record, &h.attachments, size, uti).await? {
            let mut out = settle(&ctx, note, &hd.record).await?;
            out["attachment"] = json!(found);
            return Ok(Json(out));
        }
        // Ensaio sem rede (a crate só confere depois de enviar o arquivo inteiro): o lugar
        // ainda existe no texto da Apple, e o documento aceita o anexo.
        let current = hd
            .record
            .pointer("/fields/TextDataEncrypted/value")
            .and_then(Value::as_str)
            .ok_or_else(|| conflict("read_only"))?;
        let probe = "00000000-0000-0000-0000-000000000000";
        if notes::attach::place_in_document(current, Some(&h.base), h.at, probe, uti, 0).is_err() {
            return Err(conflict(if h.base == theirs { "note_refused" } else { "attach_moved" }));
        }
        ctx.alive()?;
        let a = &ctx.apple;
        let budget = ctx.left().saturating_sub(RECHECK_RESERVE);
        let sent = call_for(
            budget,
            notes::attach::attach_file_cloudkit(
                &a.http,
                &a.uploads,
                &a.root,
                a.params.clone(),
                &id,
                &path,
                Some(&h.base),
                h.at,
            ),
        )
        .await;
        match sent {
            Ok(done) => {
                // Escrito: nunca 504 daqui em diante (a tela repetiria). Sem releitura, vale o
                // que a crate escreveu.
                let mut out = match ctx.note(&id).await.ok().flatten() {
                    Some(record) if view(&record).is_some() => settle(&ctx, note, &record).await?,
                    _ => {
                        let (title, snippet) = notes::title_and_snippet(&done.body);
                        let v = View {
                            title,
                            snippet: (!snippet.is_empty()).then_some(snippet),
                            modified: Some(crate::server::now()),
                            created: None,
                            body: done.body.clone(),
                            raw: done.runs.clone(),
                        };
                        settle_view(&ctx, note, v, hd.folder.clone(), None).await?
                    }
                };
                out["attachment"] = json!(done.attachment);
                Ok(Json(out))
            }
            // A crate recusa quando o lugar não acompanha a edição do outro aparelho.
            Err(Some(e)) if e.1 == "note_refused" && h.base != theirs => Err(conflict("attach_moved")),
            Err(Some(e)) => Err(e),
            Err(None) => {
                // Sem resposta: vale o que a Apple tem.
                let now = ctx.note(&id).await.map_err(|_| unconfirmed())?.ok_or_else(unconfirmed)?;
                match landed(&ctx, &id, &now, &h.attachments, size, uti).await.map_err(|_| unconfirmed())? {
                    Some(found) => {
                        let mut out = settle(&ctx, note, &now).await?;
                        out["attachment"] = json!(found);
                        Ok(Json(out))
                    }
                    None => Err(unconfirmed()),
                }
            }
        }
    })
    .await
}

// ---- POST /notes ---------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct CreateBody {
    id: String,
    folder: Option<String>,
    body: String,
}

/// Nota nova, só texto (a formatação vem no save seguinte, com a base devolvida aqui). O nome
/// vem da tela: o mesmo pedido repetido não cria duas.
pub async fn create(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<CreateBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(b) = body.map_err(bad_body)?;
    check_new_note_id(&b.id)?;
    check_text(&b.body)?;
    if b.body.trim().is_empty() || b.body.contains('\u{FFFC}') {
        return Err(bad("bad_body"));
    }
    let folder = b.folder.filter(|f| !f.is_empty()).unwrap_or_else(|| DEFAULT_FOLDER.into());
    check_id(&folder)?;
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        usable_folder(&ctx.lib_dir, &folder).await?;
        ctx.folder_free(&folder).await?;
        let template = blocking(move || lib.state(notes::TEMPLATE_KEY).map_err(internal)).await?;
        ctx.alive()?;
        let a = &ctx.apple;
        let made = call(notes::create_cloudkit_named(
            &a.http,
            &a.root,
            a.params.clone(),
            &b.id,
            Some(&folder),
            &b.body,
            template.as_deref(),
        ))
        .await;
        if let Err(Some(e)) = made {
            return Err(e);
        }
        // Feita (ou sem resposta): a Apple diz se ela existe.
        let record = ctx.note(&b.id).await.map_err(|_| unconfirmed())?.ok_or_else(unconfirmed)?;
        let h = held(Some(record))?;
        let note = Note {
            guid: b.id.clone(),
            folder_guid: h.folder.clone().or(Some(folder)),
            title: String::new(),
            snippet: None,
            body: None,
            locked: false,
            pinned: false,
            created_at: None,
            modified_at: None,
            editable: their_text(&h.record).is_some(),
            etag: None,
            runs: None,
            shared_by: None,
        };
        Ok(Json(settle(&ctx, note, &h.record).await?))
    })
    .await
}

// ---- mover, apagar, recuperar --------------------------------------------------------------

#[derive(Deserialize)]
pub struct FolderTarget {
    folder: Option<String>,
}

#[derive(Clone, Copy, PartialEq)]
enum Filing {
    Move,
    Trash,
    Restore,
}

async fn file_note(
    st: AppState,
    headers: HeaderMap,
    id: String,
    to: String,
    how: Filing,
) -> Result<Json<Value>, ApiError> {
    check_id(&id)?;
    check_id(&to)?;
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let note = cached(lib, id.clone()).await?;
        if how != Filing::Trash {
            usable_folder(&ctx.lib_dir, &to).await?;
        }
        let h = held(ctx.note(&id).await?)?;
        let in_trash = h.folder.as_deref() == Some(TRASH_FOLDER);
        match how {
            Filing::Move if in_trash => return Err(conflict("in_trash")),
            Filing::Restore if !in_trash && h.folder.as_deref() != Some(to.as_str()) => {
                return Err(conflict("not_in_trash"))
            }
            _ => {}
        }
        if h.folder.as_deref() == Some(to.as_str()) {
            // Já está lá (um pedido repetido): nada a escrever.
            return Ok(Json(json!({ "ok": true, "folderId": to })));
        }
        if let Some(f) = &h.folder {
            ctx.folder_free(f).await?;
        }
        if how != Filing::Trash {
            ctx.folder_free(&to).await?;
        }
        ctx.alive()?;
        let a = &ctx.apple;
        // NUNCA `delete_cloudkit` (ver o topo): apagar é arquivar na lixeira, com a versão relida.
        let shown = Note { etag: Some(h.tag.clone()), ..note };
        match call(notes::move_cloudkit(&a.http, &a.root, a.params.clone(), &shown, Some(&to))).await {
            Ok(()) => {}
            Err(Some(e)) => return Err(e),
            Err(None) => {
                let now = ctx.note(&id).await.map_err(|_| unconfirmed())?;
                if now.as_ref().and_then(folder_of).as_deref() != Some(to.as_str()) {
                    return Err(unconfirmed());
                }
            }
        }
        let (guid, dest) = (id.clone(), to.clone());
        let at = crate::server::now();
        ctx.local(move |lib| {
            lib.set_note_folder(&guid, Some(&dest))?;
            lib.touch_note(&guid, at)
        })
        .await?;
        Ok(Json(json!({ "ok": true, "folderId": to })))
    })
    .await
}

pub async fn move_note(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<FolderTarget>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(b) = body.map_err(bad_body)?;
    let to = b.folder.filter(|f| !f.is_empty()).ok_or_else(|| bad("bad_folder"))?;
    file_note(st, headers, id, to, Filing::Move).await
}

/// Para os Apagados Recentemente (30 dias). Não há exclusão definitiva.
pub async fn trash(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, ApiError> {
    file_note(st, headers, id, TRASH_FOLDER.into(), Filing::Trash).await
}

/// Dos Apagados para uma pasta (a crate não guarda a de antes: a tela escolhe, ou Notas).
pub async fn restore(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<FolderTarget>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(b) = body.map_err(bad_body)?;
    let to = b.folder.filter(|f| !f.is_empty()).unwrap_or_else(|| DEFAULT_FOLDER.into());
    file_note(st, headers, id, to, Filing::Restore).await
}

// ---- pastas --------------------------------------------------------------------------------

#[derive(Deserialize)]
pub struct FolderName {
    name: String,
}

fn name_taken(lib: &Library, name: &str, except: Option<&str>) -> Result<bool, ApiError> {
    let key = name.to_lowercase();
    Ok(lib
        .note_folders()
        .map_err(internal)?
        .iter()
        .any(|f| Some(f.guid.as_str()) != except && f.title.trim().to_lowercase() == key))
}

/// Pasta nova no topo. Sem resposta da Apple: 504, nunca uma segunda tentativa (a crate sorteia
/// o nome, e sairiam duas); o pass seguinte mostra se ela existe.
pub async fn create_folder(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<FolderName>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let Json(b) = body.map_err(bad_body)?;
    let name = clean_folder_name(&b.name)?;
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let n = name.clone();
        let order = blocking(move || {
            if name_taken(&lib, &n, None)? {
                return Err(conflict("folder_name_taken"));
            }
            Ok(lib.note_folders().map_err(internal)?.iter().map(|f| f.sort_order).max().unwrap_or(0) + 1)
        })
        .await?;
        ctx.alive()?;
        let a = &ctx.apple;
        let guid = match call(notes::create_folder_cloudkit(&a.http, &a.root, a.params.clone(), &name, None)).await {
            Ok(g) => g,
            Err(Some(e)) => return Err(e),
            Err(None) => return Err(unconfirmed()),
        };
        let folder = NoteFolder { guid: guid.clone(), title: name.clone(), sort_order: order, parent_guid: None, shared_by: None };
        ctx.local(move |lib| lib.put_note_folders(&[folder])).await?;
        Ok(Json(json!({ "id": guid, "name": name })))
    })
    .await
}

pub async fn rename_folder(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<FolderName>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    check_id(&id)?;
    let Json(b) = body.map_err(bad_body)?;
    let name = clean_folder_name(&b.name)?;
    if id == DEFAULT_FOLDER || id == TRASH_FOLDER {
        return Err(bad("bad_folder"));
    }
    write(st, headers, WRITE_DEADLINE, move |ctx, lib| async move {
        let (n, g) = (name.clone(), id.clone());
        let current = blocking(move || {
            let f = lib.note_folders().map_err(internal)?.into_iter().find(|f| f.guid == g).ok_or_else(not_found)?;
            if name_taken(&lib, &n, Some(&g))? {
                return Err(conflict("folder_name_taken"));
            }
            Ok(f)
        })
        .await?;
        ctx.folder_free(&id).await?;
        ctx.alive()?;
        let a = &ctx.apple;
        match call(notes::rename_folder_cloudkit(&a.http, &a.root, a.params.clone(), &id, &name)).await {
            Ok(()) => {}
            Err(Some(e)) => return Err(e),
            Err(None) => {
                let now = ctx.note(&id).await.map_err(|_| unconfirmed())?;
                if now.and_then(|r| field::document_text(&r, "TitleEncrypted")).as_deref().map(str::trim)
                    != Some(name.as_str())
                {
                    return Err(unconfirmed());
                }
            }
        }
        let folder = NoteFolder { title: name.clone(), ..current };
        ctx.local(move |lib| lib.put_note_folders(&[folder])).await?;
        Ok(Json(json!({ "id": id, "name": name })))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn different_paragraphs_merge_and_the_same_paragraph_clashes() {
        let base = "Título\n\nprimeiro parágrafo\n\nsegundo parágrafo\n\nterceiro";
        let mine = base.replace("primeiro parágrafo", "primeiro parágrafo, meu");
        let phone = base.replace("terceiro", "terceiro, do telefone");
        assert!(!same_place(base, &mine, &phone));
        let phone_same = base.replace("primeiro parágrafo", "primeiro, do telefone");
        assert!(same_place(base, &mine, &phone_same));
        // Linha nova acrescentada logo depois da linha que o outro trocou: se tocam.
        let phone_after = base.replace("primeiro parágrafo\n", "primeiro parágrafo\nlinha nova\n");
        assert!(same_place(base, &mine, &phone_after));
        // Dois acréscimos no mesmo ponto (fim da nota).
        assert!(same_place("a", "a\nb", "a\nc"));
        // Linhas vizinhas trocadas, cada uma por um: parágrafos diferentes.
        assert!(!same_place("a\nb\nc", "A\nb\nc", "a\nB\nc"));
        // Sem mudança de um dos lados, ou a mesma dos dois: nada a recusar.
        assert!(!same_place(base, base, &phone));
        assert!(!same_place(base, &mine, &mine));
        // Apagar um parágrafo que o outro editou.
        let mine_del = base.replace("segundo parágrafo\n\n", "");
        let phone_edit = base.replace("segundo parágrafo", "segundo, editado");
        assert!(same_place(base, &mine_del, &phone_edit));
    }

    #[test]
    fn merged_text_keeps_each_paragraph_formatting_with_its_author() {
        let plain = |n: u64| Run { length: n, ..Run::default() };
        let style = |n: u64, s: u64| Run { length: n, style: Some(s), ..Run::default() };
        let base = "T\na\nb";
        let base_runs = [style(2, 0), plain(3)];
        // Eu: troco "a" por "A" em negrito.
        let mine = "T\nA\nb";
        let mine_runs = [style(2, 0), Run { length: 1, bold: true, ..Run::default() }, plain(2)];
        // Telefone: acrescenta um item de checklist no fim e reestiliza o título.
        let theirs = "T\na\nb\nleite";
        let tick = Run { length: 5, style: Some(103), checked: Some(true), ..Run::default() };
        let their_runs = [style(2, 1), plain(4), tick.clone()];
        let merged = notes::merge_edits(base, mine, theirs).unwrap();
        assert_eq!(merged, "T\nA\nb\nleite");
        let out = merged_runs((base, &base_runs), (mine, &mine_runs), (theirs, &their_runs), &merged).unwrap();
        let p = paragraphs(&merged, &out).unwrap();
        assert_eq!(p[0].1, vec![style(2, 1)], "título reestilizado no telefone");
        assert!(p[1].1[0].bold, "minha linha com a minha formatação");
        assert_eq!(p[2].1, vec![plain(2)], "o \\n que a linha ganhou segue a linha");
        assert_eq!(p[3].1, vec![tick], "o item do telefone continua checklist marcado");
        assert_eq!(out.iter().map(|r| r.length).sum::<u64>(), merged.encode_utf16().count() as u64);
    }

    #[test]
    fn line_hunks_find_separate_changes() {
        let b = ["a", "b", "c", "d", "e"];
        assert_eq!(line_hunks(&b, &["a", "B", "c", "d", "E"]), vec![(1, 2), (4, 5)]);
        assert_eq!(line_hunks(&b, &["a", "b", "x", "c", "d", "e"]), vec![(2, 2)]);
        assert_eq!(line_hunks(&b, &["a", "c", "d", "e"]), vec![(1, 2)]);
        assert!(line_hunks(&b, &b).is_empty());
    }

    fn run(length: u64) -> Run {
        Run { length, ..Run::default() }
    }

    #[test]
    fn runs_must_cover_the_text_with_known_styles_and_sound_attachments() {
        assert_eq!(check_runs("abc", &[run(3)]).ok().unwrap(), Vec::<String>::new());
        assert!(check_runs("abc", &[run(2)]).is_err());
        assert!(check_runs("abc", &[Run { style: Some(77), ..run(3) }]).is_err());
        let att = Run { attachment: Some("T1".into()), ..run(1) };
        assert_eq!(check_runs("a\u{FFFC}b", &[run(1), att.clone(), run(1)]).ok().unwrap(), vec!["T1"]);
        // Anexo num caractere que não é U+FFFC, U+FFFC sem anexo, anexo de 2 unidades.
        assert!(check_runs("abc", &[run(1), att.clone(), run(1)]).is_err());
        assert!(check_runs("a\u{FFFC}b", &[run(3)]).is_err());
        assert!(check_runs("\u{FFFC}\u{FFFC}", &[Run { length: 2, ..att }]).is_err());
        // Emoji: o tamanho é em unidades UTF-16.
        assert!(check_runs("😀", &[run(2)]).is_ok());
        assert!(check_runs("a\rb", &[run(3)]).is_err());
    }

    #[test]
    fn new_note_ids_are_uppercase_uuids() {
        assert!(check_new_note_id("0F8E2A4C-1B3D-4E5F-8A9B-0C1D2E3F4A5B").is_ok());
        assert!(check_new_note_id("0f8e2a4c-1b3d-4e5f-8a9b-0c1d2e3f4a5b").is_err());
        assert!(check_new_note_id("Note/0F8E2A4C-1B3D-4E5F-8A9B-0C1D2E3F4A5B").is_err());
        assert!(check_new_note_id("").is_err());
        assert!(check_id("DefaultFolder-CloudKit").is_ok());
        assert!(check_id("../x").is_err());
    }

    #[test]
    fn a_shared_or_deleted_record_is_refused() {
        let base = json!({ "recordName": "N", "recordChangeTag": "t1", "fields": {
            "Folders": { "value": [{ "recordName": "F1" }] },
            "Folder": { "value": { "recordName": TRASH_FOLDER } },
        }});
        let h = held(Some(base.clone())).ok().unwrap();
        // `Folders` vale mais que o `Folder` antigo, como no telefone.
        assert_eq!((h.folder.as_deref(), h.tag.as_str()), (Some("F1"), "t1"));
        let mut s = base.clone();
        s["share"] = json!({ "recordName": "Share-1" });
        assert_eq!(held(Some(s)).err().unwrap().1, "shared");
        let mut s = base.clone();
        s["fields"]["ShareTitle"] = json!({ "value": "x" });
        assert_eq!(held(Some(s)).err().unwrap().1, "shared");
        let mut d = base.clone();
        d["fields"]["Deleted"] = json!({ "type": "INT64", "value": 1 });
        assert_eq!(held(Some(d)).err().unwrap().1, "not_found");
        assert_eq!(held(None).err().unwrap().1, "not_found");
        // Texto vindo de arquivo: nada a reescrever.
        let mut a = base;
        a["fields"]["TextDataAsset"] = json!({ "value": {} });
        assert!(their_text(&a).is_none());
    }

    #[test]
    fn an_attachment_is_this_file_by_note_size_and_type() {
        let r = json!({ "recordType": "Attachment", "fields": {
            "Note": { "value": { "recordName": "N1" } },
            "FileSize": { "type": "INT64", "value": 70 },
            "UTI": { "type": "STRING", "value": "public.png" },
            "Deleted": { "type": "INT64", "value": 0 },
        }});
        assert!(same_file(&r, "N1", 70, "public.png"));
        // Como a Apple devolve (medido ao vivo, 2026-12-08): DOUBLE.
        let mut dbl = r.clone();
        dbl["fields"]["FileSize"] = json!({ "type": "DOUBLE", "value": 70.0 });
        assert!(same_file(&dbl, "N1", 70, "public.png"));
        assert!(!same_file(&r, "N2", 70, "public.png"));
        assert!(!same_file(&r, "N1", 71, "public.png"));
        assert!(!same_file(&r, "N1", 70, "com.adobe.pdf"));
        let mut gone = r.clone();
        gone["fields"]["Deleted"]["value"] = json!(1);
        assert!(!same_file(&gone, "N1", 70, "public.png"));
    }

    #[tokio::test]
    async fn the_attach_head_is_split_off_the_staged_file() {
        use crate::drive_write::stage;
        let dir = std::env::temp_dir().join(format!("nw-stage-{}", std::process::id()));
        let (staged, path, size, head) =
            stage(&dir, "a.png", Some(7), Body::from("{}\nabcd"), 3).await.ok().unwrap();
        assert_eq!((size, head.as_slice()), (4, b"{}\n".as_slice()));
        assert_eq!(std::fs::read(&path).unwrap(), b"abcd");
        drop(staged);
        assert!(!path.exists());
        // Tamanho declarado diferente, ou corpo menor que o cabeçalho: recusado.
        assert!(stage(&dir, "a.png", Some(6), Body::from("{}\nabcd"), 3).await.is_err());
        assert!(stage(&dir, "a.png", None, Body::from("{}"), 3).await.is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn folder_names_are_trimmed_and_bounded() {
        assert_eq!(clean_folder_name("  Pasta de teste — apagar ").ok().unwrap(), "Pasta de teste — apagar");
        assert!(clean_folder_name("   ").is_err());
        assert!(clean_folder_name("a\nb").is_err());
        assert!(clean_folder_name(&"x".repeat(121)).is_err());
    }
}
