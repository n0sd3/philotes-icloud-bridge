//! Escrita de Lembretes (B3b): o índice e o lote para o sincronizador do cliente, e as rotas
//! `POST /reminders`, `PATCH /reminders/{id}` e `DELETE /reminders/{id}`.
//!
//! Toda escrita só mexe na biblioteca local, pelas funções `record_reminder_*` do motor, que
//! gravam a mudança na fila de envio e a mostram na cópia local numa transação só. O envio à
//! Apple NUNCA acontece no pedido HTTP: quem esvazia a fila é o agendador (`sync::tick`), que o
//! bridge acorda logo depois da gravação (`SyncBook::request_flush`). Assim a resposta não
//! depende da rede e um envio nunca cruza com um pass.
//!
//! Escritas se serializam com o `/logout` pela trava `gate` do Drive (mesmo padrão do B5) e
//! conferem a época: um logout no meio nunca deixa gravação na biblioteca da conta seguinte.
//! A conferência da versão (`baseEtag`) e a gravação ficam sob um `BEGIN IMMEDIATE`, para que
//! um pass do agendador não se intercale entre a leitura e a escrita.
//!
//! O `etag` que o bridge expõe é um resumo (SHA-256 truncado) dos campos que o cliente
//! sincroniza, não o etag da Apple: ele muda quando o conteúdo muda, inclusive por uma
//! alteração feita aqui, e NÃO muda quando a Apple só devolve o eco da própria gravação. O
//! valor é opaco para quem chama.

use crate::notes_api::{blocking, err, open_reader, open_reader_dirs};
use crate::server::{
    allowed, bad_body, company, detached, internal, read_owner, ApiError, AppState,
};
use crate::sync::{iso, synced_key};
use axum::extract::rejection::{JsonRejection, QueryRejection};
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use quince_core::reminders::Reminder;
use quince_core::Library;
use quince_icloud::reminders::ReminderEdit;
use quince_sync::pass::REMINDERS;
use quince_sync::reminders::{
    record_reminder_create, record_reminder_delete, record_reminder_edit, record_reminder_tick,
    Create,
};
use serde::{Deserialize, Deserializer};
use serde_json::{json, Value};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::path::PathBuf;

/// `GET /reminders/batch` aceita até tantos ids de uma vez.
pub(crate) const BATCH_MAX: usize = 100;
const ID_MAX_CHARS: usize = 128;
const TITLE_MAX_CHARS: usize = 2_000;
const NOTES_MAX_CHARS: usize = 100_000;
const CLIENT_REF_MAX_CHARS: usize = 128;

fn clientref_key(client_ref: &str) -> String {
    format!("skykeep-bridge.clientref.{client_ref}")
}

fn bad(code: &'static str) -> ApiError {
    err(StatusCode::BAD_REQUEST, code)
}

/// Erro local de armazenamento: um código fixo, nunca o texto do SQLite.
fn store<E>(_: E) -> ApiError {
    err(StatusCode::SERVICE_UNAVAILABLE, "store_failed")
}

fn not_found() -> ApiError {
    err(StatusCode::NOT_FOUND, "not_found")
}

// ---- etag e itens --------------------------------------------------------------------------

/// Resumo dos campos que o cliente sincroniza (lista, título, notas, prazo, dia inteiro,
/// prioridade, concluído e se repete). `flagged` e a data exata da conclusão ficam de fora: o
/// cliente não os usa e eles não devem fazer o etag mudar.
pub(crate) fn etag_of(r: &Reminder) -> String {
    let mut h = Sha256::new();
    let mut field = |bytes: &[u8]| {
        h.update(bytes);
        // 0xff nunca aparece em UTF-8: separa os campos sem ambiguidade.
        h.update([0xff]);
    };
    field(r.list_guid.as_bytes());
    field(r.title.as_bytes());
    field(r.notes.as_deref().unwrap_or("").as_bytes());
    field(
        r.due_at
            .map_or_else(|| "-".to_string(), |d| d.to_string())
            .as_bytes(),
    );
    field(&[u8::from(r.all_day && r.due_at.is_some())]);
    field(r.priority.to_string().as_bytes());
    field(&[u8::from(r.completed_at.is_some())]);
    field(&[u8::from(r.repeats())]);
    let sum = h.finalize();
    let hex: String = sum.iter().take(8).map(|b| format!("{b:02x}")).collect();
    format!("v1-{hex}")
}

fn full_item(r: &Reminder) -> Value {
    json!({
        "id": r.guid,
        "listId": r.list_guid,
        "title": r.title,
        "notes": r.notes,
        "dueAt": r.due_at.map(iso),
        "allDay": r.all_day && r.due_at.is_some(),
        "priority": r.priority,
        "completed": r.completed_at.is_some(),
        "completedAt": r.completed_at.map(iso),
        "recurring": r.repeats(),
        "etag": etag_of(r),
    })
}

/// Só lembretes de topo (subtarefas e lembretes de listas apagadas não entram).
fn top_level(lib: &Library, id: &str) -> Result<Option<Reminder>, ApiError> {
    Ok(lib
        .reminder(id)
        .map_err(internal)?
        .filter(|r| r.parent_guid.is_none()))
}

// ---- GET /reminders/index ------------------------------------------------------------------

/// O índice: id, etag e lista de cada lembrete de topo, e se ele vale como lista completa.
///
/// `account` é `account_fingerprint(<Apple ID da sessão>)`: preenchido com qualquer sessão
/// guardada; `null` só sem sessão (depois do `/logout`), caso em que `complete` é falso.
///
/// `complete` só é verdadeiro com o login inteiro, a empresa dona, a biblioteca da conta com o
/// primeiro pass de Lembretes concluído, o último pass `Ok` e nenhum pass nem envio em curso.
/// Em qualquer outro caso a resposta é 200 com `complete:false` (nunca um erro): quem chama
/// não pode concluir exclusão nenhuma a partir dela. Lembretes de listas "desativadas"
/// (`enabled = 0`) CONTAM no índice: sumir do índice vira exclusão do lado de lá.
pub async fn index(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    let (settled, dir, account) = {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        let login_open =
            e.pending_owner.is_some() || e.client.awaiting_code() || !e.client.has_stored_session();
        let ours = read_owner(&e.dir).as_deref() == Some(company.as_str());
        // O fingerprint do motor sobre o Apple ID guardado na sessão (nunca sobre a senha);
        // `None` só sem Apple ID na sessão (depois do logout).
        let s = e.client.session();
        let account = s
            .apple_id
            .as_deref()
            .map(str::trim)
            .filter(|a| !a.is_empty())
            .map(quince_auth::session::account_fingerprint);
        (!login_open && ours, e.library_dir(), account)
    };
    let (last_ok, running, last_error) = st.book.reminders_state();
    let passing =
        last_ok.is_some() && !running && last_error.is_none() && !st.book.is_draining();
    blocking(move || {
        let empty = |account: Option<String>| {
            Ok(Json(json!({
                "account": account, "syncedAt": null, "complete": false, "items": [],
            })))
        };
        let Some(dir) = dir.filter(|d| d.join("library.db").is_file() && settled) else {
            return empty(account);
        };
        let Ok(lib) = Library::open_reader(&dir) else {
            return empty(account);
        };
        let Ok(Some(synced_at)) = lib.state(&synced_key(REMINDERS)) else {
            return empty(account);
        };
        let mut stmt = lib
            .conn()
            .prepare(
                "SELECT guid, list_guid, title, notes, due_at, completed_at, priority, all_day,
                        recur_frequency
                 FROM reminders WHERE parent_guid IS NULL ORDER BY guid",
            )
            .map_err(internal)?;
        let rows = stmt
            .query_map([], |row| {
                Ok(Reminder {
                    guid: row.get(0)?,
                    list_guid: row.get(1)?,
                    title: row.get(2)?,
                    notes: row.get(3)?,
                    due_at: row.get(4)?,
                    completed_at: row.get(5)?,
                    priority: row.get(6)?,
                    all_day: row.get::<_, i64>(7)? != 0,
                    recur_frequency: row.get(8)?,
                    ..Reminder::default()
                })
            })
            .map_err(internal)?;
        let mut items = Vec::new();
        for r in rows {
            let r = r.map_err(internal)?;
            items.push(json!({ "id": r.guid, "etag": etag_of(&r), "listId": r.list_guid }));
        }
        Ok(Json(json!({
            "account": account,
            "syncedAt": synced_at,
            "complete": passing,
            "items": items,
        })))
    })
    .await
}

// ---- GET /reminders/batch ------------------------------------------------------------------

#[derive(Deserialize)]
pub struct BatchQuery {
    ids: Option<String>,
}

/// Os lembretes de topo pedidos, completos. `missing` lista os ids que não existem (ou que não
/// são de topo): o cliente decide o que fazer com eles.
pub async fn batch(
    State(st): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<BatchQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(|_| bad("bad_query"))?;
    let mut seen = HashSet::new();
    let ids: Vec<String> = query
        .ids
        .as_deref()
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|i| !i.is_empty() && seen.insert(i.to_string()))
        .map(str::to_string)
        .collect();
    if ids.is_empty() || ids.iter().any(|i| i.chars().count() > ID_MAX_CHARS) {
        return Err(bad("bad_query"));
    }
    if ids.len() > BATCH_MAX {
        return Err(bad("too_many_ids"));
    }
    let lib = open_reader(&st, &headers, REMINDERS).await?;
    blocking(move || {
        let (mut items, mut missing) = (Vec::new(), Vec::new());
        for id in &ids {
            match top_level(&lib, id)? {
                Some(r) => items.push(full_item(&r)),
                None => missing.push(id.clone()),
            }
        }
        Ok(Json(json!({ "items": items, "missing": missing })))
    })
    .await
}

// ---- datas ---------------------------------------------------------------------------------

fn days_from_civil(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * ((m + 9) % 12) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146_097 + doe - 719_468
}

fn num(s: &str) -> Option<i64> {
    (!s.is_empty() && s.bytes().all(|b| b.is_ascii_digit()))
        .then(|| s.parse().ok())
        .flatten()
}

/// `AAAA-MM-DD` → dias desde 1970 (nulo se a data não existir).
fn civil_days(s: &str) -> Option<i64> {
    let (y, m, d) = (num(s.get(0..4)?)?, num(s.get(5..7)?)?, num(s.get(8..10)?)?);
    if s.len() != 10 || s.as_bytes()[4] != b'-' || s.as_bytes()[7] != b'-' {
        return None;
    }
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let last = match m {
        1 | 3 | 5 | 7 | 8 | 10 | 12 => 31,
        4 | 6 | 9 | 11 => 30,
        2 if leap => 29,
        2 => 28,
        _ => return None,
    };
    ((1900..=2200).contains(&y) && (1..=last).contains(&d)).then(|| days_from_civil(y, m, d))
}

/// O prazo recebido: `AAAA-MM-DD` (dia inteiro) ou RFC 3339 (`...T..:..:..Z` / `±HH:MM`).
/// Devolve (segundos Unix, dia inteiro). Dia inteiro vira a meia-noite UTC da data escrita
/// (é assim que a Apple guarda e devolve), qualquer que seja o fuso informado.
fn parse_due(raw: &str, all_day: Option<bool>) -> Result<(i64, bool), ApiError> {
    let raw = raw.trim();
    let date_only = raw.len() == 10;
    let days = civil_days(raw.get(0..10).unwrap_or("")).ok_or_else(|| bad("bad_due"))?;
    if date_only {
        return Ok((days * 86_400, all_day.unwrap_or(true)));
    }
    if all_day == Some(true) {
        // Só a data escrita conta; a hora e o fuso informados não mudam o dia.
        return Ok((days * 86_400, true));
    }
    let b = raw.as_bytes();
    if b.get(10) != Some(&b'T') || raw.len() < 20 || b[13] != b':' || b[16] != b':' {
        return Err(bad("bad_due"));
    }
    let (h, mi, s) = (
        num(&raw[11..13]).ok_or_else(|| bad("bad_due"))?,
        num(&raw[14..16]).ok_or_else(|| bad("bad_due"))?,
        num(&raw[17..19]).ok_or_else(|| bad("bad_due"))?,
    );
    if h > 23 || mi > 59 || s > 60 {
        return Err(bad("bad_due"));
    }
    let mut rest = &raw[19..];
    if let Some(frac) = rest.strip_prefix('.') {
        let n = frac.bytes().take_while(u8::is_ascii_digit).count();
        if n == 0 {
            return Err(bad("bad_due"));
        }
        rest = &frac[n..];
    }
    let offset = match rest {
        "Z" | "z" => 0,
        o if o.len() == 6
            && (o.starts_with('+') || o.starts_with('-'))
            && o.as_bytes()[3] == b':' =>
        {
            let (oh, om) = (
                num(&o[1..3]).ok_or_else(|| bad("bad_due"))?,
                num(&o[4..6]).ok_or_else(|| bad("bad_due"))?,
            );
            if oh > 23 || om > 59 {
                return Err(bad("bad_due"));
            }
            let secs = oh * 3600 + om * 60;
            if o.starts_with('-') {
                -secs
            } else {
                secs
            }
        }
        _ => return Err(bad("bad_due")),
    };
    Ok((
        days * 86_400 + h * 3600 + mi * 60 + s.min(59) - offset,
        false,
    ))
}

// ---- validação -----------------------------------------------------------------------------

fn clean_title(raw: &str) -> Result<String, ApiError> {
    let t = raw.trim();
    if t.is_empty() || t.chars().count() > TITLE_MAX_CHARS {
        return Err(bad("bad_title"));
    }
    Ok(t.to_string())
}

/// Notas vazias valem "sem notas".
fn clean_notes(raw: Option<String>) -> Result<Option<String>, ApiError> {
    match raw.filter(|n| !n.trim().is_empty()) {
        Some(n) if n.chars().count() > NOTES_MAX_CHARS => Err(bad("bad_notes")),
        other => Ok(other),
    }
}

/// Escala da Apple: 0 nenhuma, 1 alta, 5 média, 9 baixa (o motor arredonda o resto).
fn clean_priority(p: i64) -> Result<i64, ApiError> {
    if (0..=9).contains(&p) {
        Ok(p)
    } else {
        Err(bad("bad_priority"))
    }
}

fn clean_id(raw: &str) -> Result<&str, ApiError> {
    if raw.is_empty() || raw.chars().count() > ID_MAX_CHARS {
        return Err(not_found());
    }
    Ok(raw)
}

fn list_exists(lib: &Library, guid: &str) -> Result<bool, ApiError> {
    Ok(lib
        .reminder_lists()
        .map_err(store)?
        .iter()
        .any(|l| l.guid == guid))
}

/// `Option<Option<T>>` do serde: ausente = deixa como está, `null` = limpa.
fn present<'de, D, T>(d: D) -> Result<Option<Option<T>>, D::Error>
where
    D: Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(d).map(Some)
}

// ---- gravação ------------------------------------------------------------------------------

/// Tudo o que uma gravação precisa: a pasta da biblioteca, a época do pedido e a trava que a
/// serializa com o `/logout`.
struct Write {
    lib_dir: PathBuf,
    epoch: u64,
    gate: tokio::sync::OwnedMutexGuard<()>,
}

async fn begin_write(st: &AppState, headers: &HeaderMap) -> Result<Write, ApiError> {
    let epoch = st.book.epoch();
    // O leitor confere a dona, a conta e o marcador do primeiro pass (`not_synced`).
    let (_, _, lib_dir) = open_reader_dirs(st, headers, REMINDERS).await?;
    // A trava só depois de soltar o mutex do motor: o logout segura o mutex e espera a trava.
    let gate = st.drive.gate.clone().lock_owned().await;
    Ok(Write {
        lib_dir,
        epoch,
        gate,
    })
}

/// Roda `work` numa transação `IMMEDIATE` da biblioteca da conta, sob a trava do logout e com
/// a época conferida. Qualquer erro desfaz tudo.
async fn write_with<T: Send + 'static>(
    st: &AppState,
    w: Write,
    work: impl FnOnce(&mut Library) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    let book = st.book.clone();
    let Write {
        lib_dir,
        epoch,
        gate,
    } = w;
    let out = blocking(move || {
        // O guard acompanha a tarefa: se o pedido for cancelado, a trava só se solta no fim.
        let _gate = gate;
        if book.epoch() != epoch || !lib_dir.join("library.db").is_file() {
            return Err(err(StatusCode::CONFLICT, "not_synced"));
        }
        let mut lib = Library::open(&lib_dir).map_err(store)?;
        let account = lib_dir
            .file_name()
            .map(|n| n.to_string_lossy().into_owned());
        if !quince_sync::pass::owned(&lib, account.as_deref()) {
            return Err(err(StatusCode::CONFLICT, "not_synced"));
        }
        lib.conn().execute_batch("BEGIN IMMEDIATE").map_err(store)?;
        match work(&mut lib) {
            Ok(v) => match lib.conn().execute_batch("COMMIT") {
                Ok(()) => Ok(v),
                Err(_) => {
                    let _ = lib.conn().execute_batch("ROLLBACK");
                    Err(err(StatusCode::SERVICE_UNAVAILABLE, "store_failed"))
                }
            },
            Err(e) => {
                let _ = lib.conn().execute_batch("ROLLBACK");
                Err(e)
            }
        }
    })
    .await?;
    // Gravado: o agendador envia a fila logo, fora deste pedido.
    st.book.request_flush();
    Ok(out)
}

// ---- POST /reminders -----------------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateBody {
    list_id: String,
    title: String,
    notes: Option<String>,
    due_at: Option<String>,
    all_day: Option<bool>,
    priority: Option<i64>,
    client_ref: String,
}

fn valid_client_ref(r: &str) -> bool {
    !r.is_empty()
        && r.len() <= CLIENT_REF_MAX_CHARS
        && r.bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b':' | b'-'))
}

/// Cria o lembrete: grava local, enfileira o envio e devolve `{id, etag}`. O `clientRef` é
/// idempotente: repetir o pedido (ou o mesmo `clientRef` com outro corpo) devolve o lembrete
/// já criado. Se o lembrete daquele `clientRef` já não existe (foi apagado), a resposta é 410
/// `gone`: quem chama decide, o bridge não recria no escuro.
pub async fn create(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<CreateBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    let Json(body) = body.map_err(bad_body)?;
    // Valida tudo antes de tocar na biblioteca.
    if !valid_client_ref(&body.client_ref) {
        return Err(bad("bad_client_ref"));
    }
    let title = clean_title(&body.title)?;
    let notes = clean_notes(body.notes)?;
    let priority = body
        .priority
        .map(clean_priority)
        .transpose()?
        .filter(|p| *p != 0);
    let due = body
        .due_at
        .as_deref()
        .map(|d| parse_due(d, body.all_day))
        .transpose()?;
    if body.list_id.is_empty() || body.list_id.chars().count() > ID_MAX_CHARS {
        return Err(bad("bad_list"));
    }
    let (list_id, client_ref) = (body.list_id, body.client_ref);
    detached(async move {
        {
            let mut e = st.engine.lock().await;
            allowed(&mut e, &company)?;
        }
        let w = begin_write(&st, &headers).await?;
        write_with(&st, w, move |lib| {
            let key = clientref_key(&client_ref);
            if let Some(guid) = lib.state(&key).map_err(store)?.filter(|g| !g.is_empty()) {
                return match top_level(lib, &guid)? {
                    Some(r) => Ok(Json(json!({ "id": r.guid, "etag": etag_of(&r) }))),
                    None => Err(err(StatusCode::GONE, "gone")),
                };
            }
            if !list_exists(lib, &list_id)? {
                return Err(err(StatusCode::NOT_FOUND, "list_not_found"));
            }
            let create = Create {
                list_guid: list_id,
                title,
                due_at: due.map(|(at, _)| at),
                all_day: due.map(|(_, all_day)| all_day),
                flagged: None,
            };
            let guid = record_reminder_create(lib, &create).map_err(store)?;
            let mut r = lib
                .reminder(&guid)
                .map_err(store)?
                .ok_or_else(|| err(StatusCode::INTERNAL_SERVER_ERROR, "internal"))?;
            // A criação do motor leva só título e prazo: notas e prioridade seguem como uma
            // edição enfileirada logo atrás (a fila é em ordem).
            if notes.is_some() || priority.is_some() {
                let edit = ReminderEdit {
                    notes: notes.map(Some),
                    priority,
                    ..ReminderEdit::default()
                };
                record_reminder_edit(lib, &r, &edit).map_err(store)?;
                r = lib
                    .reminder(&guid)
                    .map_err(store)?
                    .ok_or_else(|| err(StatusCode::INTERNAL_SERVER_ERROR, "internal"))?;
            }
            lib.set_state(&key, &guid).map_err(store)?;
            Ok(Json(json!({ "id": r.guid, "etag": etag_of(&r) })))
        })
        .await
    })
    .await
}

// ---- PATCH /reminders/{id} -----------------------------------------------------------------

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PatchBody {
    title: Option<String>,
    #[serde(default, deserialize_with = "present")]
    notes: Option<Option<String>>,
    #[serde(default, deserialize_with = "present")]
    due_at: Option<Option<String>>,
    all_day: Option<bool>,
    priority: Option<i64>,
    completed: Option<bool>,
    list_id: Option<String>,
    base_etag: Option<String>,
}

fn midnight(secs: i64) -> i64 {
    secs.div_euclid(86_400) * 86_400
}

/// Edita o lembrete. `baseEtag` diferente do atual → 409 `conflict` (nada é gravado; o etag
/// atual vai em `detail`). `completed:true` num lembrete que repete avança o prazo (o motor
/// grava o avanço) e a resposta traz `{advanced:true, dueAt}`; na última ocorrência de uma
/// série com fim, conclui.
pub async fn patch(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
    body: Result<Json<PatchBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    let Json(body) = body.map_err(bad_body)?;
    clean_id(&id)?;
    let title = body.title.as_deref().map(clean_title).transpose()?;
    let notes = match body.notes {
        None => None,
        Some(n) => Some(clean_notes(n)?),
    };
    let priority = body.priority.map(clean_priority).transpose()?;
    let due = match &body.due_at {
        Some(Some(raw)) => Some(Some(parse_due(raw, body.all_day)?)),
        Some(None) => Some(None),
        None => None,
    };
    if body
        .list_id
        .as_deref()
        .is_some_and(|l| l.is_empty() || l.chars().count() > ID_MAX_CHARS)
    {
        return Err(bad("bad_list"));
    }
    let (all_day, completed, list_id, base_etag) =
        (body.all_day, body.completed, body.list_id, body.base_etag);
    let now = st.clock.now();
    detached(async move {
        {
            let mut e = st.engine.lock().await;
            allowed(&mut e, &company)?;
        }
        let w = begin_write(&st, &headers).await?;
        write_with(&st, w, move |lib| {
            let mut r = top_level(lib, &id)?.ok_or_else(not_found)?;
            let current = etag_of(&r);
            if base_etag.as_deref().is_some_and(|b| b != current) {
                return Err(ApiError(StatusCode::CONFLICT, "conflict", current));
            }
            let mut edit = ReminderEdit {
                title,
                notes,
                priority,
                ..ReminderEdit::default()
            };
            match (due, all_day, r.due_at) {
                (Some(Some((at, day))), _, _) => {
                    edit.due_at = Some(Some(at));
                    edit.all_day = Some(day);
                }
                (Some(None), _, _) => edit.due_at = Some(None),
                // Só trocou "dia inteiro": o prazo que já existe vira dia ou hora.
                (None, Some(day), Some(at)) => {
                    edit.due_at = Some(Some(if day { midnight(at) } else { at }));
                    edit.all_day = Some(day);
                }
                _ => {}
            }
            if let Some(to) = list_id.filter(|l| *l != r.list_guid) {
                if !list_exists(lib, &to)? {
                    return Err(err(StatusCode::NOT_FOUND, "list_not_found"));
                }
                edit.list_guid = Some(to);
            }
            let touched = edit.title.is_some()
                || edit.notes.is_some()
                || edit.due_at.is_some()
                || edit.priority.is_some()
                || edit.list_guid.is_some();
            if touched {
                record_reminder_edit(lib, &r, &edit).map_err(store)?;
                r = top_level(lib, &id)?.ok_or_else(not_found)?;
            }
            let mut advanced = false;
            if let Some(done) = completed {
                let was_done = r.completed_at.is_some();
                // Um lembrete que repete e ainda está aberto avança a cada "concluir".
                if done != was_done || (done && r.repeats()) {
                    let (repeats, due_before) = (r.repeats(), r.due_at);
                    record_reminder_tick(lib, &r, done, now).map_err(store)?;
                    r = top_level(lib, &id)?.ok_or_else(not_found)?;
                    advanced =
                        done && repeats && r.completed_at.is_none() && r.due_at != due_before;
                }
            }
            let mut out = json!({ "etag": etag_of(&r) });
            if advanced {
                out["advanced"] = json!(true);
                out["dueAt"] = json!(r.due_at.map(iso));
            }
            Ok(Json(out))
        })
        .await
    })
    .await
}

// ---- DELETE /reminders/{id} ----------------------------------------------------------------

/// Apaga o lembrete (e suas subtarefas) da cópia local e enfileira a exclusão; o envio o leva
/// aos "Apagados recentemente" da Apple.
pub async fn delete(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    clean_id(&id)?;
    detached(async move {
        {
            let mut e = st.engine.lock().await;
            allowed(&mut e, &company)?;
        }
        let w = begin_write(&st, &headers).await?;
        write_with(&st, w, move |lib| {
            let r = top_level(lib, &id)?.ok_or_else(not_found)?;
            record_reminder_delete(lib, &r).map_err(store)?;
            Ok(Json(json!({ "deleted": true })))
        })
        .await
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reminders_api::Clock;
    use crate::server::{router_with_clock, Engine};
    use crate::sync::SyncBook;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use axum::Router;
    use quince_core::reminders::ReminderList;
    use quince_sync::pass::Outcome;
    use std::sync::Arc;
    use tokio::sync::Mutex;
    use tower::ServiceExt;

    const TOKEN: &str = "t0123456789abcdef0123456789abcdef";
    const NOW: i64 = 1_700_000_000;
    const DAY: i64 = 86_400;

    struct Rig {
        app: Router,
        dir: PathBuf,
        book: Arc<SyncBook>,
        account: String,
    }

    fn rem(guid: &str, list: &str, title: &str, due: Option<i64>) -> Reminder {
        Reminder {
            guid: guid.into(),
            list_guid: list.into(),
            title: title.into(),
            due_at: due,
            ..Reminder::default()
        }
    }

    fn rig(name: &str) -> Rig {
        let dir = std::env::temp_dir().join(format!("bridge-remw-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st"}"#,
        )
        .unwrap();
        std::fs::write(dir.join("owner"), "1").unwrap();
        let engine = Engine::open(&dir, None).unwrap();
        let lib_dir = engine.library_dir().unwrap();
        let account = lib_dir.file_name().unwrap().to_string_lossy().into_owned();
        let mut lib = Library::open(&lib_dir).unwrap();
        lib.set_state(quince_sync::queue::ACCOUNT_KEY, &account)
            .unwrap();
        let list = |g: &str, t: &str, o: i64| ReminderList {
            guid: g.into(),
            title: t.into(),
            sort_order: o,
            enabled: true,
            ..ReminderList::default()
        };
        lib.put_reminder_lists(&[list("L-casa", "Casa", 1), list("L-trab", "Trabalho", 2)])
            .unwrap();
        let mut daily = rem("r-daily", "L-casa", "Remédio", Some(NOW + DAY));
        daily.recur_frequency = Some(0);
        daily.recur_interval = Some(1);
        let mut sub = rem("r-sub", "L-casa", "Sub", None);
        sub.parent_guid = Some("r-pai".into());
        lib.put_reminders(&[
            rem("r-pai", "L-casa", "Mercado", None),
            sub,
            daily,
            rem("r-solo", "L-trab", "Ligar", Some(NOW + 3600)),
        ])
        .unwrap();
        lib.set_state(&synced_key(REMINDERS), "2023-11-14T22:13:20Z")
            .unwrap();
        drop(lib);
        let book = Arc::new(SyncBook::open(&dir, 900));
        let app = router_with_clock(
            Arc::new(Mutex::new(engine)),
            book.clone(),
            TOKEN.into(),
            Clock::fixed(NOW, -3 * 3600),
        );
        Rig {
            app,
            dir,
            book,
            account,
        }
    }

    impl Rig {
        fn pass_ok(&self) {
            self.book.begin(REMINDERS);
            self.book
                .finish(REMINDERS, Outcome::Ok, NOW, self.book.epoch());
        }

        async fn call(&self, method: &str, uri: &str, body: Option<&str>) -> (StatusCode, Value) {
            let mut b = HttpRequest::builder()
                .method(method)
                .uri(uri)
                .header("authorization", format!("Bearer {TOKEN}"))
                .header("x-company-id", "1");
            if body.is_some() {
                b = b.header("content-type", "application/json");
            }
            let req = b.body(Body::from(body.unwrap_or("").to_string())).unwrap();
            let res = self.app.clone().oneshot(req).await.unwrap();
            let status = res.status();
            let bytes = axum::body::to_bytes(res.into_body(), 1 << 20)
                .await
                .unwrap();
            (
                status,
                serde_json::from_slice(&bytes).unwrap_or(Value::Null),
            )
        }
    }

    const NEW: &str = r#"{"listId":"L-trab","title":"  Comprar pão ","notes":"integral","dueAt":"2023-11-20","priority":5,"clientRef":"task-77"}"#;

    #[tokio::test]
    async fn create_is_idempotent_by_client_ref_and_queues_the_send() {
        let r = rig("create");
        let (st, a) = r.call("POST", "/reminders", Some(NEW)).await;
        assert_eq!(st, StatusCode::OK, "{a}");
        let (st, b) = r.call("POST", "/reminders", Some(NEW)).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(a, b, "mesmo clientRef, mesmo lembrete");
        // Outro corpo com o mesmo clientRef não cria outro.
        let other = NEW.replace("Comprar pão", "Outro");
        assert_eq!(
            r.call("POST", "/reminders", Some(&other)).await.1["id"],
            a["id"]
        );
        let id = a["id"].as_str().unwrap();
        let (_, v) = r
            .call("GET", &format!("/reminders/batch?ids={id}"), None)
            .await;
        let it = &v["items"][0];
        assert_eq!(it["title"], "Comprar pão");
        assert_eq!(it["notes"], "integral");
        assert_eq!(it["priority"], 5);
        assert_eq!(it["allDay"], true);
        assert_eq!(it["dueAt"], "2023-11-20T00:00:00Z");
        assert_eq!(it["etag"], a["etag"]);
        // Uma criação e uma edição (notas/prioridade) na fila, nada além disso.
        let lib = Library::open_reader(&r.dir.join("libraries").join(&r.account)).unwrap();
        let kinds: Vec<_> = lib
            .outbox_pending(REMINDERS)
            .unwrap()
            .into_iter()
            .map(|p| p.kind)
            .collect();
        assert_eq!(kinds, ["create", "edit"]);
        // Erros de validação e lista inexistente.
        let bad_list = NEW
            .replace("L-trab", "L-nada")
            .replace("task-77", "task-78");
        assert_eq!(
            r.call("POST", "/reminders", Some(&bad_list)).await.0,
            StatusCode::NOT_FOUND
        );
        let bad_ref = NEW.replace("task-77", "a b");
        assert_eq!(
            r.call("POST", "/reminders", Some(&bad_ref)).await.0,
            StatusCode::BAD_REQUEST
        );
        let empty = NEW.replace("  Comprar pão ", "  ").replace("task-77", "t9");
        assert_eq!(
            r.call("POST", "/reminders", Some(&empty)).await.0,
            StatusCode::BAD_REQUEST
        );
    }

    #[tokio::test]
    async fn a_deleted_client_ref_is_gone_not_recreated() {
        let r = rig("gone");
        let (_, a) = r.call("POST", "/reminders", Some(NEW)).await;
        // Os ids da Apple levam "/" (`Reminder/UUID`): na URL vão codificados.
        let id = a["id"].as_str().unwrap().replace('/', "%2F");
        assert_eq!(
            r.call("DELETE", &format!("/reminders/{id}"), None).await.0,
            StatusCode::OK
        );
        assert_eq!(
            r.call("POST", "/reminders", Some(NEW)).await.0,
            StatusCode::GONE
        );
        assert_eq!(
            r.call("DELETE", &format!("/reminders/{id}"), None).await.0,
            StatusCode::NOT_FOUND
        );
    }

    #[tokio::test]
    async fn patch_conflicts_when_the_base_etag_differs() {
        let r = rig("patch");
        let (_, v) = r.call("GET", "/reminders/batch?ids=r-solo", None).await;
        let etag = v["items"][0]["etag"].as_str().unwrap().to_string();
        let body = format!(r#"{{"title":"Ligar já","baseEtag":"{etag}","priority":1}}"#);
        let (st, ok) = r.call("PATCH", "/reminders/r-solo", Some(&body)).await;
        assert_eq!(st, StatusCode::OK, "{ok}");
        assert_ne!(ok["etag"], etag.as_str());
        // A mesma base agora está velha: 409 e nada muda.
        let stale = format!(r#"{{"title":"Outro","baseEtag":"{etag}"}}"#);
        let (st, v) = r.call("PATCH", "/reminders/r-solo", Some(&stale)).await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(v["error"], "conflict");
        let (_, now) = r.call("GET", "/reminders/batch?ids=r-solo", None).await;
        assert_eq!(now["items"][0]["title"], "Ligar já");
        assert_eq!(now["items"][0]["priority"], 1);
        assert_eq!(now["items"][0]["etag"], ok["etag"]);
        // Limpar o prazo (null), mover de lista e sem base.
        let (st, _) = r
            .call(
                "PATCH",
                "/reminders/r-solo",
                Some(r#"{"dueAt":null,"listId":"L-casa"}"#),
            )
            .await;
        assert_eq!(st, StatusCode::OK);
        let (_, now) = r.call("GET", "/reminders/batch?ids=r-solo", None).await;
        assert!(now["items"][0]["dueAt"].is_null());
        assert_eq!(now["items"][0]["listId"], "L-casa");
        let (st, _) = r
            .call("PATCH", "/reminders/r-solo", Some(r#"{"listId":"L-nada"}"#))
            .await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        assert_eq!(
            r.call("PATCH", "/reminders/r-sub", Some(r#"{"title":"x"}"#))
                .await
                .0,
            StatusCode::NOT_FOUND
        );
        // Completar um comum conclui; reabrir desfaz.
        let (_, done) = r
            .call("PATCH", "/reminders/r-solo", Some(r#"{"completed":true}"#))
            .await;
        assert!(done.get("advanced").is_none());
        let (_, now) = r.call("GET", "/reminders/batch?ids=r-solo", None).await;
        assert_eq!(now["items"][0]["completed"], true);
        r.call("PATCH", "/reminders/r-solo", Some(r#"{"completed":false}"#))
            .await;
        let (_, now) = r.call("GET", "/reminders/batch?ids=r-solo", None).await;
        assert_eq!(now["items"][0]["completed"], false);
    }

    #[tokio::test]
    async fn completing_a_recurring_reminder_advances_its_due_date() {
        let r = rig("recurring");
        let (_, v) = r.call("GET", "/reminders/batch?ids=r-daily", None).await;
        assert_eq!(v["items"][0]["recurring"], true);
        let (st, out) = r
            .call("PATCH", "/reminders/r-daily", Some(r#"{"completed":true}"#))
            .await;
        assert_eq!(st, StatusCode::OK, "{out}");
        assert_eq!(out["advanced"], true);
        let (_, now) = r.call("GET", "/reminders/batch?ids=r-daily", None).await;
        let it = &now["items"][0];
        assert_eq!(it["completed"], false, "segue aberto");
        assert_eq!(it["dueAt"], out["dueAt"]);
        assert_eq!(it["etag"], out["etag"]);
        assert_ne!(
            it["dueAt"],
            crate::sync::iso(NOW + DAY).as_str(),
            "o prazo andou"
        );
        let lib = Library::open_reader(&r.dir.join("libraries").join(&r.account)).unwrap();
        let kinds: Vec<_> = lib
            .outbox_pending(REMINDERS)
            .unwrap()
            .into_iter()
            .map(|p| p.kind)
            .collect();
        assert_eq!(kinds, ["advance"]);
    }

    #[tokio::test]
    async fn the_index_lists_only_top_level_and_is_complete_only_after_a_good_pass() {
        let r = rig("index");
        // Antes de qualquer pass do agendador: 200, mas sem poder concluir exclusão.
        let (st, v) = r.call("GET", "/reminders/index", None).await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["complete"], false);
        assert_eq!(
            v["account"],
            quince_auth::session::account_fingerprint("a@b.c")
        );
        r.pass_ok();
        let (_, v) = r.call("GET", "/reminders/index", None).await;
        assert_eq!(v["complete"], true);
        assert_eq!(v["syncedAt"], "2023-11-14T22:13:20Z");
        let mut ids: Vec<_> = v["items"]
            .as_array()
            .unwrap()
            .iter()
            .map(|i| i["id"].as_str().unwrap().to_string())
            .collect();
        ids.sort();
        assert_eq!(ids, ["r-daily", "r-pai", "r-solo"], "sem a subtarefa");
        let solo = v["items"]
            .as_array()
            .unwrap()
            .iter()
            .find(|i| i["id"] == "r-solo")
            .unwrap();
        assert_eq!(solo["listId"], "L-trab");
        let (_, b) = r.call("GET", "/reminders/batch?ids=r-solo", None).await;
        assert_eq!(
            solo["etag"], b["items"][0]["etag"],
            "índice e lote dão o mesmo etag"
        );
        // Pass em andamento ou com falha: incompleto.
        r.book.begin(REMINDERS);
        assert_eq!(
            r.call("GET", "/reminders/index", None).await.1["complete"],
            false
        );
        r.book
            .finish(REMINDERS, Outcome::Failed, NOW, r.book.epoch());
        assert_eq!(
            r.call("GET", "/reminders/index", None).await.1["complete"],
            false
        );
        r.pass_ok();
        assert_eq!(
            r.call("GET", "/reminders/index", None).await.1["complete"],
            true
        );
        // Outra empresa: 403.
        let req = HttpRequest::builder()
            .uri("/reminders/index")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", "2")
            .body(Body::empty())
            .unwrap();
        assert_eq!(
            r.app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::FORBIDDEN
        );
    }

    #[tokio::test]
    async fn the_index_is_incomplete_and_empty_after_logout() {
        let r = rig("logout");
        r.pass_ok();
        assert_eq!(
            r.call("GET", "/reminders/index", None).await.1["complete"],
            true
        );
        assert_eq!(r.call("POST", "/logout", None).await.0, StatusCode::OK);
        let (st, v) = r.call("GET", "/reminders/index", None).await;
        assert_eq!(st, StatusCode::OK, "{v}");
        assert_eq!(v["complete"], false);
        assert_eq!(v["items"].as_array().unwrap().len(), 0);
        // Sem dona: as escritas não passam.
        assert_ne!(
            r.call("POST", "/reminders", Some(NEW)).await.0,
            StatusCode::OK
        );
    }

    #[tokio::test]
    async fn the_batch_takes_at_most_a_hundred_ids() {
        let r = rig("batch");
        let ids = |n: usize| {
            (0..n)
                .map(|i| format!("x{i}"))
                .collect::<Vec<_>>()
                .join(",")
        };
        let (st, v) = r
            .call("GET", &format!("/reminders/batch?ids={}", ids(100)), None)
            .await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["missing"].as_array().unwrap().len(), 100);
        let (st, v) = r
            .call("GET", &format!("/reminders/batch?ids={}", ids(101)), None)
            .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(v["error"], "too_many_ids");
        assert_eq!(
            r.call("GET", "/reminders/batch", None).await.0,
            StatusCode::BAD_REQUEST
        );
        // Repetidos contam uma vez; subtarefa vem como ausente.
        let (_, v) = r
            .call("GET", "/reminders/batch?ids=r-solo,r-solo,r-sub", None)
            .await;
        assert_eq!(v["items"].as_array().unwrap().len(), 1);
        assert_eq!(v["missing"], json!(["r-sub"]));
    }

    #[tokio::test]
    async fn lists_mark_one_default() {
        let r = rig("default");
        let (_, v) = r.call("GET", "/reminders/lists", None).await;
        let defaults: Vec<_> = v
            .as_array()
            .unwrap()
            .iter()
            .filter(|l| l["isDefault"] == true)
            .collect();
        assert_eq!(defaults.len(), 1);
        assert_eq!(defaults[0]["id"], "L-casa");
    }

    #[tokio::test]
    async fn send_errors_show_up_in_sync_status() {
        let r = rig("outbox");
        r.call("POST", "/reminders", Some(NEW)).await;
        r.call("PATCH", "/reminders/r-solo", Some(r#"{"title":"Novo"}"#))
            .await;
        let status = |v: &Value| {
            v["services"]
                .as_array()
                .unwrap()
                .iter()
                .find(|s| s["service"] == "reminders")
                .unwrap()
                .clone()
        };
        let (_, s) = r.call("GET", "/sync/status", None).await;
        assert_eq!(status(&s)["outbox"]["pending"], 3);
        assert_eq!(status(&s)["outbox"]["refusedCount"], 0);
        let (data, _) = crate::sync::open_library(&r.dir, &r.account).unwrap();
        // Apple fora do ar: fica na fila, contado como nova tentativa, sem recusa.
        let rep = crate::sync::drain_with(&data, &r.account, |_| async {
            Err(quince_icloud::Error::Busy(None))
        })
        .await;
        assert!(!rep.sent);
        let (_, s) = r.call("GET", "/sync/status", None).await;
        assert_eq!(status(&s)["outbox"]["pending"], 3);
        assert_eq!(status(&s)["outbox"]["retrying"], 1);
        // A Apple recusa a primeira (a criação) e aceita as outras.
        let calls = std::sync::atomic::AtomicUsize::new(0);
        let rep = crate::sync::drain_with(&data, &r.account, |_| {
            let n = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            async move {
                if n == 0 {
                    Err(quince_icloud::Error::Refused("não".into()))
                } else {
                    Ok(())
                }
            }
        })
        .await;
        assert!(rep.sent);
        let (_, s) = r.call("GET", "/sync/status", None).await;
        let o = &status(&s)["outbox"];
        assert_eq!(o["pending"], 0);
        assert_eq!(o["refusedCount"], 1);
        assert_eq!(o["refused"][0]["kind"], "create");
        assert_eq!(o["refused"][0]["reason"], "não");
    }

    #[test]
    fn due_dates_parse_strictly() {
        let due_of = |s: &str, a: Option<bool>| parse_due(s, a).unwrap_or_else(|_| panic!("data válida: {s}"));
        assert_eq!(
            due_of("2023-11-14", None),
            (1_699_920_000, true)
        );
        assert_eq!(
            due_of("2023-11-14T22:13:20Z", None),
            (1_700_000_000, false)
        );
        assert_eq!(
            due_of("2023-11-14T19:13:20-03:00", None),
            (1_700_000_000, false)
        );
        assert_eq!(
            due_of("2023-11-14T19:13:20.250-03:00", None).0,
            1_700_000_000
        );
        // Dia inteiro: vale a data escrita, não a hora.
        assert_eq!(
            due_of("2023-11-14T23:30:00-03:00", Some(true)),
            (1_699_920_000, true)
        );
        for bad in [
            "",
            "2023-13-01",
            "2023-02-30",
            "2023-11-14T25:00:00Z",
            "2023-11-14 10:00:00Z",
            "2023-11-14T10:00:00",
            "ontem",
        ] {
            assert!(parse_due(bad, None).is_err(), "{bad}");
        }
    }
}
