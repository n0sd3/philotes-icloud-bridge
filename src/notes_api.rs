//! Rotas de leitura de Notas (B2): `/notes/folders`, `/notes` e `/notes/{id}`.
//!
//! Leem a cópia local (`libraries/<conta>/library.db`) por uma conexão só de leitura
//! (`Library::open_reader`): o WAL deixa ler enquanto o agendador escreve, e nunca se chama
//! `Library::open`, que criaria uma biblioteca vazia e transformaria `not_synced` em 200 vazio.
//! O mutex do `Engine` só é segurado para conferir a empresa e achar a pasta.

use crate::server::{allowed, company, internal, read_owner, ApiError, AppState};
use crate::sync::iso;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use quince_core::notes::{Note, TRASH_FOLDER};
use quince_core::Library;
use serde::Deserialize;
use serde_json::{json, Value};
use std::path::PathBuf;

pub(crate) const DEFAULT_LIMIT: i64 = 50;
pub(crate) const MAX_LIMIT: i64 = 200;
pub(crate) const MAX_QUERY_CHARS: usize = 200;
pub(crate) const CURSOR_PREFIX: &str = "v1:";

pub(crate) fn err(status: StatusCode, code: &'static str) -> ApiError {
    ApiError(status, code, String::new())
}

pub(crate) fn bad_query(_: QueryRejection) -> ApiError {
    // Sem o texto do serde: ele repete pedaço da consulta (o termo de busca).
    err(StatusCode::BAD_REQUEST, "bad_query")
}

/// Empresa dona + pasta da biblioteca; sem dona, sem conta ou sem arquivo, `not_synced`.
/// `service` é o serviço cujo primeiro pass `Ok` precisa ter gravado o marcador.
pub(crate) async fn open_reader(
    st: &AppState,
    headers: &HeaderMap,
    service: &str,
) -> Result<Library, ApiError> {
    open_reader_dirs(st, headers, service).await.map(|(lib, _, _)| lib)
}

/// Como [`open_reader`], e devolve também a pasta de estado e a da biblioteca (Fotos grava o
/// cache de miniaturas ao lado dela e precisa da conta para chaveá-lo).
pub(crate) async fn open_reader_dirs(
    st: &AppState,
    headers: &HeaderMap,
    service: &str,
) -> Result<(Library, PathBuf, PathBuf), ApiError> {
    let company = company(headers)?;
    let dirs: Option<(PathBuf, PathBuf)> = {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        // Depois de sair (`/logout` apaga a dona) a cópia local não é de ninguém.
        if read_owner(&e.dir).as_deref() != Some(company.as_str()) {
            None
        } else {
            e.library_dir().map(|d| (e.dir.clone(), d))
        }
    };
    let (state_dir, dir) = dirs
        .filter(|(_, d)| d.join("library.db").is_file())
        .ok_or_else(|| err(StatusCode::CONFLICT, "not_synced"))?;
    let lib = Library::open_reader(&dir).map_err(|_| err(StatusCode::CONFLICT, "not_synced"))?;
    // O `library.db` pode existir por um pass que ainda não terminou: só vale depois do
    // primeiro pass bom, que grava o marcador.
    match lib.state(&crate::sync::synced_key(service)) {
        Ok(Some(_)) => Ok((lib, state_dir, dir)),
        _ => Err(err(StatusCode::CONFLICT, "not_synced")),
    }
}

/// Roda a leitura fora do executor async.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(work).await.map_err(internal)?
}

fn has_attachments(lib: &Library, guid: &str) -> bool {
    lib.note_runs(guid)
        .ok()
        .flatten()
        .is_some_and(|runs| runs.contains("\"attachment\""))
}

fn item(lib: &Library, n: &Note) -> Value {
    json!({
        "id": n.guid,
        "title": n.title,
        "snippet": n.snippet,
        "folderId": n.folder_guid,
        "pinned": n.pinned,
        "locked": n.locked,
        "modifiedAt": n.modified_at.map(iso),
        "hasAttachments": has_attachments(lib, &n.guid),
    })
}

pub async fn folders(State(st): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let lib = open_reader(&st, &headers, quince_sync::pass::NOTES).await?;
    blocking(move || {
        let list = lib.note_folders().map_err(internal)?;
        let (_, per) = lib.note_counts().map_err(internal)?;
        let out: Vec<Value> = list
            .iter()
            .map(|f| {
                let count = per.iter().find(|(g, _)| *g == f.guid).map_or(0, |(_, n)| *n);
                json!({
                    "id": f.guid,
                    "name": f.title,
                    "count": count,
                    "isTrash": f.guid == TRASH_FOLDER,
                    "parentId": f.parent_guid,
                })
            })
            .collect();
        Ok(Json(Value::Array(out)))
    })
    .await
}

#[derive(Deserialize)]
pub struct ListQuery {
    folder: Option<String>,
    q: Option<String>,
    limit: Option<i64>,
    cursor: Option<String>,
}

/// Cursor opaco: hoje um deslocamento (`v1:<n>`); quem chama não deve interpretá-lo.
pub(crate) fn parse_cursor(raw: Option<&str>) -> Result<usize, ApiError> {
    match raw.filter(|c| !c.is_empty()) {
        None => Ok(0),
        Some(c) => c
            .strip_prefix(CURSOR_PREFIX)
            .and_then(|n| n.parse::<usize>().ok())
            .ok_or_else(|| err(StatusCode::BAD_REQUEST, "bad_cursor")),
    }
}

pub async fn list(
    State(st): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<ListQuery>, QueryRejection>,
) -> Result<Json<Value>, ApiError> {
    let Query(query) = query.map_err(bad_query)?;
    let offset = parse_cursor(query.cursor.as_deref())?;
    let limit = query.limit.unwrap_or(DEFAULT_LIMIT).clamp(1, MAX_LIMIT) as usize;
    let text = query.q.as_deref().map(str::trim).filter(|q| !q.is_empty()).map(str::to_string);
    if text.as_ref().is_some_and(|q| q.chars().count() > MAX_QUERY_CHARS) {
        return Err(err(StatusCode::BAD_REQUEST, "bad_query"));
    }
    let folder = query.folder.filter(|f| !f.is_empty());
    let lib = open_reader(&st, &headers, quince_sync::pass::NOTES).await?;
    blocking(move || {
        // Fixadas primeiro, depois a mais recente: a ordem já vem assim da biblioteca.
        let mut notes = match &text {
            Some(q) => {
                let mut found = lib.search_notes(q).map_err(internal)?;
                if let Some(f) = &folder {
                    found.retain(|n| n.folder_guid.as_deref() == Some(f.as_str()));
                }
                found
            }
            None => lib.notes_in(folder.as_deref()).map_err(internal)?,
        };
        let total = notes.len();
        let page: Vec<Note> = notes.drain(..).skip(offset).take(limit).collect();
        let next = (offset + page.len() < total).then(|| format!("{CURSOR_PREFIX}{}", offset + page.len()));
        let items: Vec<Value> = page.iter().map(|n| item(&lib, n)).collect();
        Ok(Json(json!({ "items": items, "nextCursor": next })))
    })
    .await
}

pub async fn show(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, ApiError> {
    let lib = open_reader(&st, &headers, quince_sync::pass::NOTES).await?;
    blocking(move || {
        let note = lib
            .note(&id)
            .map_err(internal)?
            .ok_or_else(|| err(StatusCode::NOT_FOUND, "not_found"))?;
        let body = if note.locked { None } else { lib.note_body(&id).map_err(internal)? };
        let raw_runs = if note.locked { None } else { lib.note_runs(&id).map_err(internal)? };
        Ok(Json(detail(&note, body.as_deref(), raw_runs.as_deref())))
    })
    .await
}

/// A nota inteira como `GET /notes/{id}` a devolve; as escritas (`notes_write`) respondem no
/// mesmo formato, montado do registro que a Apple devolveu.
pub(crate) fn detail(note: &Note, body: Option<&str>, raw_runs: Option<&str>) -> Value {
    let (runs, reason) = rich(note, body, raw_runs);
    json!({
        "id": note.guid,
        "title": note.title,
        "snippet": note.snippet,
        "folderId": note.folder_guid,
        "pinned": note.pinned,
        "locked": note.locked,
        "modifiedAt": note.modified_at.map(iso),
        "hasAttachments": raw_runs.is_some_and(|r| r.contains("\"attachment\"")),
        "createdAt": note.created_at.map(iso),
        "body": body,
        // N1 (editor rico): a formatação em forma canônica (`canonical_runs`, a mesma comparação
        // que decide se um save escreve) e se a nota pode ser editada; o motivo quando não pode.
        "runs": runs,
        "editable": reason.is_none(),
        "editableReason": reason,
    })
}

/// Estilos de parágrafo que o editor conhece (ver `ckdocument::Run`): título, cabeçalho,
/// subcabeçalho, monoespaçado, marcadores, traços, numerada, checklist.
pub(crate) const KNOWN_STYLES: [u64; 8] = [0, 1, 2, 4, 100, 101, 102, 103];

/// A formatação canônica da nota (quando os runs descrevem o texto) e o motivo de ela não ser
/// editável no editor rico, `None` quando é. Só o que a crate e o conversor do editor do
/// cliente (runs → documento do editor → runs) reproduzem exatamente fica editável; nota
/// compartilhada não é distinguível na biblioteca local e fica para a escrita.
pub(crate) fn rich(
    note: &Note,
    body: Option<&str>,
    raw: Option<&str>,
) -> (Option<Vec<quince_icloud::ckdocument::Run>>, Option<&'static str>) {
    use quince_icloud::ckdocument::Run;
    if note.locked {
        return (None, Some("locked"));
    }
    let parsed: Option<Vec<Run>> = raw.map(serde_json::from_str).transpose().unwrap_or(None);
    let canon = match (body, parsed.as_deref()) {
        (Some(b), Some(r)) => quince_icloud::notes::canonical_runs(b, r),
        _ => None,
    };
    let reason = if !note.editable || body.is_none() {
        // A crate recusa reescrever o documento (formato não modelado, texto vindo de arquivo).
        Some("not_rewritable")
    } else if raw.is_none() {
        // Sem runs, um save mandaria formatação nova sobre uma base vazia: escreveria.
        Some("no_runs")
    } else if parsed.is_none() {
        Some("runs_unreadable")
    } else if canon.is_none() {
        Some("runs_mismatch")
    } else if !attachments_in_place(body.unwrap_or_default(), parsed.as_deref().unwrap_or_default()) {
        Some("attachment_layout")
    } else if canon.iter().flatten().any(|r| r.style.is_some_and(|s| !KNOWN_STYLES.contains(&s))) {
        Some("unknown_style")
    } else if note.folder_guid.as_deref() == Some(TRASH_FOLDER) {
        // Como no iCloud: nota apagada se recupera antes de editar.
        Some("in_trash")
    } else {
        None
    };
    (canon, reason)
}

/// Cada anexo num run de exatamente um caractere U+FFFC, e nenhum id repetido: a regra que a
/// crate impõe a toda escrita (`attachments_sound`).
fn attachments_in_place(body: &str, runs: &[quince_icloud::ckdocument::Run]) -> bool {
    let units: Vec<u16> = body.encode_utf16().collect();
    let mut seen = std::collections::HashSet::new();
    let mut at = 0usize;
    for r in runs {
        if let Some(id) = &r.attachment {
            if r.length != 1 || units.get(at) != Some(&0xFFFC) || !seen.insert(id.as_str()) {
                return false;
            }
        }
        at += usize::try_from(r.length).unwrap_or(usize::MAX / 2);
    }
    true
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::{router, Engine};
    use crate::sync::SyncBook;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use axum::Router;
    use quince_core::notes::NoteFolder;
    use std::sync::Arc;
    use tokio::sync::Mutex;
    use tower::ServiceExt;

    const TOKEN: &str = "t0123456789abcdef0123456789abcdef";

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bridge-notes-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn note(guid: &str, folder: &str, title: &str, body: &str, pinned: bool, at: i64) -> Note {
        Note {
            guid: guid.into(),
            folder_guid: Some(folder.into()),
            title: title.into(),
            snippet: Some(body.chars().take(40).collect()),
            body: Some(body.into()),
            locked: false,
            pinned,
            created_at: Some(at - 100),
            modified_at: Some(at),
            editable: true,
            etag: None,
            runs: None,
            shared_by: None,
        }
    }

    /// Estado de uma conta conectada (dsid 42, dona 1) com uma biblioteca de 6 notas em 2
    /// pastas + lixeira, montada pela própria API do quince-core.
    fn seeded(name: &str, with_library: bool) -> (Router, PathBuf) {
        let dir = temp_dir(name);
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st"}"#,
        )
        .unwrap();
        std::fs::write(dir.join("owner"), "1").unwrap();
        let engine = Engine::open(&dir, None).unwrap();
        if with_library {
            let lib_dir = engine.library_dir().expect("dsid no session.json");
            let mut lib = Library::open(&lib_dir).unwrap();
            let folder = |g: &str, t: &str, o: i64| NoteFolder {
                guid: g.into(),
                title: t.into(),
                sort_order: o,
                parent_guid: None,
                shared_by: None,
            };
            lib.put_note_folders(&[
                folder("F-notes", "Notas", 1),
                folder("F-work", "Trabalho", 2),
                folder(TRASH_FOLDER, "Apagadas", 3),
            ])
            .unwrap();
            lib.put_notes(&[
                note("n1", "F-notes", "Compras", "leite café pão", false, 1_700_000_100),
                note("n2", "F-notes", "Ideias", "uma ideia sobre abacaxi", true, 1_700_000_050),
                note("n3", "F-notes", "Receita", "bolo de café com canela", false, 1_700_000_300),
                note("n4", "F-work", "Reunião", "pauta da reunião", false, 1_700_000_200),
                note("n5", "F-work", "Projeto", "cronograma do projeto", false, 1_700_000_400),
                note("n6", TRASH_FOLDER, "Velha", "nota apagada de café", false, 1_700_000_500),
            ])
            .unwrap();
            lib.set_state(&crate::sync::synced_key("notes"), "2023-11-14T22:13:20Z").unwrap();
            lib.set_note_runs("n4", r#"[{"length":1,"attachment":"A1"}]"#).unwrap();
        }
        let engine = Arc::new(Mutex::new(engine));
        (router(engine, Arc::new(SyncBook::open(&dir, 900)), TOKEN.into()), dir)
    }

    async fn get(app: &Router, uri: &str, company: &str) -> (StatusCode, Value) {
        let req = HttpRequest::builder()
            .uri(uri)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company)
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    fn ids(v: &Value) -> Vec<String> {
        v["items"].as_array().unwrap().iter().map(|i| i["id"].as_str().unwrap().to_string()).collect()
    }

    #[tokio::test]
    async fn folders_with_counts_and_trash() {
        let (app, _) = seeded("folders", true);
        let (st, v) = get(&app, "/notes/folders", "1").await;
        assert_eq!(st, StatusCode::OK);
        let f = v.as_array().unwrap();
        assert_eq!(f.len(), 3);
        assert_eq!(f[0]["id"], "F-notes");
        assert_eq!(f[0]["name"], "Notas");
        assert_eq!(f[0]["count"], 3);
        assert_eq!(f[0]["isTrash"], false);
        assert_eq!(f[1]["count"], 2);
        assert_eq!(f[2]["isTrash"], true);
        assert_eq!(f[2]["count"], 1);
    }

    #[tokio::test]
    async fn list_orders_pinned_first_then_recent_and_hides_the_trash() {
        let (app, _) = seeded("order", true);
        let (st, v) = get(&app, "/notes", "1").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ids(&v), ["n2", "n5", "n3", "n4", "n1"]);
        assert!(v["nextCursor"].is_null());
        let first = &v["items"][0];
        assert_eq!(first["pinned"], true);
        assert_eq!(first["folderId"], "F-notes");
        assert_eq!(first["modifiedAt"], "2023-11-14T22:14:10Z");
        assert_eq!(first["hasAttachments"], false);
        assert!(first.get("body").is_none());
        let (_, work) = get(&app, "/notes?folder=F-work", "1").await;
        assert_eq!(ids(&work), ["n5", "n4"]);
        assert_eq!(work["items"][1]["hasAttachments"], true);
        let (_, trash) = get(&app, &format!("/notes?folder={TRASH_FOLDER}"), "1").await;
        assert_eq!(ids(&trash), ["n6"]);
    }

    #[tokio::test]
    async fn pagination_walks_every_note_once() {
        let (app, _) = seeded("pages", true);
        let (_, p1) = get(&app, "/notes?limit=2", "1").await;
        assert_eq!(ids(&p1), ["n2", "n5"]);
        let c1 = p1["nextCursor"].as_str().unwrap().to_string();
        let (_, p2) = get(&app, &format!("/notes?limit=2&cursor={c1}"), "1").await;
        assert_eq!(ids(&p2), ["n3", "n4"]);
        let c2 = p2["nextCursor"].as_str().unwrap().to_string();
        let (_, p3) = get(&app, &format!("/notes?limit=2&cursor={c2}"), "1").await;
        assert_eq!(ids(&p3), ["n1"]);
        assert!(p3["nextCursor"].is_null());
        // Teto de 200 e mínimo de 1; cursor e número inválidos são 400.
        let (st, _) = get(&app, "/notes?limit=9999", "1").await;
        assert_eq!(st, StatusCode::OK);
        let (_, one) = get(&app, "/notes?limit=0", "1").await;
        assert_eq!(ids(&one).len(), 1);
        assert_eq!(get(&app, "/notes?cursor=lixo", "1").await.0, StatusCode::BAD_REQUEST);
        assert_eq!(get(&app, "/notes?limit=abc", "1").await.0, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn search_uses_the_index_and_can_be_narrowed_by_folder() {
        let (app, _) = seeded("search", true);
        // Sem acento e sem a lixeira, como no app.
        let (st, v) = get(&app, "/notes?q=cafe", "1").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(ids(&v), ["n3", "n1"]);
        let (_, v) = get(&app, "/notes?q=caf%C3%A9&folder=F-work", "1").await;
        assert!(ids(&v).is_empty());
        let (_, v) = get(&app, "/notes?q=projeto", "1").await;
        assert_eq!(ids(&v), ["n5"]);
        let (_, v) = get(&app, "/notes?q=%20%20", "1").await;
        assert_eq!(ids(&v).len(), 5);
    }

    #[tokio::test]
    async fn note_by_id_with_plain_body_and_404() {
        let (app, _) = seeded("show", true);
        let (st, v) = get(&app, "/notes/n3", "1").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["title"], "Receita");
        assert_eq!(v["body"], "bolo de café com canela");
        assert_eq!(v["createdAt"], "2023-11-14T22:16:40Z");
        assert_eq!(v["modifiedAt"], "2023-11-14T22:18:20Z");
        let (st, v) = get(&app, "/notes/nao-existe", "1").await;
        assert_eq!(st, StatusCode::NOT_FOUND);
        assert_eq!(v["error"], "not_found");
    }

    /// N1: a leitura traz runs canônicos + editable/editableReason, e as chaves antigas seguem.
    #[tokio::test]
    async fn note_by_id_carries_canonical_runs_and_the_editable_flag() {
        let (app, dir) = seeded("rich", true);
        {
            let account = quince_sync::queue::account_tag("42");
            let mut lib = Library::open(&dir.join("libraries").join(account)).unwrap();
            // "bolo de café com canela" = 23 unidades; cabeçalho na linha, "bolo" em negrito,
            // cortado em pedaços como a Apple corta.
            lib.set_note_runs(
                "n3",
                r#"[{"length":4,"style":1,"bold":true},{"length":10,"style":1},{"length":9,"style":1}]"#,
            )
            .unwrap();
            lib.set_note_runs("n2", r#"[{"length":3}]"#).unwrap(); // não cobre o texto
            lib.set_note_runs("n5", r#"[{"length":21,"style":77}]"#).unwrap();
            lib.set_note_runs("n6", r#"[{"length":20}]"#).unwrap();
            let mut locked = note("n7", "F-notes", "Cofre", "segredo", false, 1_700_000_600);
            locked.locked = true;
            let mut flat = note("n8", "F-notes", "Arquivo", "abc", false, 1_700_000_700);
            flat.editable = false;
            let att = note("n9", "F-notes", "Tabela", "a\u{FFFC}\nb", false, 1_700_000_800);
            let dup = note("n10", "F-notes", "Dup", "\u{FFFC}\u{FFFC}", false, 1_700_000_900);
            lib.put_notes(&[locked, flat, att, dup]).unwrap();
            lib.set_note_runs("n7", r#"[{"length":7}]"#).unwrap();
            lib.set_note_runs("n8", r#"[{"length":3}]"#).unwrap();
            lib.set_note_runs("n9", r#"[{"length":1},{"length":1,"attachment":"T1"},{"length":2}]"#)
                .unwrap();
            lib.set_note_runs("n10", r#"[{"length":1,"attachment":"T1"},{"length":1,"attachment":"T1"}]"#)
                .unwrap();
        }
        let (st, v) = get(&app, "/notes/n3", "1").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["body"], "bolo de café com canela");
        assert_eq!(v["title"], "Receita");
        assert_eq!(v["editable"], true);
        assert!(v["editableReason"].is_null());
        let runs = v["runs"].as_array().unwrap();
        assert_eq!(runs.len(), 2, "{v}");
        assert_eq!((runs[0]["length"].as_u64(), runs[0]["bold"].as_bool()), (Some(4), Some(true)));
        assert_eq!((runs[1]["length"].as_u64(), runs[1]["style"].as_u64()), (Some(19), Some(1)));
        let reason = |v: &Value| v["editableReason"].as_str().map(str::to_string);
        let (_, v) = get(&app, "/notes/n1", "1").await;
        assert_eq!((v["editable"].as_bool(), reason(&v).as_deref()), (Some(false), Some("no_runs")));
        assert!(v["runs"].is_null());
        let (_, v) = get(&app, "/notes/n2", "1").await;
        assert_eq!(reason(&v).as_deref(), Some("runs_mismatch"));
        let (_, v) = get(&app, "/notes/n5", "1").await;
        assert_eq!(reason(&v).as_deref(), Some("unknown_style"));
        let (_, v) = get(&app, "/notes/n6", "1").await;
        assert_eq!(reason(&v).as_deref(), Some("in_trash"));
        assert_eq!(v["runs"][0]["length"], 20, "a lixeira ainda mostra a formatação");
        let (_, v) = get(&app, "/notes/n7", "1").await;
        assert_eq!(reason(&v).as_deref(), Some("locked"));
        assert!(v["body"].is_null() && v["runs"].is_null());
        let (_, v) = get(&app, "/notes/n8", "1").await;
        assert_eq!(reason(&v).as_deref(), Some("not_rewritable"));
        let (_, v) = get(&app, "/notes/n9", "1").await;
        assert_eq!(v["editable"], true, "{v}");
        assert_eq!(v["runs"][1]["attachment"], "T1");
        let (_, v) = get(&app, "/notes/n10", "1").await;
        assert_eq!(reason(&v).as_deref(), Some("attachment_layout"));
    }

    #[tokio::test]
    async fn no_library_yet_is_not_synced_and_nothing_is_created() {
        let (app, dir) = seeded("notsynced", false);
        for uri in ["/notes", "/notes/folders", "/notes/n1"] {
            let (st, v) = get(&app, uri, "1").await;
            assert_eq!(st, StatusCode::CONFLICT, "{uri}");
            assert_eq!(v["error"], "not_synced");
        }
        assert!(!dir.join("libraries").exists());
    }

    /// `library.db` existe (pass em andamento) mas sem o marcador do primeiro pass bom.
    #[tokio::test]
    async fn a_library_without_the_first_ok_marker_is_not_synced() {
        let (app, dir) = seeded("nomarker", true);
        let account = quince_sync::queue::account_tag("42");
        let lib_dir = dir.join("libraries").join(account);
        {
            let mut lib = Library::open(&lib_dir).unwrap();
            lib.conn_mut()
                .execute("DELETE FROM app_state WHERE key = ?1", [crate::sync::synced_key("notes")])
                .unwrap();
        }
        let (st, v) = get(&app, "/notes", "1").await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(v["error"], "not_synced");
    }

    /// Sair apaga a cópia local e zera o estado; uma empresa nova com o mesmo dsid não lê as
    /// notas antigas.
    #[tokio::test]
    async fn logout_wipes_the_library_and_the_next_owner_sees_nothing() {
        let (app, dir) = seeded("logoutwipe", true);
        assert_eq!(get(&app, "/notes", "1").await.0, StatusCode::OK);
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/logout")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", "1")
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::OK);
        assert!(!dir.join("libraries").exists());
        // Empresa 2 reabre uma sessão com o mesmo dsid: nada da biblioteca antiga.
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st"}"#,
        )
        .unwrap();
        std::fs::write(dir.join("owner"), "2").unwrap();
        let (st, v) = get(&app, "/notes", "2").await;
        assert_eq!(st, StatusCode::CONFLICT, "{v}");
        assert_eq!(v["error"], "not_synced");
        let (_, s) = get(&app, "/sync/status", "2").await;
        assert!(s["services"][0]["lastOkAt"].is_null() && s["services"][0]["lastError"].is_null());
    }

    async fn post(app: &Router, uri: &str, company: &str, body: &str) -> (StatusCode, Value) {
        let req = HttpRequest::builder()
            .method("POST")
            .uri(uri)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company)
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    /// N2: as escritas conferem a dona e o corpo antes de qualquer conversa com a Apple (aqui
    /// não há Apple: um pedido que passasse disso travaria ou erraria de outro jeito).
    #[tokio::test]
    async fn note_writes_check_owner_and_body_before_apple() {
        let (app, _) = seeded("writes", true);
        let save = r#"{"base":"ab","baseRuns":[{"length":2}],"body":"abc","runs":[{"length":3}]}"#;
        for (uri, body) in [
            ("/notes/n1/save", save),
            ("/notes/n1/trash", "{}"),
            ("/notes/n1/move", r#"{"folder":"F-work"}"#),
            ("/notes/n1/restore", "{}"),
            ("/notes", r#"{"id":"0F8E2A4C-1B3D-4E5F-8A9B-0C1D2E3F4A5B","body":"x"}"#),
            ("/notes/folders", r#"{"name":"Nova"}"#),
            ("/notes/folders/F-work/rename", r#"{"name":"Nova"}"#),
        ] {
            let (st, v) = post(&app, uri, "2", body).await;
            assert_eq!((st, v["error"].as_str()), (StatusCode::FORBIDDEN, Some("not_owner")), "{uri}");
        }
        // Runs que não cobrem o texto, estilo desconhecido, anexo sumido do texto.
        for body in [
            r#"{"base":"ab","baseRuns":[{"length":2}],"body":"abc","runs":[{"length":2}]}"#,
            r#"{"base":"ab","baseRuns":[{"length":2}],"body":"abc","runs":[{"length":3,"style":9}]}"#,
            r#"{"base":"a￼","baseRuns":[{"length":1},{"length":1,"attachment":"T1"}],"body":"a","runs":[{"length":1}]}"#,
            r#"{"base":"ab","baseRuns":[{"length":2}],"body":"a\rb","runs":[{"length":3}]}"#,
        ] {
            let (st, v) = post(&app, "/notes/n1/save", "1", body).await;
            assert_eq!(st, StatusCode::BAD_REQUEST, "{body} {v}");
        }
        let (st, v) = post(&app, "/notes", "1", r#"{"id":"nota-1","body":"x"}"#).await;
        assert_eq!((st, v["error"].as_str()), (StatusCode::BAD_REQUEST, Some("bad_id")));
        let (st, _) = post(
            &app,
            "/notes",
            "1",
            r#"{"id":"0F8E2A4C-1B3D-4E5F-8A9B-0C1D2E3F4A5B","body":"   "}"#,
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        let (st, v) = post(&app, "/notes/folders/DefaultFolder-CloudKit/rename", "1", r#"{"name":"x"}"#).await;
        assert_eq!((st, v["error"].as_str()), (StatusCode::BAD_REQUEST, Some("bad_folder")));
        let (st, _) = post(&app, "/notes/folders", "1", r#"{"name":"  "}"#).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn the_wrong_company_and_a_missing_token_get_the_usual_errors() {
        let (app, _) = seeded("tenancy", true);
        for uri in ["/notes", "/notes/folders", "/notes/n1", "/sync/status"] {
            let (st, v) = get(&app, uri, "2").await;
            assert_eq!(st, StatusCode::FORBIDDEN, "{uri}");
            assert_eq!(v["error"], "not_owner");
        }
        assert_eq!(get(&app, "/notes", "1 OR 1").await.0, StatusCode::BAD_REQUEST);
        let req = HttpRequest::builder().uri("/notes").header("x-company-id", "1").body(Body::empty()).unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
    }
}
