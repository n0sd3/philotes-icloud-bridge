//! Rotas de leitura de Lembretes (B3): `/reminders/lists`, `/reminders` e `/reminders/{id}`.
//!
//! Mesmo desenho das Notas (B2): conexão só de leitura (`open_reader`, marcador do primeiro pass
//! `Ok` de `reminders`), erros `{error, detail}`, cursor opaco `v1:<offset>`.
//!
//! As listas e a consulta de uma lista vêm da API do `quince-core` (`reminder_lists`,
//! `reminder_sections`, `reminder`, `subtasks_of`, `reminder_smart_lists`,
//! `reminders_in_smart_list`, `reminder_extras`). As visões (`today`, `scheduled`…) são
//! calculadas aqui sobre uma leitura SQL das mesmas tabelas, porque as do crate
//! (`reminders_smart`, `search_reminders`) cortam em 1000 itens (`MOST_AT_ONCE`) e usam o fuso
//! do sistema, o que quebraria a paginação e o "hoje" fixo dos testes. A busca usa o mesmo
//! dobramento de caixa/acento do crate (`quince_core::fold`), em memória.

use crate::notes_api::{
    bad_query, blocking, err, open_reader, parse_cursor, CURSOR_PREFIX, DEFAULT_LIMIT, MAX_LIMIT,
    MAX_QUERY_CHARS,
};
use crate::server::{internal, ApiError, AppState};
use crate::sync::iso;
use axum::extract::rejection::QueryRejection;
use axum::extract::{Path as UrlPath, Query, State};
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use quince_core::fold;
use quince_core::reminders::Reminder;
use quince_core::Library;
use quince_sync::pass::REMINDERS;
use serde::Deserialize;
use serde_json::{json, Value};
use std::collections::{HashMap, HashSet};

/// Fuso padrão: America/Sao_Paulo, sem horário de verão desde 2019 (UTC-03:00).
const DEFAULT_OFFSET: i64 = -3 * 3600;

/// Relógio e fuso das visões. `fixed` só existe nos testes.
#[derive(Clone, Copy)]
pub struct Clock {
    /// Deslocamento fixo do fuso local em segundos (positivo a leste de Greenwich).
    offset: i64,
    fixed: Option<i64>,
}

impl Clock {
    /// `SKYKEEP_TZ`: `America/Sao_Paulo` (padrão), `UTC` ou um deslocamento fixo `±HH:MM`.
    /// Outro nome de fuso (sem banco de fusos no container, sem dependência nova) cai no
    /// padrão com um aviso no log.
    pub fn from_env() -> Self {
        let raw = std::env::var("SKYKEEP_TZ").ok();
        let offset = parse_tz(raw.as_deref()).unwrap_or_else(|| {
            eprintln!("SKYKEEP_TZ não reconhecido: usando America/Sao_Paulo (-03:00)");
            DEFAULT_OFFSET
        });
        Self { offset, fixed: None }
    }

    #[cfg(test)]
    pub fn fixed(now: i64, offset: i64) -> Self {
        Self { offset, fixed: Some(now) }
    }

    /// Deslocamento do fuso local em segundos (positivo a leste de Greenwich).
    pub(crate) fn offset(&self) -> i64 {
        self.offset
    }

    pub(crate) fn now(&self) -> i64 {
        self.fixed.unwrap_or_else(crate::server::now)
    }

    /// (fim do dia local em UTC, meia-noite UTC do dia seguinte à data local).
    /// O primeiro limita lembretes com hora; o segundo, os de dia inteiro (a Apple guarda a
    /// data de um "dia inteiro" como a meia-noite UTC daquele dia).
    fn day_bounds(&self, now: i64) -> (i64, i64) {
        let next_local_midnight = (now + self.offset).div_euclid(86_400) * 86_400 + 86_400;
        (next_local_midnight - self.offset, next_local_midnight)
    }
}

/// Fuso POSIX equivalente a um deslocamento fixo (o sinal do POSIX é o inverso): -03:00 vira
/// `<-03>3`, +05:30 vira `<+0530>-5:30`, 0 vira `UTC0`. Não precisa de tzdata.
pub fn posix_tz(offset: i64) -> String {
    if offset == 0 {
        return "UTC0".into();
    }
    let sign = if offset < 0 { '-' } else { '+' };
    let (h, m) = (offset.abs() / 3600, offset.abs() % 3600 / 60);
    let name = if m == 0 { format!("{sign}{h:02}") } else { format!("{sign}{h:02}{m:02}") };
    let inverse = if offset < 0 { "" } else { "-" };
    let value = if m == 0 { format!("{inverse}{h}") } else { format!("{inverse}{h}:{m:02}") };
    format!("<{name}>{value}")
}

/// O quince lê lembretes "flutuantes" (sem fuso, não de dia inteiro) no fuso do **sistema**
/// (`jiff::tz::TimeZone::system()`), que no container é UTC. Para o "hoje" e o `due` baterem
/// com `SKYKEEP_TZ`, o processo exporta `TZ` com a string POSIX equivalente (sem tzdata).
/// Um `TZ` já definido pelo operador é respeitado; se divergir, só avisa no log.
///
/// Tem de rodar no início de `main`, antes do runtime tokio e de qualquer thread.
pub fn export_process_tz() {
    let offset = parse_tz(std::env::var("SKYKEEP_TZ").ok().as_deref()).unwrap_or(DEFAULT_OFFSET);
    let want = posix_tz(offset);
    match std::env::var("TZ") {
        Err(_) => {
            // SAFETY: `set_var` só é perigoso com outras threads lendo/escrevendo o ambiente.
            // Aqui roda como primeira instrução de `main`, antes de criar o runtime tokio ou
            // qualquer thread, então o processo ainda tem uma única thread.
            unsafe { std::env::set_var("TZ", &want) };
        }
        Ok(tz) if tz != want => {
            eprintln!("TZ={tz} difere de SKYKEEP_TZ ({want}): lembretes sem fuso seguem o TZ");
        }
        Ok(_) => {}
    }
}

/// `None` = nome que não sabemos converter.
fn parse_tz(raw: Option<&str>) -> Option<i64> {
    let raw = raw.map(str::trim).filter(|v| !v.is_empty());
    let Some(raw) = raw else { return Some(DEFAULT_OFFSET) };
    match raw {
        "America/Sao_Paulo" => return Some(DEFAULT_OFFSET),
        "UTC" | "Etc/UTC" | "Z" => return Some(0),
        _ => {}
    }
    let sign = match raw.as_bytes().first()? {
        b'+' => 1,
        b'-' => -1,
        _ => return None,
    };
    let digits: String = raw[1..].chars().filter(|c| *c != ':').collect();
    if digits.len() != 4 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let (h, m): (i64, i64) = (digits[..2].parse().ok()?, digits[2..].parse().ok()?);
    (h <= 14 && m < 60).then_some(sign * (h * 3600 + m * 60))
}

/// Um lembrete mais a data de criação (só para desempate da ordem).
struct Row {
    r: Reminder,
    created: Option<i64>,
}

const COLUMNS: &str = "r.guid, r.list_guid, r.title, r.notes, r.due_at, r.completed_at, \
    r.priority, r.flagged, r.parent_guid, r.section_guid, r.all_day, \
    CASE WHEN json_valid(r.raw) THEN json_extract(r.raw, '$.fields.CreationDate.value') END";

/// O mapeamento linha → `Row` como macro: o tipo da linha é do `rusqlite`, que não é
/// dependência direta do bridge (e o `quince-core` não o reexporta).
macro_rules! row {
    () => {
        |row| {
            Ok(Row {
                r: Reminder {
                    guid: row.get(0)?,
                    list_guid: row.get(1)?,
                    title: row.get(2)?,
                    notes: row.get(3)?,
                    due_at: row.get(4)?,
                    completed_at: row.get(5)?,
                    priority: row.get(6)?,
                    flagged: row.get::<_, i64>(7)? != 0,
                    parent_guid: row.get(8)?,
                    section_guid: row.get(9)?,
                    all_day: row.get::<_, i64>(10)? != 0,
                    ..Reminder::default()
                },
                // Pode vir como inteiro ou real; só serve para ordenar.
                created: row.get::<_, Option<f64>>(11).ok().flatten().map(|v| v as i64),
            })
        }
    };
}

/// Lembretes das listas ativas, por SQL, sem o corte de 1000 do crate.
fn fetch(
    lib: &Library,
    completed: bool,
    list: Option<&str>,
    only: Option<&str>,
) -> Result<Vec<Row>, ApiError> {
    let sql = format!(
        "SELECT {COLUMNS} FROM reminders r JOIN reminder_lists l ON l.guid = r.list_guid
         WHERE l.enabled = 1 AND (r.completed_at IS NOT NULL) = ?1
           AND (?2 IS NULL OR r.list_guid = ?2) AND (?3 IS NULL OR r.guid = ?3)"
    );
    let mut stmt = lib.conn().prepare(&sql).map_err(internal)?;
    let rows = stmt
        .query_map((i64::from(completed), list, only), row!())
        .map_err(internal)?;
    rows.collect::<Result<Vec<_>, _>>().map_err(internal)
}

/// Vencimento crescente (sem data por último), depois criação, depois id (estável).
fn sort_open(rows: &mut [Row]) {
    rows.sort_by(|a, b| {
        a.r.due_at
            .is_none()
            .cmp(&b.r.due_at.is_none())
            .then(a.r.due_at.cmp(&b.r.due_at))
            .then(a.created.is_none().cmp(&b.created.is_none()))
            .then(a.created.cmp(&b.created))
            .then_with(|| a.r.guid.cmp(&b.r.guid))
    });
}

fn parents(lib: &Library) -> Result<HashSet<String>, ApiError> {
    let mut stmt = lib
        .conn()
        .prepare(
            "SELECT DISTINCT r.parent_guid FROM reminders r
             JOIN reminder_lists l ON l.guid = r.list_guid
             WHERE l.enabled = 1 AND r.parent_guid IS NOT NULL",
        )
        .map_err(internal)?;
    let rows = stmt.query_map([], |r| r.get::<_, String>(0)).map_err(internal)?;
    rows.collect::<Result<HashSet<_>, _>>().map_err(internal)
}

fn item(r: &Reminder, has_subtasks: bool) -> Value {
    json!({
        "id": r.guid,
        "title": r.title,
        "notes": r.notes,
        "due": r.due_at.map(iso),
        "allDay": r.all_day,
        "flagged": r.flagged,
        "priority": r.priority,
        "completed": r.completed_at.is_some(),
        "completedAt": r.completed_at.map(iso),
        "listId": r.list_guid,
        "sectionId": r.section_guid,
        "parentId": r.parent_guid,
        "hasSubtasks": has_subtasks,
    })
}

pub async fn lists(State(st): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let lib = open_reader(&st, &headers, REMINDERS).await?;
    let now = st.clock.now();
    blocking(move || {
        let mut counts: HashMap<String, i64> = HashMap::new();
        {
            let mut stmt = lib
                .conn()
                .prepare("SELECT list_guid, COUNT(*) FROM reminders WHERE completed_at IS NULL GROUP BY list_guid")
                .map_err(internal)?;
            let rows = stmt
                .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)))
                .map_err(internal)?;
            for r in rows {
                let (g, n) = r.map_err(internal)?;
                counts.insert(g, n);
            }
        }
        let mut out: Vec<Value> = Vec::new();
        let active: Vec<_> = lib.reminder_lists().map_err(internal)?.into_iter().filter(|l| l.enabled).collect();
        // O motor não guarda qual é a lista padrão da Apple: vale `SKYKEEP_DEFAULT_LIST` (id) se
        // existir entre as ativas; senão, a primeira lista ativa.
        let wanted = std::env::var("SKYKEEP_DEFAULT_LIST").ok();
        let default = wanted
            .as_deref()
            .and_then(|w| active.iter().find(|l| l.guid == w))
            .or_else(|| active.first())
            .map(|l| l.guid.clone());
        for l in active {
            let sections: Vec<Value> = lib
                .reminder_sections(&l.guid)
                .map_err(internal)?
                .iter()
                .map(|s| json!({ "id": s.guid, "name": s.title }))
                .collect();
            out.push(json!({
                "id": l.guid,
                "name": l.title,
                "color": l.colour,
                "count": counts.get(&l.guid).copied().unwrap_or(0),
                "isDefault": default.as_deref() == Some(l.guid.as_str()),
                "smart": false,
                "sections": sections,
            }));
        }
        // Listas inteligentes personalizadas; as nativas (today, flagged…) são as visões.
        let custom: Vec<_> = lib
            .reminder_smart_lists()
            .map_err(internal)?
            .into_iter()
            .filter(|s| s.kind == "custom")
            .collect();
        if !custom.is_empty() {
            let extras = lib.reminder_extras(now).map_err(internal)?;
            for s in custom {
                let count = extras.custom_counts.get(&s.guid).copied().unwrap_or(0);
                out.push(json!({
                    "id": s.guid,
                    "name": s.title.unwrap_or_default(),
                    "color": s.colour,
                    "count": count,
                    "isDefault": false,
                    "smart": true,
                    "sections": [],
                }));
            }
        }
        Ok(Json(Value::Array(out)))
    })
    .await
}

#[derive(Deserialize)]
pub struct ListQuery {
    list: Option<String>,
    view: Option<String>,
    q: Option<String>,
    limit: Option<i64>,
    cursor: Option<String>,
}

#[derive(Clone, Copy, PartialEq)]
enum View {
    Today,
    Scheduled,
    Flagged,
    All,
    Completed,
}

fn parse_view(raw: Option<&str>) -> Result<View, ApiError> {
    match raw.filter(|v| !v.is_empty()) {
        None | Some("all") => Ok(View::All),
        Some("today") => Ok(View::Today),
        Some("scheduled") => Ok(View::Scheduled),
        Some("flagged") => Ok(View::Flagged),
        Some("completed") => Ok(View::Completed),
        Some(_) => Err(err(StatusCode::BAD_REQUEST, "bad_query")),
    }
}

fn in_view(r: &Reminder, view: View, (end_timed, end_all_day): (i64, i64)) -> bool {
    match view {
        View::All | View::Completed => true,
        View::Scheduled => r.due_at.is_some(),
        View::Flagged => r.flagged,
        // Vencidos contam como hoje, como no app da Apple.
        View::Today => r
            .due_at
            .is_some_and(|d| d < if r.all_day { end_all_day } else { end_timed }),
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
    let view = parse_view(query.view.as_deref())?;
    let text = query.q.as_deref().map(str::trim).filter(|q| !q.is_empty()).map(str::to_string);
    if text.as_ref().is_some_and(|q| q.chars().count() > MAX_QUERY_CHARS) {
        return Err(err(StatusCode::BAD_REQUEST, "bad_query"));
    }
    let list = query.list.filter(|l| !l.is_empty());
    let lib = open_reader(&st, &headers, REMINDERS).await?;
    let now = st.clock.now();
    let bounds = st.clock.day_bounds(now);
    blocking(move || {
        let is_smart = match &list {
            Some(g) => lib
                .reminder_smart_lists()
                .map_err(internal)?
                .iter()
                .any(|s| s.kind == "custom" && &s.guid == g),
            None => false,
        };
        let mut rows: Vec<Row> = if is_smart {
            // Lista inteligente: só pendentes, decididos pelo filtro do crate (até 1000).
            if view == View::Completed {
                Vec::new()
            } else {
                let guid = list.as_deref().unwrap_or_default();
                lib.reminders_in_smart_list(guid, now)
                    .map_err(internal)?
                    .reminders
                    .into_iter()
                    .map(|r| Row { r, created: None })
                    .collect()
            }
        } else {
            fetch(&lib, view == View::Completed, list.as_deref(), None)?
        };
        rows.retain(|x| in_view(&x.r, view, bounds));
        if let Some(q) = &text {
            // Sem nenhuma palavra (só pontuação solta), nada casa, como `search_reminders`.
            let words = fold::words(q);
            rows.retain(|x| {
                !words.is_empty()
                    && fold::holds_all(
                        &fold::fold(&format!("{}\n{}", x.r.title, x.r.notes.as_deref().unwrap_or(""))),
                        &words,
                    )
            });
        }
        if view == View::Completed {
            rows.sort_by(|a, b| {
                b.r.completed_at.cmp(&a.r.completed_at).then_with(|| a.r.guid.cmp(&b.r.guid))
            });
        } else {
            sort_open(&mut rows);
        }
        let total = rows.len();
        let page: Vec<&Row> = rows.iter().skip(offset).take(limit).collect();
        let next = (offset + page.len() < total).then(|| format!("{CURSOR_PREFIX}{}", offset + page.len()));
        let with_children = parents(&lib)?;
        let items: Vec<Value> =
            page.iter().map(|x| item(&x.r, with_children.contains(&x.r.guid))).collect();
        Ok(Json(json!({ "items": items, "nextCursor": next })))
    })
    .await
}

pub async fn show(
    State(st): State<AppState>,
    headers: HeaderMap,
    UrlPath(id): UrlPath<String>,
) -> Result<Json<Value>, ApiError> {
    let lib = open_reader(&st, &headers, REMINDERS).await?;
    blocking(move || {
        let mut found = fetch(&lib, false, None, Some(&id))?;
        if found.is_empty() {
            found = fetch(&lib, true, None, Some(&id))?;
        }
        let one = found.into_iter().next().ok_or_else(|| err(StatusCode::NOT_FOUND, "not_found"))?;
        let mut subs: Vec<Row> = lib
            .subtasks_of(&id)
            .map_err(internal)?
            .into_iter()
            .map(|r| Row { r, created: None })
            .collect();
        // Subtarefas de lista desativada somem junto com ela, como nas listagens.
        let enabled: HashSet<String> = lib
            .reminder_lists()
            .map_err(internal)?
            .into_iter()
            .filter(|l| l.enabled)
            .map(|l| l.guid)
            .collect();
        subs.retain(|s| enabled.contains(&s.r.list_guid));
        // Pendentes primeiro (por data), concluídas depois.
        let (mut open, mut done): (Vec<Row>, Vec<Row>) =
            subs.into_iter().partition(|s| s.r.completed_at.is_none());
        sort_open(&mut open);
        done.sort_by(|a, b| a.r.completed_at.cmp(&b.r.completed_at).then_with(|| a.r.guid.cmp(&b.r.guid)));
        open.extend(done);
        let with_children = parents(&lib)?;
        let mut v = item(&one.r, !open.is_empty());
        v["subtasks"] = Value::Array(
            open.iter().map(|s| item(&s.r, with_children.contains(&s.r.guid))).collect(),
        );
        Ok(Json(v))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::{router_with_clock, Engine};
    use crate::sync::SyncBook;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use axum::Router;
    use quince_core::reminders::{
        ReminderDetailsPass, ReminderList, ReminderSection, ReminderSmartList,
    };
    use std::path::PathBuf;
    use std::sync::Arc;
    use tokio::sync::Mutex;
    use tower::ServiceExt;

    const TOKEN: &str = "t0123456789abcdef0123456789abcdef";
    /// 2023-11-14T22:13:20Z = 19:13:20 em São Paulo. Fim do dia local = 2023-11-15T03:00:00Z.
    const NOW: i64 = 1_700_000_000;
    const DAY: i64 = 86_400;

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bridge-rem-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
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

    fn created(mut r: Reminder, at: i64) -> Reminder {
        r.raw = Some(format!(r#"{{"fields":{{"CreationDate":{{"value":{at}}}}}}}"#));
        r
    }

    /// Dia local 2023-11-14 (UTC-3): fim às 2023-11-15T03:00:00Z = 1_700_017_200.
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
            let list = |g: &str, t: &str, o: i64, enabled: bool| ReminderList {
                guid: g.into(),
                title: t.into(),
                colour: Some("#cc73e1".into()),
                sort_order: o,
                enabled,
                ..ReminderList::default()
            };
            lib.put_reminder_lists(&[
                list("L-casa", "Casa", 1, true),
                list("L-trab", "Trabalho", 2, true),
                list("L-off", "Desativada", 3, false),
            ])
            .unwrap();
            lib.put_reminder_sections(
                &[ReminderSection {
                    guid: "S1".into(),
                    list_guid: "L-casa".into(),
                    title: "Cozinha".into(),
                    created_at: Some(1),
                }],
                &[],
            )
            .unwrap();
            let end = 1_700_017_200;
            let mut all_day_today = rem("r-allday-hoje", "L-casa", "Dia inteiro hoje", Some(1_699_920_000));
            all_day_today.all_day = true; // 2023-11-14T00:00Z: a data de hoje
            let mut all_day_tomorrow =
                rem("r-allday-amanha", "L-casa", "Dia inteiro amanhã", Some(1_699_920_000 + DAY));
            all_day_tomorrow.all_day = true;
            let mut flagged = rem("r-flag", "L-trab", "Importante sem data", None);
            flagged.flagged = true;
            let mut sub = rem("r-sub", "L-casa", "Comprar café", Some(end + DAY));
            sub.parent_guid = Some("r-pai".into());
            let mut done = rem("r-done", "L-casa", "Já feito café", Some(NOW - DAY));
            done.completed_at = Some(NOW - 100);
            let mut done2 = rem("r-done2", "L-trab", "Feito antes", None);
            done2.completed_at = Some(NOW - 5000);
            let mut sectioned = rem("r-sec", "L-casa", "Lavar louça", Some(end - 100));
            sectioned.section_guid = Some("S1".into());
            sectioned.notes = Some("com detergente".into());
            lib.put_reminders(&[
                created(rem("r-overdue", "L-casa", "Atrasado", Some(NOW - 3 * DAY)), 10),
                created(rem("r-now", "L-casa", "Agora há pouco", Some(NOW - 60)), 20),
                // Mesmo vencimento de r-now, criado antes: desempate pela criação.
                created(rem("r-now-old", "L-trab", "Mesmo horário", Some(NOW - 60)), 5),
                rem("r-tonight", "L-trab", "Hoje à noite", Some(end - 1)),
                rem("r-midnight", "L-trab", "Amanhã 00:00 local", Some(end)),
                rem("r-future", "L-casa", "Semana que vem", Some(NOW + 7 * DAY)),
                created(rem("r-nodate-a", "L-casa", "Sem data A", None), 1),
                created(rem("r-nodate-b", "L-casa", "Sem data B", None), 2),
                all_day_today,
                all_day_tomorrow,
                flagged,
                rem("r-pai", "L-casa", "Mercado", Some(end + 2 * DAY)),
                sub,
                done,
                done2,
                sectioned,
                rem("r-hidden", "L-off", "Em lista desativada", Some(NOW - DAY)),
            ])
            .unwrap();
            // `put_reminders` não grava a seção: ela vem do arquivo de membros da lista.
            lib.set_reminder_sections("L-casa", &[("r-sec".to_string(), "S1".to_string())]).unwrap();
            lib.put_reminder_details(&ReminderDetailsPass {
                whole: true,
                smart_lists: vec![
                    ReminderSmartList {
                        guid: "SM-today".into(),
                        kind: "today".into(),
                        ..ReminderSmartList::default()
                    },
                    ReminderSmartList {
                        guid: "SM-flag".into(),
                        kind: "custom".into(),
                        title: Some("Só marcados".into()),
                        colour: Some("#112233".into()),
                        filter: Some(r#"{"flagged":true}"#.into()),
                        ..ReminderSmartList::default()
                    },
                ],
                ..ReminderDetailsPass::default()
            })
            .unwrap();
            lib.set_state(&crate::sync::synced_key("reminders"), "2023-11-14T22:13:20Z").unwrap();
        }
        let engine = Arc::new(Mutex::new(engine));
        let book = Arc::new(SyncBook::open(&dir, 900));
        (router_with_clock(engine, book, TOKEN.into(), Clock::fixed(NOW, -3 * 3600)), dir)
    }

    async fn call(app: &Router, method: &str, uri: &str, company: &str, body: Option<&str>) -> (StatusCode, Value) {
        let mut b = HttpRequest::builder()
            .method(method)
            .uri(uri)
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company);
        if body.is_some() {
            b = b.header("content-type", "application/json");
        }
        let req = b.body(Body::from(body.unwrap_or("").to_string())).unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        let status = res.status();
        let bytes = axum::body::to_bytes(res.into_body(), 1 << 20).await.unwrap();
        (status, serde_json::from_slice(&bytes).unwrap_or(Value::Null))
    }

    async fn get(app: &Router, uri: &str, company: &str) -> (StatusCode, Value) {
        call(app, "GET", uri, company, None).await
    }

    fn ids(v: &Value) -> Vec<String> {
        v["items"].as_array().unwrap().iter().map(|i| i["id"].as_str().unwrap().to_string()).collect()
    }

    #[test]
    fn the_end_of_the_day_matches_the_constants() {
        let c = Clock::fixed(NOW, -3 * 3600);
        // 19:13 de 14/11 em UTC-3: o dia local acaba às 03:00Z de 15/11; o "dia inteiro" é
        // comparado com a meia-noite UTC de 15/11.
        assert_eq!(c.day_bounds(NOW), (1_700_017_200, 1_700_006_400));
        // Um minuto antes e um depois da virada local.
        assert_eq!(c.day_bounds(1_700_017_199).0, 1_700_017_200);
        assert_eq!(c.day_bounds(1_700_017_200).0, 1_700_017_200 + DAY);
    }

    #[test]
    fn skykeep_tz_becomes_a_posix_string_that_needs_no_tzdata() {
        assert_eq!(posix_tz(-3 * 3600), "<-03>3");
        assert_eq!(posix_tz(0), "UTC0");
        assert_eq!(posix_tz(19_800), "<+0530>-5:30");
        assert_eq!(posix_tz(2 * 3600), "<+02>-2");
        assert_eq!(posix_tz(-(9 * 3600 + 1800)), "<-0930>9:30");
        for off in [-10_800, 0, 19_800, 7200, -34_200] {
            let z = jiff::tz::TimeZone::posix(&posix_tz(off)).unwrap();
            let t = jiff::Timestamp::from_second(NOW).unwrap();
            assert_eq!(z.to_offset(t).seconds(), off as i32, "{off}");
        }
        // Lembrete flutuante às 09:00 locais de 15/11 em São Paulo = 12:00Z.
        let z = jiff::tz::TimeZone::posix("<-03>3").unwrap();
        let civil = jiff::civil::date(2023, 11, 15).at(9, 0, 0, 0);
        assert_eq!(z.to_zoned(civil).unwrap().timestamp().as_second(), 1_700_049_600);
    }

    #[test]
    fn timezone_parsing() {
        assert_eq!(parse_tz(None), Some(-10_800));
        assert_eq!(parse_tz(Some("America/Sao_Paulo")), Some(-10_800));
        assert_eq!(parse_tz(Some("UTC")), Some(0));
        assert_eq!(parse_tz(Some("-03:00")), Some(-10_800));
        assert_eq!(parse_tz(Some("+0530")), Some(19_800));
        assert_eq!(parse_tz(Some("+15:00")), None);
        assert_eq!(parse_tz(Some("Europe/Paris")), None);
        assert_eq!(parse_tz(Some("-3")), None);
    }

    #[tokio::test]
    async fn lists_have_counts_sections_and_custom_smart_lists() {
        let (app, _) = seeded("lists", true);
        let (st, v) = get(&app, "/reminders/lists", "1").await;
        assert_eq!(st, StatusCode::OK);
        let l = v.as_array().unwrap();
        // A lista desativada e a smart list nativa (today) não aparecem.
        assert_eq!(l.len(), 3, "{v}");
        assert_eq!(l[0]["id"], "L-casa");
        assert_eq!(l[0]["name"], "Casa");
        assert_eq!(l[0]["color"], "#cc73e1");
        assert_eq!(l[0]["smart"], false);
        // Pendentes da Casa: overdue, now, future, nodate-a/b, allday x2, pai, sub, sec.
        assert_eq!(l[0]["count"], 10);
        assert_eq!(l[0]["sections"][0]["name"], "Cozinha");
        assert_eq!(l[1]["id"], "L-trab");
        assert_eq!(l[1]["count"], 4);
        assert_eq!(l[2]["id"], "SM-flag");
        assert_eq!(l[2]["smart"], true);
        assert_eq!(l[2]["name"], "Só marcados");
        assert_eq!(l[2]["count"], 1);
    }

    #[tokio::test]
    async fn today_is_overdue_plus_the_rest_of_the_local_day() {
        let (app, _) = seeded("today", true);
        let (st, v) = get(&app, "/reminders?view=today", "1").await;
        assert_eq!(st, StatusCode::OK);
        // Ordem por vencimento; r-now-old vem antes de r-now (criado antes); o de dia inteiro
        // de hoje (00:00Z de 14/11) entra; o de amanhã e o das 00:00 locais de amanhã não.
        assert_eq!(
            ids(&v),
            ["r-overdue", "r-allday-hoje", "r-now-old", "r-now", "r-sec", "r-tonight"]
        );
        // A lista desativada nunca aparece; a concluída também não.
        assert!(!ids(&v).contains(&"r-hidden".to_string()));
        // O mesmo relógio, outro fuso: em UTC o dia acaba antes e r-tonight sai.
        let (app_utc, _) = {
            let (_, dir) = seeded("today-utc", true);
            let engine = Arc::new(Mutex::new(Engine::open(&dir, None).unwrap()));
            let book = Arc::new(SyncBook::open(&dir, 900));
            (router_with_clock(engine, book, TOKEN.into(), Clock::fixed(NOW, 0)), dir)
        };
        let (_, utc) = get(&app_utc, "/reminders?view=today", "1").await;
        assert_eq!(ids(&utc), ["r-overdue", "r-allday-hoje", "r-now-old", "r-now"]);
    }

    #[tokio::test]
    async fn scheduled_flagged_all_and_completed_views() {
        let (app, _) = seeded("views", true);
        let (_, sched) = get(&app, "/reminders?view=scheduled", "1").await;
        let s = ids(&sched);
        assert_eq!(s.len(), 11);
        assert_eq!(s[0], "r-overdue");
        assert_eq!(s.last().unwrap(), "r-future");
        assert!(!s.contains(&"r-nodate-a".to_string()) && !s.contains(&"r-done".to_string()));
        let (_, flagged) = get(&app, "/reminders?view=flagged", "1").await;
        assert_eq!(ids(&flagged), ["r-flag"]);
        let (_, all) = get(&app, "/reminders", "1").await;
        let a = ids(&all);
        assert_eq!(a.len(), 14);
        // Sem data por último, por criação (A antes de B; o sem criação depois).
        assert_eq!(&a[a.len() - 3..], ["r-nodate-a", "r-nodate-b", "r-flag"]);
        let (_, same) = get(&app, "/reminders?view=all", "1").await;
        assert_eq!(ids(&same), a);
        let (_, done) = get(&app, "/reminders?view=completed", "1").await;
        assert_eq!(ids(&done), ["r-done", "r-done2"]);
        assert_eq!(done["items"][0]["completed"], true);
        assert_eq!(done["items"][0]["completedAt"], "2023-11-14T22:11:40Z");
        let (_, list) = get(&app, "/reminders?list=L-trab&view=completed", "1").await;
        assert_eq!(ids(&list), ["r-done2"]);
        assert_eq!(get(&app, "/reminders?view=lixo", "1").await.0, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn items_carry_the_documented_fields() {
        let (app, _) = seeded("fields", true);
        let (_, v) = get(&app, "/reminders?list=L-casa&q=louca", "1").await;
        assert_eq!(ids(&v), ["r-sec"]);
        let i = &v["items"][0];
        assert_eq!(i["title"], "Lavar louça");
        assert_eq!(i["notes"], "com detergente");
        assert_eq!(i["due"], "2023-11-15T02:58:20Z");
        assert_eq!(i["allDay"], false);
        assert_eq!(i["flagged"], false);
        assert_eq!(i["priority"], 0);
        assert_eq!(i["completed"], false);
        assert!(i["completedAt"].is_null() && i["parentId"].is_null());
        assert_eq!(i["listId"], "L-casa");
        assert_eq!(i["sectionId"], "S1");
        assert_eq!(i["hasSubtasks"], false);
        let (_, all) = get(&app, "/reminders?list=L-casa", "1").await;
        let by_id = |id: &str| all["items"].as_array().unwrap().iter().find(|x| x["id"] == id).unwrap().clone();
        assert_eq!(by_id("r-pai")["hasSubtasks"], true);
        assert_eq!(by_id("r-sub")["parentId"], "r-pai");
        assert_eq!(by_id("r-allday-hoje")["allDay"], true);
        assert_eq!(by_id("r-allday-hoje")["due"], "2023-11-14T00:00:00Z");
    }

    #[tokio::test]
    async fn list_filter_and_custom_smart_list() {
        let (app, _) = seeded("listfilter", true);
        let (_, v) = get(&app, "/reminders?list=L-trab", "1").await;
        assert_eq!(ids(&v), ["r-now-old", "r-tonight", "r-midnight", "r-flag"]);
        let (_, none) = get(&app, "/reminders?list=L-off", "1").await;
        assert!(ids(&none).is_empty());
        let (_, smart) = get(&app, "/reminders?list=SM-flag", "1").await;
        assert_eq!(ids(&smart), ["r-flag"]);
        let (_, smart_done) = get(&app, "/reminders?list=SM-flag&view=completed", "1").await;
        assert!(ids(&smart_done).is_empty());
    }

    #[tokio::test]
    async fn search_ignores_case_and_accents_in_title_and_notes() {
        let (app, _) = seeded("search", true);
        let (_, v) = get(&app, "/reminders?q=CAFE", "1").await;
        assert_eq!(ids(&v), ["r-sub"]); // "Comprar café"; "Já feito café" está concluído
        let (_, v) = get(&app, "/reminders?q=cafe&view=completed", "1").await;
        assert_eq!(ids(&v), ["r-done"]);
        let (_, v) = get(&app, "/reminders?q=detergente", "1").await; // só nas notas
        assert_eq!(ids(&v), ["r-sec"]);
        let (_, v) = get(&app, "/reminders?q=sem%20data%20b", "1").await;
        assert_eq!(ids(&v), ["r-nodate-b"]);
        let (_, v) = get(&app, "/reminders?q=cafe&list=L-trab", "1").await;
        assert!(ids(&v).is_empty());
        let (_, v) = get(&app, "/reminders?q=%20%20", "1").await;
        assert_eq!(ids(&v).len(), 14);
    }

    #[tokio::test]
    async fn pagination_walks_every_reminder_once() {
        let (app, _) = seeded("pages", true);
        let (_, full) = get(&app, "/reminders", "1").await;
        let mut seen = Vec::new();
        let mut cursor = String::new();
        let mut pages = 0;
        loop {
            let uri = if cursor.is_empty() {
                "/reminders?limit=5".to_string()
            } else {
                format!("/reminders?limit=5&cursor={cursor}")
            };
            let (st, p) = get(&app, &uri, "1").await;
            assert_eq!(st, StatusCode::OK);
            seen.extend(ids(&p));
            pages += 1;
            match p["nextCursor"].as_str() {
                Some(c) => cursor = c.to_string(),
                None => break,
            }
        }
        assert_eq!(pages, 3);
        assert_eq!(seen, ids(&full));
        assert_eq!(get(&app, "/reminders?limit=9999", "1").await.0, StatusCode::OK);
        let (_, one) = get(&app, "/reminders?limit=0", "1").await;
        assert_eq!(ids(&one).len(), 1);
        assert_eq!(get(&app, "/reminders?cursor=lixo", "1").await.0, StatusCode::BAD_REQUEST);
        assert_eq!(get(&app, "/reminders?limit=abc", "1").await.0, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn show_returns_subtasks_and_404() {
        let (app, _) = seeded("show", true);
        let (st, v) = get(&app, "/reminders/r-pai", "1").await;
        assert_eq!(st, StatusCode::OK);
        assert_eq!(v["title"], "Mercado");
        assert_eq!(v["hasSubtasks"], true);
        let subs = v["subtasks"].as_array().unwrap();
        assert_eq!(subs.len(), 1);
        assert_eq!(subs[0]["id"], "r-sub");
        assert_eq!(subs[0]["parentId"], "r-pai");
        let (_, leaf) = get(&app, "/reminders/r-sub", "1").await;
        assert_eq!(leaf["subtasks"].as_array().unwrap().len(), 0);
        assert_eq!(leaf["hasSubtasks"], false);
        let (_, done) = get(&app, "/reminders/r-done", "1").await;
        assert_eq!(done["completed"], true);
        for id in ["nao-existe", "r-hidden"] {
            let (st, v) = get(&app, &format!("/reminders/{id}"), "1").await;
            assert_eq!(st, StatusCode::NOT_FOUND, "{id}");
            assert_eq!(v["error"], "not_found");
        }
    }

    #[tokio::test]
    async fn no_library_yet_is_not_synced_and_nothing_is_created() {
        let (app, dir) = seeded("notsynced", false);
        for uri in ["/reminders", "/reminders/lists", "/reminders/r1"] {
            let (st, v) = get(&app, uri, "1").await;
            assert_eq!(st, StatusCode::CONFLICT, "{uri}");
            assert_eq!(v["error"], "not_synced");
        }
        assert!(!dir.join("libraries").exists());
    }

    /// O marcador de Notas não vale para Lembretes (um marcador por serviço).
    #[tokio::test]
    async fn the_marker_is_per_service() {
        let (app, dir) = seeded("marker", true);
        let lib_dir = dir.join("libraries").join(quince_sync::queue::account_tag("42"));
        {
            let mut lib = Library::open(&lib_dir).unwrap();
            lib.set_state(&crate::sync::synced_key("notes"), "x").unwrap();
            lib.conn_mut()
                .execute("DELETE FROM app_state WHERE key = ?1", [crate::sync::synced_key("reminders")])
                .unwrap();
        }
        let (st, v) = get(&app, "/reminders", "1").await;
        assert_eq!(st, StatusCode::CONFLICT);
        assert_eq!(v["error"], "not_synced");
        assert_eq!(get(&app, "/notes", "1").await.0, StatusCode::OK);
    }

    #[tokio::test]
    async fn the_wrong_company_and_a_missing_token_get_the_usual_errors() {
        let (app, _) = seeded("tenancy", true);
        for uri in ["/reminders", "/reminders/lists", "/reminders/r-pai"] {
            let (st, v) = get(&app, uri, "2").await;
            assert_eq!(st, StatusCode::FORBIDDEN, "{uri}");
            assert_eq!(v["error"], "not_owner");
        }
        assert_eq!(get(&app, "/reminders", "1 OR 1").await.0, StatusCode::BAD_REQUEST);
        let req = HttpRequest::builder().uri("/reminders").header("x-company-id", "1").body(Body::empty()).unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn sync_status_lists_reminders_and_rejects_unknown_services() {
        // O 202 de `POST /sync {"service":"reminders"}` está em `sync::tests` (precisa da
        // sessão `alive` injetada no motor); aqui: serviço desconhecido e o status.
        let (app, _) = seeded("syncpost", true);
        let (st, v) = call(&app, "POST", "/sync", "1", Some(r#"{"service":"calendar"}"#)).await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
        assert_eq!(v["error"], "unknown_service");
        let (_, s) = get(&app, "/sync/status", "1").await;
        let svc = s["services"].as_array().unwrap();
        assert_eq!(svc.len(), 4);
        let r = svc.iter().find(|x| x["service"] == "reminders").unwrap();
        assert_eq!(r["counts"]["lists"], 2);
        assert_eq!(r["counts"]["reminders"], 14);
    }
}
