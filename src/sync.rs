//! Sincronização: o laço de passes (usado pela CLI `sync` e pelo serviço), o agendador do
//! `serve` e as rotas `/sync/status` e `POST /sync`.
//!
//! O agendador roda um serviço por vez, fora do mutex do `Engine`: ele pega o que o pass precisa
//! (cliente HTTP, parâmetros, endereço do CloudKit) com o mutex, solta, e só então vai à rede.
//! Só roda com a sessão `alive`; com login pela metade, sessão vencida, sem dona ou longe da
//! Apple, nem abre a sessão nem toca o `session.json` (D21: a senha nunca volta ao disco).
//! `POST /sync` não roda o pass: ele só marca o serviço como devido e acorda o agendador, que
//! é o único executor de passes. Única outra gravação: a busca de pasta do Drive sob demanda
//! (`drive_api`), que abre uma conexão própria; as duas se serializam pelo `busy_timeout` do
//! SQLite (a do Drive ainda pela trava de logout, ver `drive_api`).

use crate::server::{
    allowed, bad_body, company, detached, internal, now, write_private, ApiError, AppState, Engine,
};
use anyhow::Result;
use axum::extract::rejection::JsonRejection;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::Json;
use quince_core::Library;
use quince_sync::library_lock::LibraryLock;
use quince_sync::pass::{self, Ctx, Outcome, Report};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};

/// O Drive (B5): o agendador só traz a RAIZ; as pastas vêm sob demanda (`drive_api`). O crate
/// não tem pass `drive` (`pass::run` o dá como indisponível): ver [`drive_pass`].
pub const DRIVE: &str = "drive";
/// Serviços que o agendador roda. Notas (B2), Lembretes (B3), Drive (B5, só a raiz) e Fotos
/// (B4, só metadados: o pass guarda as descrições e nunca baixa imagem). Fotos por último: o
/// primeiro pass de uma biblioteca grande é o mais longo e não atrasa os outros.
pub const SERVICES: &[&str] = &[pass::NOTES, pass::REMINDERS, DRIVE, pass::PHOTOS];
const DEFAULT_INTERVAL: i64 = 15 * 60;
const MIN_INTERVAL: i64 = 5 * 60;
const MAX_BACKOFF: i64 = 6 * 60 * 60;
/// Dois `POST /sync` do mesmo serviço precisam de pelo menos isso entre si. 25 s: a tela do
/// iCloud aberta no cliente pede um pass a cada 30 s (com folga para o atraso da rede); fora
/// dela vale o intervalo do agendador (15 min).
const REQUEST_GAP: i64 = 25;
/// Sem conexão (ou longe dela), o agendador olha de novo só depois disso.
const RECHECK: i64 = 60;
/// Folga entre o início do processo e o primeiro pass.
const BOOT_DELAY: i64 = 10;
/// Um pass que pede "mais" é repetido até aqui (mesmo teto da CLI).
const MAX_ROUNDS: u32 = 400;
/// Teto para esvaziar a fila de envio de Lembretes de uma vez (B3b): passou disso, o que sobrou
/// espera o próximo pass ou a próxima escrita.
const DRAIN_DEADLINE: Duration = Duration::from_secs(120);
/// Quantos envios recusados o `/sync/status` lista (os mais antigos; o resto só conta).
const OUTBOX_LISTED: usize = 20;

/// `SKYKEEP_SYNC_INTERVAL` em segundos: padrão 900, mínimo 300.
pub fn interval_secs() -> i64 {
    clamp_interval(std::env::var("SKYKEEP_SYNC_INTERVAL").ok().as_deref())
}

fn clamp_interval(raw: Option<&str>) -> i64 {
    raw.and_then(|v| v.trim().parse::<i64>().ok())
        .unwrap_or(DEFAULT_INTERVAL)
        .max(MIN_INTERVAL)
}

/// Segundos Unix → ISO-8601 UTC (`2000-02-29T00:00:00Z`), sem dependência de calendário.
pub fn iso(secs: i64) -> String {
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

// ---- laço de passes (CLI e serviço) -------------------------------------------------------

/// A biblioteca da conta, uma por conta como no app do celular, marcada com ela.
pub fn open_library(state_dir: &Path, account: &str) -> Result<(LibraryLock, PathBuf)> {
    let libraries = state_dir.join("libraries");
    let lib_dir = libraries.join(account);
    std::fs::create_dir_all(&libraries)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&libraries, std::fs::Permissions::from_mode(0o700))?;
    }
    let mut library = Library::open(&lib_dir)?;
    if library.state(quince_sync::queue::ACCOUNT_KEY)?.is_none() {
        library.set_state(quince_sync::queue::ACCOUNT_KEY, account)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&lib_dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok((LibraryLock::new(library, Some(lib_dir.clone())), lib_dir))
}

/// Chave (no `app_state` da biblioteca) gravada ao fim do primeiro pass `Ok` do serviço: sem
/// ela, a biblioteca ainda está pela metade e as rotas de leitura dizem `not_synced`.
pub fn synced_key(service: &str) -> String {
    format!("skykeep-bridge.synced.{service}")
}

/// Um serviço até o fim: repete enquanto o pass diz que há mais (e deu certo). Devolve o último
/// relatório e quantas rodadas foram.
pub async fn run_rounds(
    service: &'static str,
    ctx: &Ctx<'_>,
    data: &LibraryLock,
    keep_going: impl Fn() -> bool,
) -> (Report, u32, Duration) {
    let lock = Mutex::new(());
    let t = Instant::now();
    let mut rounds = 0;
    loop {
        rounds += 1;
        let r = pass::run(service, ctx, data, &lock).await;
        if r.outcome != Outcome::Ok || !r.more || rounds >= MAX_ROUNDS || !keep_going() {
            return (r, rounds, t.elapsed());
        }
    }
}

/// O que o agendador leva para fora do mutex do `Engine`.
pub struct SyncInputs {
    /// Endereço do `drivews` (Drive), se a Apple o oferece à conta.
    pub drivews: Option<String>,
    pub state_dir: PathBuf,
    pub account: String,
    pub ctx: Ctx<'static>,
}

// ---- estado por serviço -------------------------------------------------------------------

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
struct Entry {
    service: String,
    last_ok_at: Option<i64>,
    last_error_at: Option<i64>,
    /// Código curto (`failed`, `paused`…): nunca a frase da Apple nem dado pessoal.
    last_error: Option<String>,
    running: bool,
    next_at: i64,
    #[serde(skip)]
    failures: u32,
    #[serde(skip)]
    last_request_at: Option<i64>,
}

pub struct SyncBook {
    path: PathBuf,
    interval: i64,
    entries: std::sync::Mutex<BTreeMap<String, Entry>>,
    wake: Notify,
    /// Sobe quando a dona sai: o pass que começou numa época anterior para e não grava nada.
    epoch: std::sync::atomic::AtomicU64,
    /// B3b: uma escrita de Lembretes pediu para esvaziar a fila de envio. Só o agendador envia
    /// (um envio no meio de um pass desfaria o que o pass gravou), então o pedido vira esta
    /// marca e um aviso ao agendador, fora do `REQUEST_GAP`.
    flush: AtomicBool,
    /// Envios em curso (para o `invalidate` esperá-los como espera um pass).
    draining: AtomicUsize,
}

/// Marca "enviando" enquanto vive; solta mesmo se o envio entrar em pânico.
struct DrainGuard<'a>(&'a SyncBook);

impl Drop for DrainGuard<'_> {
    fn drop(&mut self) {
        self.0.draining.fetch_sub(1, Ordering::AcqRel);
    }
}

pub enum RequestError {
    RateLimited,
}

impl SyncBook {
    /// Lê `sync-state.json` (se houver) e começa cada serviço devido logo após a subida.
    pub fn open(dir: &Path, interval: i64) -> Self {
        let path = dir.join("sync-state.json");
        let saved: Vec<Entry> = std::fs::read_to_string(&path)
            .ok()
            .and_then(|raw| serde_json::from_str(&raw).ok())
            .unwrap_or_default();
        let first = now() + BOOT_DELAY;
        let mut map = BTreeMap::new();
        for service in SERVICES {
            let mut e = saved
                .iter()
                .find(|e| e.service == *service)
                .cloned()
                .unwrap_or_default();
            e.service = (*service).to_string();
            // Um processo que caiu no meio do pass não deixa "rodando" para trás.
            e.running = false;
            e.next_at = first;
            map.insert((*service).to_string(), e);
        }
        Self {
            path,
            interval,
            entries: std::sync::Mutex::new(map),
            wake: Notify::new(),
            epoch: std::sync::atomic::AtomicU64::new(0),
            flush: AtomicBool::new(false),
            draining: AtomicUsize::new(0),
        }
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, BTreeMap<String, Entry>> {
        self.entries.lock().unwrap_or_else(|p| p.into_inner())
    }

    fn persist(&self) {
        let list: Vec<Entry> = self.guard().values().cloned().collect();
        if let Ok(bytes) = serde_json::to_vec(&list) {
            // Falha ao gravar o estado não derruba o sync; o da memória segue valendo.
            let _ = write_private(&self.path, &bytes);
        }
    }

    pub fn known(service: &str) -> Option<&'static str> {
        SERVICES.iter().copied().find(|s| *s == service)
    }

    /// Serviços devidos agora e parados.
    fn due(&self, at: i64) -> Vec<&'static str> {
        let g = self.guard();
        SERVICES
            .iter()
            .copied()
            .filter(|s| g.get(*s).is_some_and(|e| !e.running && e.next_at <= at))
            .collect()
    }

    /// Sem conexão: tenta de novo daqui a pouco, sem tocar em mais nada.
    fn defer(&self, services: &[&'static str], until: i64) {
        let mut g = self.guard();
        for s in services {
            if let Some(e) = g.get_mut(*s) {
                e.next_at = until;
            }
        }
    }

    pub fn epoch(&self) -> u64 {
        self.epoch.load(std::sync::atomic::Ordering::Acquire)
    }

    /// A dona saiu (ou trocou): para o pass em curso, espera-o terminar (até `wait`) e zera o
    /// estado de todos os serviços, inclusive `nextAt` e recuo, para o `/sync/status` não
    /// mostrar a dona anterior e o próximo login sincronizar já.
    pub async fn invalidate(&self, wait: Duration) {
        self.epoch.fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        self.flush.store(false, Ordering::Release);
        let deadline = Instant::now() + wait;
        while (self.guard().values().any(|e| e.running) || self.draining.load(Ordering::Acquire) > 0)
            && Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        let at = now();
        {
            let mut g = self.guard();
            for (name, e) in g.iter_mut() {
                *e = Entry { service: name.clone(), next_at: at, ..Entry::default() };
            }
        }
        self.persist();
    }

    /// Um pass que morreu (panic) não prende `running`.
    fn abort_running(&self, epoch: u64, at: i64) {
        let running: Vec<String> = self
            .guard()
            .iter()
            .filter(|(_, e)| e.running)
            .map(|(n, _)| n.clone())
            .collect();
        for n in running {
            self.finish(&n, Outcome::Failed, at, epoch);
        }
    }

    pub(crate) fn begin(&self, service: &str) {
        if let Some(e) = self.guard().get_mut(service) {
            e.running = true;
        }
        self.persist();
    }

    /// Fecha o pass. Só `Failed` conta para o recuo exponencial (até 6 h); pausa da ADP,
    /// "preparando" e "não oferecido" seguem o intervalo normal.
    pub(crate) fn finish(&self, service: &str, outcome: Outcome, at: i64, epoch: u64) {
        // Passou uma troca de dona: `running` cai, mas nada deste pass vale para a nova.
        let stale = epoch != self.epoch();
        {
            let mut g = self.guard();
            if let Some(e) = g.get_mut(service) {
                e.running = false;
                if !stale {
                    let code = match outcome {
                    Outcome::Ok => None,
                    Outcome::Failed => Some("failed"),
                    Outcome::Paused => Some("paused"),
                    Outcome::Preparing => Some("preparing"),
                    Outcome::Unavailable => Some("unavailable"),
                };
                match code {
                    None => {
                        e.last_ok_at = Some(at);
                        e.last_error = None;
                        e.failures = 0;
                    }
                    Some(c) => {
                        e.last_error_at = Some(at);
                        e.last_error = Some(c.to_string());
                        e.failures = if outcome == Outcome::Failed { e.failures + 1 } else { 0 };
                    }
                }
                e.next_at = at + backoff(self.interval, e.failures);
                }
            }
        }
        self.persist();
    }

    /// `POST /sync`: marca como devido e acorda o agendador.
    pub fn request(&self, service: &str, at: i64) -> Result<(), RequestError> {
        {
            let mut g = self.guard();
            let e = g.get_mut(service).ok_or(RequestError::RateLimited)?;
            if e.last_request_at.is_some_and(|t| at - t < REQUEST_GAP) {
                return Err(RequestError::RateLimited);
            }
            e.last_request_at = Some(at);
            // Em recuo (falhas seguidas) o pedido manual não fura a espera: aceito (202), mas
            // o pass só roda quando o recuo acabar.
            if e.failures == 0 {
                e.next_at = e.next_at.min(at);
            }
        }
        self.wake.notify_one();
        Ok(())
    }

    fn snapshot(&self) -> Vec<Entry> {
        self.guard().values().cloned().collect()
    }

    /// B3b: pede ao agendador que esvazie a fila de envio de Lembretes agora. Sem rede aqui.
    pub(crate) fn request_flush(&self) {
        self.flush.store(true, Ordering::Release);
        self.wake.notify_one();
    }

    /// Há um envio de Lembretes em curso (o índice não afirma "completo" nesse meio).
    pub(crate) fn is_draining(&self) -> bool {
        self.draining.load(Ordering::Acquire) > 0
    }

    fn take_flush(&self) -> bool {
        self.flush.swap(false, Ordering::AcqRel)
    }

    fn drain_guard(&self) -> DrainGuard<'_> {
        self.draining.fetch_add(1, Ordering::AcqRel);
        DrainGuard(self)
    }

    /// Torna o serviço devido já (sem furar um recuo por falhas).
    pub(crate) fn soon(&self, service: &str, at: i64) {
        if let Some(e) = self.guard().get_mut(service) {
            if e.failures == 0 {
                e.next_at = e.next_at.min(at);
            }
        }
    }

    /// O que o índice de Lembretes precisa saber do último pass: (instante do último pass `Ok`,
    /// rodando agora, último erro). Quem não tem `Ok` ou tem erro não pode afirmar "completo".
    pub(crate) fn reminders_state(&self) -> (Option<i64>, bool, Option<String>) {
        self.guard()
            .get(pass::REMINDERS)
            .map(|e| (e.last_ok_at, e.running, e.last_error.clone()))
            .unwrap_or((None, false, None))
    }
}

/// Intervalo normal sem falhas; com `n` falhas seguidas, dobra a cada uma, até 6 h.
fn backoff(interval: i64, failures: u32) -> i64 {
    if failures == 0 {
        return interval;
    }
    interval
        .saturating_mul(1i64 << failures.min(20))
        .min(MAX_BACKOFF)
}

// ---- agendador ----------------------------------------------------------------------------

/// Um passo: roda o que está devido, se a sessão estiver conectada. Devolve quantos serviços
/// rodaram. É a função que os testes chamam no lugar de esperar o relógio.
pub async fn tick(engine: &Arc<Mutex<Engine>>, book: &SyncBook, at: i64) -> usize {
    let epoch = book.epoch();
    let due = book.due(at);
    let flush = book.take_flush();
    if due.is_empty() && !flush {
        return 0;
    }
    // Com o mutex só o tempo de copiar o que o pass precisa (e, se a conferência estiver
    // velha, de refazê-la, como o `/status`). A rede do pass vem depois, sem ele.
    let inputs = engine.lock().await.sync_inputs().await;
    let Some(inputs) = inputs else {
        // Sem conexão o envio não acontece; o que está na fila sai no primeiro pass depois dela.
        if epoch == book.epoch() {
            book.defer(&due, at + RECHECK);
        }
        return 0;
    };
    let mut ran = 0;
    let mut drained = false;
    let mut sent = false;
    for service in due {
        if epoch != book.epoch() {
            break;
        }
        book.begin(service);
        let outcome = match open_library(&inputs.state_dir, &inputs.account) {
            Ok((data, _)) => {
                let r = if service == DRIVE {
                    drive_pass(&inputs, &data).await
                } else {
                    run_rounds(service, &inputs.ctx, &data, || epoch == book.epoch()).await.0
                };
                let outcome = if r.outcome == Outcome::Ok && epoch == book.epoch() {
                    // Primeiro pass bom: a leitura deixa de dizer `not_synced`.
                    let mut l = data.lock().await;
                    if l.set_state(&synced_key(service), &iso(now())).is_err() {
                        Outcome::Failed
                    } else {
                        Outcome::Ok
                    }
                } else {
                    r.outcome
                };
                // B3b: depois de um pass bom de Lembretes, o que as escritas deixaram na fila vai
                // à Apple (o serviço segue "rodando" até acabar: o índice não afirma completo).
                if service == pass::REMINDERS && outcome == Outcome::Ok && epoch == book.epoch() {
                    sent |= drain_reminders(&inputs, &data, book, epoch).await;
                    drained = true;
                }
                outcome
            }
            Err(_) => Outcome::Failed,
        };
        book.finish(service, outcome, now(), epoch);
        ran += 1;
    }
    // Escrita recente sem pass de Lembretes neste passo: só o envio.
    if flush && !drained && epoch == book.epoch() {
        let lib = inputs.state_dir.join("libraries").join(&inputs.account).join("library.db");
        if lib.is_file() {
            if let Ok((data, _)) = open_library(&inputs.state_dir, &inputs.account) {
                sent |= drain_reminders(&inputs, &data, book, epoch).await;
            }
        }
    }
    if sent && epoch == book.epoch() {
        // A Apple tem a mudança: o próximo pass traz a versão dela de volta.
        book.soon(pass::REMINDERS, now());
    }
    ran
}

/// Esvazia a fila de envio de Lembretes com a sessão da dona. Só o agendador chama (nunca um
/// pedido HTTP): um envio no meio de um pass desfaria o que o pass gravou. Devolve se algo foi
/// enviado. Sem CloudKit ou com a Proteção Avançada em espera, não toca na fila.
async fn drain_reminders(inputs: &SyncInputs, data: &LibraryLock, book: &SyncBook, epoch: u64) -> bool {
    let Some(root) = inputs.ctx.cloudkit.clone() else { return false };
    if inputs.ctx.waits(pass::REMINDERS) {
        return false;
    }
    let _busy = book.drain_guard();
    let send = |p: quince_core::outbox::Pending| {
        let live = epoch == book.epoch();
        let (http, params, root) = (inputs.ctx.http.clone(), inputs.ctx.params.clone(), root.clone());
        async move {
            // Logout no meio: nada mais sai (e a mudança fica na fila, sem recusa).
            if !live {
                return Err(quince_icloud::Error::Busy(None));
            }
            quince_sync::reminders::send(data, &http, &root, params, p).await
        }
    };
    match tokio::time::timeout(DRAIN_DEADLINE, drain_with(data, &inputs.account, send)).await {
        Ok(report) => report.sent,
        Err(_) => false,
    }
}

/// A fila de Lembretes esvaziada com `send` (a rede entra de fora: os testes passam uma Apple
/// de mentira). Para na primeira mudança que a Apple não alcança; a recusada fica registrada.
pub(crate) async fn drain_with<F, Fut>(
    data: &LibraryLock,
    account: &str,
    send: F,
) -> quince_sync::queue::Report
where
    F: Fn(quince_core::outbox::Pending) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<(), quince_icloud::Error>>,
{
    let lock = Mutex::new(());
    quince_sync::queue::drain_as(data, quince_sync::reminders::REMINDERS, &lock, account, send).await
}

/// O pass do Drive: só a raiz (uma busca), gravada com o marcador de busca da pasta. Passa
/// pelas mesmas peças dos outros (`driven`, `store`): dona conferida, ADP em pausa, pânico
/// contido e falha anotada sem apagar o que já havia.
async fn drive_pass(inputs: &SyncInputs, data: &LibraryLock) -> Report {
    let Some(root) = inputs.drivews.as_deref() else { return pass::unavailable(DRIVE) };
    if inputs.ctx.waits(DRIVE) {
        return pass::paused(DRIVE, data).await;
    }
    let fetched = match tokio::time::timeout(
        Duration::from_secs(60),
        quince_icloud::drive::fetch_folder(&inputs.ctx.http, root, inputs.ctx.params.clone(), quince_core::drive::ROOT),
    )
    .await
    {
        Ok(r) => r,
        Err(_) => Err(quince_icloud::Error::Refused("Drive não respondeu a tempo.".into())),
    };
    store_root(&inputs.ctx, data, fetched).await
}

/// A parte do pass que grava (separada da rede para os testes a exercitarem).
async fn store_root(
    ctx: &Ctx<'_>,
    data: &LibraryLock,
    fetched: quince_icloud::Result<Vec<quince_core::drive::DriveItem>>,
) -> Report {
    let lock = Mutex::new(());
    pass::driven(DRIVE, ctx, data, &lock, async {
        pass::store(DRIVE, data, ctx, fetched, |lib, items| {
            let n = quince_icloud::drive::store_folder(lib, quince_core::drive::ROOT, &items)?;
            lib.set_state(&crate::drive_api::fetched_key(quince_core::drive::ROOT), &now().to_string())?;
            Ok(format!("{n} item{} na raiz", if n == 1 { "" } else { "s" }))
        })
        .await
    })
    .await
}

pub async fn scheduler(engine: Arc<Mutex<Engine>>, book: Arc<SyncBook>) {
    loop {
        tokio::select! {
            () = tokio::time::sleep(Duration::from_secs(5)) => {}
            () = book.wake.notified() => {}
        }
        // Em tarefa própria: um panic no pass vira falha em vez de deixar `running` preso.
        let (e, b) = (engine.clone(), book.clone());
        let epoch = book.epoch();
        if tokio::spawn(async move { tick(&e, &b, now()).await }).await.is_err() {
            book.abort_running(epoch, now());
        }
    }
}

// ---- rotas --------------------------------------------------------------------------------

/// Contagens da cópia local por serviço (`null` sem biblioteca ainda).
fn counts(dir: Option<&Path>, service: &str) -> Value {
    let Some(dir) = dir.filter(|d| d.join("library.db").is_file()) else {
        return Value::Null;
    };
    let Ok(lib) = Library::open_reader(dir) else {
        return Value::Null;
    };
    match service {
        pass::NOTES => match lib.note_counts() {
            Ok((notes, folders)) => json!({ "notes": notes, "folders": folders.iter().filter(|(g, _)| !g.is_empty()).count() }),
            Err(_) => Value::Null,
        },
        pass::REMINDERS => {
            let open: Result<i64, _> = lib.conn().query_row(
                "SELECT COUNT(*) FROM reminders r JOIN reminder_lists l ON l.guid = r.list_guid
                 WHERE l.enabled = 1 AND r.completed_at IS NULL",
                [],
                |r| r.get(0),
            );
            let lists: Result<i64, _> = lib.conn().query_row(
                "SELECT COUNT(*) FROM reminder_lists WHERE enabled = 1",
                [],
                |r| r.get(0),
            );
            match (open, lists) {
                (Ok(reminders), Ok(lists)) => json!({ "reminders": reminders, "lists": lists }),
                _ => Value::Null,
            }
        }
        DRIVE => match lib.drive_children(quince_core::drive::ROOT) {
            Ok(items) => json!({ "rootItems": items.len() }),
            Err(_) => Value::Null,
        },
        pass::PHOTOS => {
            let photos = lib.photo_count(quince_core::photos::View::Library);
            let albums = lib.albums_counted();
            match (photos, albums) {
                (Ok(photos), Ok(albums)) => {
                    json!({ "photos": photos, "albums": albums.iter().filter(|(a, _, _)| !a.folder).count() })
                }
                _ => Value::Null,
            }
        }
        _ => Value::Null,
    }
}

/// B3b: o estado da fila de envio de Lembretes (sem título nem notas de lembrete).
/// `pending` = esperando (inclui as que a Apple ainda não alcançou), `retrying` = dessas, as que
/// já foram tentadas, `refused` = recusadas de vez (as mais antigas, no máximo 20).
fn outbox(dir: Option<&Path>) -> Value {
    let Some(dir) = dir.filter(|d| d.join("library.db").is_file()) else {
        return Value::Null;
    };
    let Ok(lib) = Library::open_reader(dir) else {
        return Value::Null;
    };
    let service = quince_sync::reminders::REMINDERS;
    let (Ok(waiting), Ok(refused)) = (lib.outbox_pending(service), lib.outbox_refused()) else {
        return Value::Null;
    };
    let refused: Vec<_> = refused.into_iter().filter(|r| r.change.service == service).collect();
    json!({
        "pending": waiting.len(),
        "retrying": waiting.iter().filter(|p| p.tries > 0).count(),
        "refusedCount": refused.len(),
        "refused": refused
            .iter()
            .take(OUTBOX_LISTED)
            .map(|r| json!({
                "id": r.change.id,
                "kind": r.change.kind,
                "reason": r.reason.chars().take(200).collect::<String>(),
                "at": iso(r.refused_at),
            }))
            .collect::<Vec<_>>(),
    })
}

fn entry_json(e: &Entry, counts: Value, outbox: Option<Value>) -> Value {
    let mut v = json!({
        "service": e.service,
        "lastOkAt": e.last_ok_at.map(iso),
        "lastErrorAt": e.last_error_at.map(iso),
        "lastError": e.last_error,
        "running": e.running,
        "nextAt": Some(e.next_at).map(iso),
        "counts": counts,
    });
    if let Some(o) = outbox {
        v["outbox"] = o;
    }
    v
}

pub async fn sync_status(
    State(st): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    let dir = {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        e.library_dir()
    };
    let entries = st.book.snapshot();
    let services = tokio::task::spawn_blocking(move || {
        entries
            .iter()
            .map(|e| {
                let out = (e.service == pass::REMINDERS).then(|| outbox(dir.as_deref()));
                entry_json(e, counts(dir.as_deref(), &e.service), out)
            })
            .collect::<Vec<_>>()
    })
    .await
    .map_err(internal)?;
    Ok(Json(json!({ "services": services })))
}

#[derive(Deserialize)]
pub struct SyncBody {
    service: String,
}

pub async fn sync_request(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<SyncBody>, JsonRejection>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let company = company(&headers)?;
    let Json(body) = body.map_err(bad_body)?;
    let Some(service) = SyncBook::known(body.service.trim()) else {
        return Err(ApiError(StatusCode::BAD_REQUEST, "unknown_service", String::new()));
    };
    detached(async move {
        {
            let mut e = st.engine.lock().await;
            allowed(&mut e, &company)?;
            if !e.connected().await {
                return Err(ApiError(StatusCode::CONFLICT, "not_connected", String::new()));
            }
        }
        st.book.request(service, now()).map_err(|RequestError::RateLimited| {
            ApiError(StatusCode::TOO_MANY_REQUESTS, "rate_limited", String::new())
        })?;
        Ok((StatusCode::ACCEPTED, Json(json!({ "ok": true, "service": service }))))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::router;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use tower::ServiceExt;

    const TOKEN: &str = "t0123456789abcdef0123456789abcdef";

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bridge-sync-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn post_sync(service: &str, company: &str) -> HttpRequest<Body> {
        HttpRequest::builder()
            .method("POST")
            .uri("/sync")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", company)
            .header("content-type", "application/json")
            .body(Body::from(format!(r#"{{"service":"{service}"}}"#)))
            .unwrap()
    }

    #[test]
    fn iso_dates() {
        assert_eq!(iso(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso(951_782_400), "2000-02-29T00:00:00Z");
        assert_eq!(iso(1_700_000_000), "2023-11-14T22:13:20Z");
    }

    #[test]
    fn interval_has_a_floor_and_a_default() {
        assert_eq!(clamp_interval(None), 900);
        assert_eq!(clamp_interval(Some("60")), 300);
        assert_eq!(clamp_interval(Some("abc")), 900);
        assert_eq!(clamp_interval(Some("1200")), 1200);
    }

    fn notes_entry(book: &SyncBook) -> Entry {
        book.snapshot().into_iter().find(|e| e.service == pass::NOTES).unwrap()
    }

    #[test]
    fn backoff_doubles_up_to_six_hours_and_resets() {
        assert_eq!(backoff(900, 0), 900);
        assert_eq!(backoff(900, 1), 1800);
        assert_eq!(backoff(900, 2), 3600);
        assert_eq!(backoff(900, 4), 14_400);
        assert_eq!(backoff(900, 5), MAX_BACKOFF);
        assert_eq!(backoff(900, 40), MAX_BACKOFF);
        let dir = temp_dir("backoff");
        let book = SyncBook::open(&dir, 900);
        book.finish(pass::NOTES, Outcome::Failed, 1000, 0);
        assert_eq!(notes_entry(&book).next_at, 1000 + 1800);
        book.finish(pass::NOTES, Outcome::Failed, 1000, 0);
        assert_eq!(notes_entry(&book).next_at, 1000 + 3600);
        // Pedido manual em recuo: aceito, mas não antecipa o próximo pass.
        let waiting = notes_entry(&book).next_at;
        book.request(pass::NOTES, 1500).ok().unwrap();
        assert_eq!(notes_entry(&book).next_at, waiting);
        book.finish(pass::NOTES, Outcome::Ok, 2000, 0);
        let e = &notes_entry(&book);
        assert_eq!((e.next_at, e.last_ok_at, e.failures), (2900, Some(2000), 0));
        assert!(e.last_error.is_none());
        // Pausa da ADP não recua.
        book.finish(pass::NOTES, Outcome::Paused, 3000, 0);
        assert_eq!(notes_entry(&book).next_at, 3900);
        assert_eq!(notes_entry(&book).last_error.as_deref(), Some("paused"));
    }

    #[test]
    fn a_manual_request_is_refused_inside_the_gap_and_accepted_after_it() {
        let dir = temp_dir("gap");
        let book = SyncBook::open(&dir, 900);
        assert!(book.request(pass::REMINDERS, 1000).is_ok());
        assert!(matches!(
            book.request(pass::REMINDERS, 1000 + REQUEST_GAP - 1),
            Err(RequestError::RateLimited)
        ));
        // Outro serviço tem o próprio relógio.
        assert!(book.request(pass::NOTES, 1001).is_ok());
        // A tela pede a cada 30 s: sempre fora do intervalo.
        assert!(book.request(pass::REMINDERS, 1030).is_ok());
        assert!(book.request(pass::REMINDERS, 1060).is_ok());
    }

    #[test]
    fn the_state_file_is_private_and_holds_no_running_flag_after_a_restart() {
        let dir = temp_dir("statefile");
        let book = SyncBook::open(&dir, 900);
        book.begin(pass::NOTES);
        let path = dir.join("sync-state.json");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&path).unwrap().permissions().mode() & 0o777, 0o600);
        }
        let raw: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
        let raw0 = raw.as_array().unwrap().iter().find(|e| e["service"] == "notes").unwrap();
        assert_eq!(raw0["running"], true);
        // Subida nova: o que estava "rodando" não está mais.
        let again = SyncBook::open(&dir, 900);
        assert!(!notes_entry(&again).running);
    }

    /// D21: com o login pela metade (senha só na memória), um tick não roda pass, não abre
    /// sessão e não muda um byte do `session.json`.
    #[tokio::test]
    async fn a_tick_while_awaiting_a_code_touches_nothing() {
        let dir = temp_dir("d21");
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st"}"#,
        )
        .unwrap();
        std::fs::write(dir.join("owner"), "1").unwrap();
        let mut engine = Engine::open(&dir, None).unwrap();
        engine.pending_owner = Some("1".into());
        engine.pending_since = Some(now());
        // O snapshot vem depois do `open`, que já normaliza o arquivo (apaga a senha).
        let before = std::fs::read(dir.join("session.json")).unwrap();
        let engine = Arc::new(Mutex::new(engine));
        let book = SyncBook::open(&dir, 900);
        let at = now() + 3600;
        assert_eq!(book.due(at), vec![pass::NOTES, pass::REMINDERS, DRIVE, pass::PHOTOS]);
        assert_eq!(tick(&engine, &book, at).await, 0);
        assert_eq!(std::fs::read(dir.join("session.json")).unwrap(), before);
        // Vale para todos os serviços (Notas, Lembretes e Fotos): adiados, não em laço apertado.
        for e in &book.snapshot() {
            assert!(!e.running && e.last_ok_at.is_none() && e.last_error.is_none(), "{}", e.service);
            assert_eq!(e.next_at, at + RECHECK, "{}", e.service);
        }
        assert!(!dir.join("libraries").exists());
        // E o mesmo vale sem login pela metade mas sem sessão: nada a fazer.
        let empty = temp_dir("d21-empty");
        let engine = Arc::new(Mutex::new(Engine::open(&empty, None).unwrap()));
        let book = SyncBook::open(&empty, 900);
        assert_eq!(tick(&engine, &book, at).await, 0);
        assert!(!empty.join("session.json").exists());
    }

    #[tokio::test]
    async fn post_sync_checks_service_connection_and_rate() {
        let dir = temp_dir("post");
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","dsid":"42","password":null,"trust_token":"tt","session_token":"st"}"#,
        )
        .unwrap();
        std::fs::write(dir.join("owner"), "1").unwrap();
        let engine = Arc::new(Mutex::new(Engine::open(&dir, None).unwrap()));
        let book = Arc::new(SyncBook::open(&dir, 900));
        let app = router(engine.clone(), book.clone(), TOKEN.into());
        let status = |req: HttpRequest<Body>| {
            let app = app.clone();
            async move { app.oneshot(req).await.unwrap().status() }
        };
        // Serviço desconhecido, empresa errada.
        assert_eq!(status(post_sync("calendar", "1")).await, StatusCode::BAD_REQUEST);
        assert_eq!(status(post_sync("notes", "2")).await, StatusCode::FORBIDDEN);
        // Sessão guardada mas sem conferência viva: com a Apple fora de alcance não é "alive".
        // Aqui a conferência em cache diz `away`.
        engine.lock().await.last_check = Some((now(), "away".into()));
        assert_eq!(status(post_sync("notes", "1")).await, StatusCode::CONFLICT);
        // Conectada: 202, e o segundo pedido logo depois é recusado.
        engine.lock().await.last_check = Some((now(), "alive".into()));
        assert_eq!(status(post_sync("notes", "1")).await, StatusCode::ACCEPTED);
        assert_eq!(status(post_sync("notes", "1")).await, StatusCode::TOO_MANY_REQUESTS);
        assert!(book.due(now()).contains(&pass::NOTES));
        // Lembretes (B3): mesmo caminho, cota própria por serviço.
        assert_eq!(status(post_sync("reminders", "1")).await, StatusCode::ACCEPTED);
        assert_eq!(status(post_sync("reminders", "1")).await, StatusCode::TOO_MANY_REQUESTS);
        assert!(book.due(now()).contains(&pass::REMINDERS));
        // Fotos (B4): mesmo caminho e cota própria.
        assert_eq!(status(post_sync("photos", "1")).await, StatusCode::ACCEPTED);
        assert_eq!(status(post_sync("photos", "1")).await, StatusCode::TOO_MANY_REQUESTS);
        assert!(book.due(now()).contains(&pass::PHOTOS));
        // Drive (B5): mesmo caminho e cota própria.
        assert_eq!(status(post_sync("drive", "1")).await, StatusCode::ACCEPTED);
        assert_eq!(status(post_sync("drive", "1")).await, StatusCode::TOO_MANY_REQUESTS);
        assert!(book.due(now()).contains(&DRIVE));
        // O pedido recusado por não estar conectado não gastou a cota do minuto.
    }

    #[tokio::test]
    async fn sync_status_lists_the_services() {
        let dir = temp_dir("status");
        std::fs::write(dir.join("owner"), "1").unwrap();
        let engine = Arc::new(Mutex::new(Engine::open(&dir, None).unwrap()));
        let book = Arc::new(SyncBook::open(&dir, 900));
        let app = router(engine, book, TOKEN.into());
        let req = HttpRequest::builder()
            .uri("/sync/status")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", "1")
            .body(Body::empty())
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::OK);
        let bytes = axum::body::to_bytes(res.into_body(), 8192).await.unwrap();
        let v: Value = serde_json::from_slice(&bytes).unwrap();
        let s = v["services"].as_array().unwrap().iter().find(|e| e["service"] == "notes").unwrap();
        assert_eq!(s["running"], false);
        assert!(s["lastOkAt"].is_null() && s["counts"].is_null());
        assert!(s["nextAt"].as_str().unwrap().ends_with('Z'));
    }
}
