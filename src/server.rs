//! `skykeep-bridge serve` — a API HTTP interna que o backend do cliente chama (fase B1).
//!
//! Só uma rede privada deve alcançar o serviço; mesmo assim, toda rota exceto `/health`
//! exige o token compartilhado (`BRIDGE_TOKEN`, comparado em tempo constante) e o cabeçalho
//! `X-Company-Id` da empresa dona. A conta Apple é uma só: a primeira empresa que completa o
//! login vira a dona (arquivo `owner` no estado) e qualquer outra recebe 403.
//!
//! D21 num processo longo: o crate guarda a senha na sessão em memória ao completar o login
//! (`absorb`) e a regrava no disco a cada `keep()`. Por isso, depois do login, o cliente é
//! descartado, a senha apagada do arquivo e o cliente reconstruído a partir dele —
//! [`Engine::settle_after_sign_in`]. O teste `password_never_comes_back` prova o caminho.
//!
//! Login pela metade: o crate guarda a senha digitada no estado do login (`SignIn`) até ele
//! terminar, e qualquer `ensure_session` nesse meio a levaria para a sessão e o disco
//! (`absorb` → `keep`). Por isso, com um login em andamento, nem `/status` nem o heartbeat
//! conferem a sessão; e o login que falha, expira ([`PENDING_TTL_SECS`]) ou sai troca o cliente
//! por um lido do disco, levando a senha embora da memória. Cada pedido roda numa tarefa
//! própria ([`detached`]): se o cliente desistir no meio, a conta com a Apple termina e o
//! estado fica coerente.
//!
//! Escopo da B1: login com 2FA (aparelho ou SMS), estado da sessão e um heartbeat leve.
//! Não lê nem grava dados do iCloud.

use crate::{client, forget_kept_password, forget_password};
use axum::extract::rejection::JsonRejection;
use axum::extract::{Request, State};
use axum::http::{HeaderMap, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use crate::sync::{SyncBook, SyncInputs};
use quince_auth::{Client, Kept, SignInOutcome};
use quince_sync::pass::{Ctx, NoHooks};
use serde::Deserialize;
use serde_json::{json, Value};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Mutex;

/// De quanto em quanto tempo o heartbeat confere a sessão com a Apple.
const HEARTBEAT: Duration = Duration::from_secs(30 * 60);
/// `/status` devolve a última conferência se ela tiver menos que isso.
const STATUS_FRESH_SECS: i64 = 5 * 60;
/// Login pela metade mais velho que isso é abandonado (a Apple expira o código antes).
const PENDING_TTL_SECS: i64 = 15 * 60;

pub struct Engine {
    pub(crate) dir: PathBuf,
    pub(crate) client: Client,
    /// Empresa que iniciou o login em andamento (vira a dona quando ele completa).
    pub(crate) pending_owner: Option<String>,
    /// Quando esse login começou (segundos Unix).
    pub(crate) pending_since: Option<i64>,
    /// Última conferência: (quando, em segundos Unix; resultado).
    pub(crate) last_check: Option<(i64, String)>,
}

#[derive(Clone)]
pub struct AppState {
    pub(crate) engine: Arc<Mutex<Engine>>,
    pub(crate) book: Arc<SyncBook>,
    /// Relógio e fuso das visões de Lembretes (injetável nos testes).
    pub(crate) clock: crate::reminders_api::Clock,
    /// Fonte dos endereços de imagem e cache de miniaturas (B4).
    pub(crate) photos: Arc<crate::photos_api::PhotosDeps>,
    /// Fonte das pastas, dos downloads e da cota do Drive, e a trava de gravação (B5).
    pub(crate) drive: Arc<crate::drive_api::DriveDeps>,
    token: Arc<String>,
}

/// Ganchos que não fazem nada, com a vida do processo: o contexto do sync não empresta nada.
static NO_HOOKS: NoHooks = NoHooks;

pub(crate) fn now() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

fn owner_path(dir: &Path) -> PathBuf {
    dir.join("owner")
}

pub fn read_owner(dir: &Path) -> Option<String> {
    std::fs::read_to_string(owner_path(dir))
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn kept_word(k: Kept) -> String {
    match k {
        Kept::Alive => "alive",
        // Apple fora do ar ou pedindo espera: nada mudou na sessão.
        Kept::Away => "away",
        // A Apple quer um código antes de confiar de novo neste aparelho.
        Kept::Code => "needs_code",
        // Sessão vencida: sem senha guardada (D21), só um login novo a traz de volta.
        Kept::SignIn => "needs_sign_in",
        Kept::SignedOut => "signed_out",
    }
    .into()
}

impl Engine {
    /// `initial_owner` (`BRIDGE_OWNER`) dá dona a uma sessão que chegou sem ela — a da B0,
    /// feita pela CLI. Sem isso, essa sessão fica fechada para todos (`owner_unknown`).
    pub fn open(dir: &Path, initial_owner: Option<&str>) -> anyhow::Result<Self> {
        // Uma senha deixada por uma versão anterior (ou pela CLI) sai antes de qualquer uso.
        if dir.join("session.json").exists() {
            forget_password(dir)?;
        } else {
            // Uma senha órfã (sessão apagada à mão) também não fica.
            forget_kept_password(dir)?;
        }
        let client = client(dir)?;
        // Só uma sessão de verdade ganha dona: uma tentativa de login errada também deixa um
        // `session.json` (sem tokens), e ele não pode prender a conta à empresa da dica.
        if let Some(o) = initial_owner.map(str::trim).filter(|o| !o.is_empty()) {
            if !is_company_id(o) {
                eprintln!("skykeep-bridge: BRIDGE_OWNER ignorado (não é um id de empresa)");
            } else if client.has_stored_session() && read_owner(dir).is_none() {
                write_private(&owner_path(dir), o.as_bytes())?;
            }
        }
        Ok(Self {
            dir: dir.to_path_buf(),
            client,
            pending_owner: None,
            pending_since: None,
            last_check: None,
        })
    }

    /// Descarta o login em andamento e o cliente em memória (com a senha que ele tiver),
    /// trocando-o por um lido do disco.
    ///
    /// Sem conseguir reabrir, o processo sai: o cliente antigo ainda tem a senha, e qualquer
    /// conferência a gravaria. Ao subir de novo, `open` limpa o arquivo.
    fn reset_client(&mut self) {
        match client(&self.dir) {
            Ok(c) => self.client = c,
            Err(err) => die(&format!("não reabri o cliente: {err}")),
        }
        self.pending_owner = None;
        self.pending_since = None;
    }

    /// Login que completou mas não pôde ser arrumado: a sessão (com a senha) sai do disco.
    fn abandon_sign_in(&mut self) {
        let _ = self.client.sign_out();
        let _ = std::fs::remove_file(self.dir.join("session.json"));
        self.reset_client();
        self.last_check = None;
    }

    fn expire_pending(&mut self) {
        if let Some(at) = self.pending_since {
            if now() - at > PENDING_TTL_SECS {
                self.reset_client();
            }
        }
    }

    /// D21: depois de um login completo, o cliente em memória ainda tem a senha e a regravaria
    /// no próximo `keep()`. Apagar a senha do arquivo e trocar o cliente por um lido do disco
    /// (o crate não tem `Drop` que grave: o antigo some sem escrever nada).
    fn settle_after_sign_in(&mut self) -> anyhow::Result<()> {
        // O crate não devolve erro quando não consegue gravar a sessão: só o anota.
        if let Some(why) = self.client.unsaved() {
            let why = why.to_string();
            self.abandon_sign_in();
            anyhow::bail!("a sessão não foi gravada: {why}");
        }
        if let Err(err) = forget_password(&self.dir) {
            // A senha ficou no arquivo: abrir mão do login inteiro em vez de guardá-la.
            self.abandon_sign_in();
            return Err(err);
        }
        let owner = self.pending_owner.take();
        self.pending_since = None;
        self.client = match client(&self.dir) {
            Ok(c) => c,
            Err(err) => die(&format!("não reabri o cliente após o login: {err}")),
        };
        if let Some(owner) = owner {
            write_private(&owner_path(&self.dir), owner.as_bytes())?;
        }
        self.last_check = Some((now(), "alive".into()));
        Ok(())
    }

    async fn check(&mut self, force: bool) -> String {
        // Login pela metade: conferir a sessão agora gravaria a senha digitada (ver o topo).
        if self.pending_owner.is_some() || self.client.awaiting_code() {
            return "awaiting_code".into();
        }
        if !self.client.has_stored_session() {
            return "signed_out".into();
        }
        if let Some((at, word)) = &self.last_check {
            if !force && now() - at < STATUS_FRESH_SECS {
                return word.clone();
            }
        }
        let word = kept_word(self.client.ensure_session().await);
        self.last_check = Some((now(), word.clone()));
        word
    }

    /// A biblioteca da conta conectada (`libraries/<conta>`), se a sessão disser qual é a conta.
    /// Só devolve o caminho: quem lê confere se o `library.db` existe (abrir criaria um vazio).
    pub(crate) fn library_dir(&self) -> Option<PathBuf> {
        let account = quince_sync::queue::asked_as(&self.client.service_params())?;
        Some(self.dir.join("libraries").join(account))
    }

    /// "Conectado" = a sessão está `alive`. As guardas vêm primeiro e não fazem E/S: com login
    /// pela metade, sem sessão ou sem dona, nada vai à Apple nem toca o `session.json` (D21).
    /// Depois vale a conferência em cache (até 5 min); velha, é refeita como no `/status`.
    pub(crate) async fn connected(&mut self) -> bool {
        self.expire_pending();
        if self.pending_owner.is_some()
            || self.client.awaiting_code()
            || !self.client.has_stored_session()
            || read_owner(&self.dir).is_none()
        {
            return false;
        }
        self.check(false).await == "alive"
    }

    /// Tudo o que um pass precisa, copiado para fora do mutex; `None` se não estiver conectado.
    pub(crate) async fn sync_inputs(&mut self) -> Option<SyncInputs> {
        if !self.connected().await {
            return None;
        }
        let params = self.client.service_params();
        let account = quince_sync::queue::asked_as(&params)?;
        let cloudkit = self.client.session().service_url("ckdatabasews");
        let drivews = self.client.session().service_url("drivews");
        let ctx = Ctx::new(
            self.client.http().clone(),
            params,
            cloudkit,
            self.client.data_access_missing(),
            &NO_HOOKS,
        );
        Some(SyncInputs { drivews, state_dir: self.dir.clone(), account, ctx })
    }

    fn status_json(&self, state: &str) -> Value {
        let s = self.client.session();
        let offered = |k: &str| s.service_url(k).is_some();
        json!({
            "state": state,
            "owner": read_owner(&self.dir),
            "accountName": s.account_name,
            "awaitingCode": self.pending_owner.is_some() || self.client.awaiting_code(),
            "advancedProtectionWaiting": self.client.data_access_missing(),
            "lastCheckAt": self.last_check.as_ref().map(|(at, _)| at),
            "services": {
                "notes": offered("ckdatabasews"),
                "reminders": offered("ckdatabasews"),
                "photos": offered("ckdatabasews"),
                "drive": offered("drivews"),
                "calendar": offered("calendar"),
                "contacts": offered("contacts"),
            },
        })
    }
}

fn die(why: &str) -> ! {
    eprintln!("skykeep-bridge: {why}; saindo para não guardar a senha");
    std::process::exit(70)
}

fn is_company_id(v: &str) -> bool {
    !v.is_empty() && v.len() <= 18 && v.chars().all(|c| c.is_ascii_digit())
}

/// Grava com modo 0600 de fato (não depende da umask do processo) e troca o arquivo inteiro.
pub(crate) fn write_private(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    let tmp = path.with_extension("tmp");
    // Um .tmp deixado antes (com outro modo) não vale: `mode` só age na criação.
    let _ = std::fs::remove_file(&tmp);
    let mut opts = std::fs::OpenOptions::new();
    opts.write(true).create(true).truncate(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        opts.mode(0o600);
    }
    let mut f = opts.open(&tmp)?;
    f.write_all(bytes)?;
    f.sync_all()?;
    drop(f);
    std::fs::rename(&tmp, path)
}

/// Erro com um código estável que o cliente traduz; a frase da Apple vai junto, em inglês.
pub(crate) struct ApiError(pub(crate) StatusCode, pub(crate) &'static str, pub(crate) String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1, "detail": self.2 }))).into_response()
    }
}

fn auth_error(e: quince_auth::Error) -> ApiError {
    use quince_auth::Error as E;
    let (status, code) = match &e {
        E::BadCredentials => (StatusCode::UNAUTHORIZED, "bad_credentials"),
        E::AccountLocked => (StatusCode::FORBIDDEN, "account_locked"),
        E::BadCode => (StatusCode::UNAUTHORIZED, "bad_code"),
        E::CodeAgain => (StatusCode::CONFLICT, "code_again"),
        E::CoolingDown { .. } => (StatusCode::TOO_MANY_REQUESTS, "cooling_down"),
        E::RateLimited => (StatusCode::TOO_MANY_REQUESTS, "rate_limited"),
        E::RepairNeeded => (StatusCode::CONFLICT, "repair_needed"),
        E::Unavailable(_) => (StatusCode::SERVICE_UNAVAILABLE, "apple_unavailable"),
        E::Network(_) => (StatusCode::BAD_GATEWAY, "apple_unreachable"),
        _ => (StatusCode::BAD_GATEWAY, "apple_error"),
    };
    ApiError(status, code, e.to_string())
}

pub(crate) fn internal(e: impl std::fmt::Display) -> ApiError {
    ApiError(StatusCode::INTERNAL_SERVER_ERROR, "internal", e.to_string())
}

/// Corpo que não é o JSON esperado. A mensagem do serde não vai junto: ela pode repetir um
/// trecho do corpo (a senha, o código).
pub(crate) fn bad_body(_: JsonRejection) -> ApiError {
    ApiError(StatusCode::BAD_REQUEST, "bad_body", String::new())
}

/// Roda o pedido numa tarefa própria: se o cliente HTTP desistir, a conversa com a Apple e a
/// arrumação do estado terminam mesmo assim, em vez de pararem no meio.
pub(crate) async fn detached<T: Send + 'static>(
    work: impl Future<Output = Result<T, ApiError>> + Send + 'static,
) -> Result<T, ApiError> {
    // A mensagem de um panic não vai na resposta.
    tokio::spawn(work)
        .await
        .unwrap_or_else(|_| Err(ApiError(StatusCode::INTERNAL_SERVER_ERROR, "internal", String::new())))
}

/// Comparação em tempo constante (o tamanho do token não é segredo).
fn same(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

async fn require_token(State(st): State<AppState>, req: Request, next: Next) -> Response {
    let given = req
        .headers()
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if st.token.is_empty() || !same(given.as_bytes(), st.token.as_bytes()) {
        return ApiError(StatusCode::UNAUTHORIZED, "bad_token", String::new()).into_response();
    }
    next.run(req).await
}

pub(crate) fn company(headers: &HeaderMap) -> Result<String, ApiError> {
    headers
        .get("x-company-id")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| is_company_id(v))
        .map(str::to_string)
        .ok_or_else(|| ApiError(StatusCode::BAD_REQUEST, "missing_company", String::new()))
}

/// A empresa do pedido é a dona (ou, sem dono ainda, pode começar um login). Uma sessão
/// guardada sem dona (a da B0, sem `BRIDGE_OWNER`) não é de ninguém: fecha para todos.
pub(crate) fn allowed(engine: &mut Engine, company: &str) -> Result<(), ApiError> {
    engine.expire_pending();
    match read_owner(&engine.dir) {
        Some(owner) if owner != company => {
            Err(ApiError(StatusCode::FORBIDDEN, "not_owner", String::new()))
        }
        None if engine.pending_owner.is_none() && engine.client.has_stored_session() => {
            Err(ApiError(StatusCode::FORBIDDEN, "owner_unknown", String::new()))
        }
        _ => match &engine.pending_owner {
            Some(p) if p != company => {
                Err(ApiError(StatusCode::FORBIDDEN, "not_owner", String::new()))
            }
            _ => Ok(()),
        },
    }
}

/// Reenvio, SMS e código só valem com um login em andamento (ou uma sessão vencida que a
/// Apple quer reconfirmar): sem isso, nada vai à Apple.
fn challenge_open(engine: &Engine) -> Result<(), ApiError> {
    if engine.pending_owner.is_some() || engine.client.awaiting_code() {
        Ok(())
    } else {
        Err(ApiError(StatusCode::CONFLICT, "no_login", String::new()))
    }
}

async fn health() -> Json<Value> {
    Json(json!({ "ok": true, "version": env!("CARGO_PKG_VERSION") }))
}

async fn status(State(st): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    detached(async move {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        let state = e.check(false).await;
        Ok(Json(e.status_json(&state)))
    })
    .await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoginBody {
    apple_id: String,
    password: String,
}

fn code_needed(opts: &quince_auth::TwoFactorOptions) -> Value {
    json!({
        "state": "awaiting_code",
        "trustedDevices": opts.trusted_device_count,
        "tooManyCodes": opts.too_many_codes_sent,
        "securityKey": opts.security_key,
        "phones": opts.phones.iter().map(|p| json!({ "id": p.id, "masked": p.masked_number })).collect::<Vec<_>>(),
    })
}

async fn login(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<LoginBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    let Json(body) = body.map_err(bad_body)?;
    if body.apple_id.trim().is_empty() || body.password.is_empty() {
        return Err(ApiError(StatusCode::BAD_REQUEST, "missing_fields", String::new()));
    }
    detached(async move {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        if e.pending_owner.is_some() {
            // "Começar de novo": o login anterior (e a senha dele) sai antes do novo.
            e.reset_client();
        } else if e.client.has_stored_session() {
            // Conectada: um login novo com a senha errada derrubaria a sessão boa. Sair antes.
            let state = e.check(true).await;
            if state == "alive" || state == "away" {
                return Err(ApiError(StatusCode::CONFLICT, "already_signed_in", String::new()));
            }
        }
        e.pending_owner = Some(company);
        e.pending_since = Some(now());
        let r = e.client.sign_in(body.apple_id.trim(), &body.password).await;
        drop(body);
        let outcome = match r {
            Ok(o) => o,
            Err(err) => {
                e.reset_client();
                return Err(auth_error(err));
            }
        };
        match outcome {
            SignInOutcome::Complete => {
                let settled = e.settle_after_sign_in();
                if let Err(err) = settled {
                    e.reset_client();
                    return Err(internal(err));
                }
                Ok(Json(json!({ "state": "alive" })))
            }
            SignInOutcome::NeedsTwoFactor => match e.client.two_factor_options().await {
                Ok(opts) => Ok(Json(code_needed(&opts))),
                Err(err) => {
                    e.reset_client();
                    Err(auth_error(err))
                }
            },
        }
    })
    .await
}

async fn resend(State(st): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    detached(async move {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        challenge_open(&e)?;
        e.client.resend_to_devices().await.map_err(auth_error)?;
        // Código novo, prazo novo.
        if e.pending_owner.is_some() {
            e.pending_since = Some(now());
        }
        Ok(Json(json!({ "ok": true })))
    })
    .await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct SmsBody {
    phone_id: u64,
}

async fn sms(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<SmsBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    let Json(body) = body.map_err(bad_body)?;
    detached(async move {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        challenge_open(&e)?;
        e.client.send_sms(body.phone_id).await.map_err(auth_error)?;
        if e.pending_owner.is_some() {
            e.pending_since = Some(now());
        }
        Ok(Json(json!({ "ok": true })))
    })
    .await
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CodeBody {
    code: String,
    /// Presente quando o código veio por SMS para esse telefone.
    phone_id: Option<u64>,
}

async fn code(
    State(st): State<AppState>,
    headers: HeaderMap,
    body: Result<Json<CodeBody>, JsonRejection>,
) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    let Json(body) = body.map_err(bad_body)?;
    let c = body.code.trim().to_string();
    if c.len() != 6 || !c.chars().all(|ch| ch.is_ascii_digit()) {
        return Err(ApiError(StatusCode::BAD_REQUEST, "bad_code_format", String::new()));
    }
    detached(async move {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        challenge_open(&e)?;
        // Código errado mantém o login aberto para outra tentativa (o prazo o encerra).
        let r = match body.phone_id {
            Some(id) => e.client.submit_sms_code(id, &c).await,
            None => e.client.submit_two_factor(&c).await,
        };
        r.map_err(auth_error)?;
        if let Err(err) = e.settle_after_sign_in() {
            e.reset_client();
            return Err(internal(err));
        }
        Ok(Json(json!({ "state": "alive" })))
    })
    .await
}

async fn logout(State(st): State<AppState>, headers: HeaderMap) -> Result<Json<Value>, ApiError> {
    let company = company(&headers)?;
    detached(async move {
        let mut e = st.engine.lock().await;
        allowed(&mut e, &company)?;
        let out = e.client.sign_out();
        // `sign_out` não esquece um login em andamento: o cliente novo, lido do disco, sim.
        e.reset_client();
        e.last_check = None;
        out.map_err(auth_error)?;
        let _ = std::fs::remove_file(owner_path(&e.dir));
        // Troca de dona: o pass em curso para, e a cópia local da conta anterior some (uma
        // conta por instalação, D22): a próxima empresa nunca lê as notas da anterior.
        st.book.invalidate(Duration::from_secs(30)).await;
        // Uma gravação do Drive sob demanda que já passou da conferência de época termina
        // antes de a pasta sumir (e as seguintes veem a época nova).
        let _gate = st.drive.gate.lock().await;
        let _ = std::fs::remove_dir_all(e.dir.join("libraries"));
        // Miniaturas da conta anterior; um download em voo já perdeu a época e não regrava.
        let (photos, dir) = (st.photos.clone(), e.dir.join("photo-cache"));
        let _ = tokio::task::spawn_blocking(move || photos.cache.clear(&dir)).await;
        Ok(Json(json!({ "state": "signed_out" })))
    })
    .await
}

pub fn router(engine: Arc<Mutex<Engine>>, book: Arc<SyncBook>, token: String) -> Router {
    router_with_clock(engine, book, token, crate::reminders_api::Clock::from_env())
}

pub fn router_with_clock(
    engine: Arc<Mutex<Engine>>,
    book: Arc<SyncBook>,
    token: String,
    clock: crate::reminders_api::Clock,
) -> Router {
    let photos = Arc::new(crate::photos_api::PhotosDeps::production(engine.clone()));
    let drive = Arc::new(crate::drive_api::DriveDeps::production(engine.clone()));
    router_with_deps(engine, book, token, clock, photos, drive)
}

#[cfg(test)]
pub fn router_with_photos(
    engine: Arc<Mutex<Engine>>,
    book: Arc<SyncBook>,
    token: String,
    clock: crate::reminders_api::Clock,
    photos: Arc<crate::photos_api::PhotosDeps>,
) -> Router {
    let drive = Arc::new(crate::drive_api::DriveDeps::production(engine.clone()));
    router_with_deps(engine, book, token, clock, photos, drive)
}

pub fn router_with_deps(
    engine: Arc<Mutex<Engine>>,
    book: Arc<SyncBook>,
    token: String,
    clock: crate::reminders_api::Clock,
    photos: Arc<crate::photos_api::PhotosDeps>,
    drive: Arc<crate::drive_api::DriveDeps>,
) -> Router {
    let st = AppState {
        engine,
        book,
        clock,
        photos,
        drive,
        token: Arc::new(token),
    };
    let protected = Router::new()
        .route("/status", get(status))
        .route("/login", post(login))
        .route("/login/resend", post(resend))
        .route("/login/sms", post(sms))
        .route("/login/code", post(code))
        .route("/logout", post(logout))
        .route("/sync/status", get(crate::sync::sync_status))
        .route("/sync", post(crate::sync::sync_request))
        .route("/notes/folders", get(crate::notes_api::folders).post(crate::notes_write::create_folder))
        .route("/notes/folders/{id}/rename", post(crate::notes_write::rename_folder))
        .route("/notes", get(crate::notes_api::list).post(crate::notes_write::create))
        .route("/notes/{id}", get(crate::notes_api::show))
        .route("/notes/{id}/save", post(crate::notes_write::save))
        .route("/notes/{id}/move", post(crate::notes_write::move_note))
        .route("/notes/{id}/trash", post(crate::notes_write::trash))
        .route("/notes/{id}/restore", post(crate::notes_write::restore))
        // Anexo: corpo cru (base em JSON + arquivo) em fluxo para o disco, como `/drive/upload`.
        .route("/notes/{id}/attach", post(crate::notes_write::attach))
        .route("/reminders/lists", get(crate::reminders_api::lists))
        .route("/reminders/index", get(crate::reminders_write::index))
        .route("/reminders/batch", get(crate::reminders_write::batch))
        .route("/reminders", get(crate::reminders_api::list).post(crate::reminders_write::create))
        .route(
            "/reminders/{id}",
            get(crate::reminders_api::show)
                .patch(crate::reminders_write::patch)
                .delete(crate::reminders_write::delete),
        )
        .route("/photos/counts", get(crate::photos_api::counts))
        .route("/photos", get(crate::photos_api::list))
        .route("/photos/albums", get(crate::photos_api::albums))
        .route("/photos/albums/{id}", get(crate::photos_api::album))
        .route("/photos/{id}/thumb", get(crate::photos_api::thumb))
        .route("/photos/{id}/original", get(crate::photos_api::original))
        .route("/photos/{id}/full", get(crate::photos_api::full))
        .route("/drive/items", get(crate::drive_api::items))
        .route("/drive/items/{id}/download", get(crate::drive_api::download))
        .route("/drive/storage", get(crate::drive_api::storage))
        .route("/drive/recents", get(crate::drive_api::recents_list))
        .route("/drive/trash", get(crate::drive_api::trash_list))
        .route("/drive/folders", post(crate::drive_write::create_folder))
        .route("/drive/items/{id}/rename", post(crate::drive_write::rename))
        .route("/drive/items/{id}/move", post(crate::drive_write::move_item))
        .route("/drive/items/{id}/trash", post(crate::drive_write::trash))
        .route("/drive/trash/{id}/restore", post(crate::drive_write::restore))
        // Corpo cru em fluxo para o disco, contado até `UPLOAD_MAX_BYTES` (sem `DefaultBodyLimit`,
        // que só vale para extrator que junta o corpo).
        .route("/drive/upload", post(crate::drive_write::upload))
        .route_layer(middleware::from_fn_with_state(st.clone(), require_token));
    Router::new()
        .route("/health", get(health))
        .merge(protected)
        .with_state(st)
}

/// Confere a sessão de tempos em tempos e anota em `session-watch.log` (a medição da D21).
async fn heartbeat(engine: Arc<Mutex<Engine>>) {
    loop {
        tokio::time::sleep(HEARTBEAT).await;
        let mut e = engine.lock().await;
        e.expire_pending();
        if e.pending_owner.is_some() || !e.client.has_stored_session() || e.client.awaiting_code()
        {
            continue;
        }
        let word = e.check(true).await;
        let line = format!("{} heartbeat {word}\n", now());
        let path = e.dir.join("session-watch.log");
        drop(e);
        use std::io::Write;
        if let Ok(mut f) = std::fs::OpenOptions::new().create(true).append(true).open(path) {
            let _ = f.write_all(line.as_bytes());
        }
    }
}

/// Encerra o login abandonado no prazo, mesmo sem nenhum pedido chegando.
async fn expirer(engine: Arc<Mutex<Engine>>) {
    loop {
        tokio::time::sleep(Duration::from_secs(60)).await;
        engine.lock().await.expire_pending();
    }
}

pub async fn serve(dir: &Path) -> anyhow::Result<()> {
    let token = std::env::var("BRIDGE_TOKEN").unwrap_or_default();
    if token.len() < 32 {
        anyhow::bail!("BRIDGE_TOKEN ausente ou curto (mínimo 32 caracteres)");
    }
    let addr = std::env::var("BRIDGE_LISTEN").unwrap_or_else(|_| "0.0.0.0:8080".into());
    let initial_owner = std::env::var("BRIDGE_OWNER").ok();
    // Envio que um processo anterior deixou no meio: o arquivo não vale mais nada.
    let _ = std::fs::remove_dir_all(dir.join(crate::drive_write::STAGE_DIR));
    let engine = Arc::new(Mutex::new(Engine::open(dir, initial_owner.as_deref())?));
    let book = Arc::new(SyncBook::open(dir, crate::sync::interval_secs()));
    tokio::spawn(heartbeat(engine.clone()));
    tokio::spawn(crate::sync::scheduler(engine.clone(), book.clone()));
    tokio::spawn(expirer(engine.clone()));
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    // O endereço de fato (com porta 0 o sistema escolhe a porta); o formato da linha é lido por quem inicia o serviço.
    eprintln!("skykeep-bridge ouvindo em {}", listener.local_addr()?);
    axum::serve(listener, router(engine, book, token)).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request as HttpRequest;
    use tower::ServiceExt;

    const TOKEN: &str = "t0123456789abcdef0123456789abcdef";

    fn temp_dir(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bridge-test-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        std::fs::create_dir_all(&d).unwrap();
        d
    }

    fn app(dir: &Path) -> Router {
        let engine = Arc::new(Mutex::new(Engine::open(dir, None).unwrap()));
        router(engine, Arc::new(SyncBook::open(dir, 900)), TOKEN.into())
    }

    async fn call(app: &Router, uri: &str, token: Option<&str>, company: Option<&str>) -> StatusCode {
        let mut b = HttpRequest::builder().uri(uri);
        if let Some(t) = token {
            b = b.header("authorization", format!("Bearer {t}"));
        }
        if let Some(c) = company {
            b = b.header("x-company-id", c);
        }
        app.clone().oneshot(b.body(Body::empty()).unwrap()).await.unwrap().status()
    }

    #[tokio::test]
    async fn health_is_open_everything_else_needs_the_token() {
        let dir = temp_dir("token");
        let app = app(&dir);
        assert_eq!(call(&app, "/health", None, None).await, StatusCode::OK);
        assert_eq!(call(&app, "/status", None, Some("1")).await, StatusCode::UNAUTHORIZED);
        assert_eq!(
            call(&app, "/status", Some("t0123456789abcdef0123456789abcdeX"), Some("1")).await,
            StatusCode::UNAUTHORIZED
        );
        assert_eq!(call(&app, "/status", Some(TOKEN), Some("1")).await, StatusCode::OK);
        assert_eq!(call(&app, "/status", Some(TOKEN), None).await, StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn no_code_without_a_login_in_progress() {
        let dir = temp_dir("nologin");
        let app = app(&dir);
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/login/code")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", "1")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"code":"123456"}"#))
            .unwrap();
        let st = app.clone().oneshot(req).await.unwrap().status();
        assert_eq!(st, StatusCode::CONFLICT);
    }

    #[tokio::test]
    async fn only_the_owner_company_gets_in() {
        let dir = temp_dir("owner");
        std::fs::write(dir.join("owner"), "1").unwrap();
        let app = app(&dir);
        assert_eq!(call(&app, "/status", Some(TOKEN), Some("1")).await, StatusCode::OK);
        assert_eq!(call(&app, "/status", Some(TOKEN), Some("2")).await, StatusCode::FORBIDDEN);
        assert_eq!(call(&app, "/status", Some(TOKEN), Some("1 OR 1")).await, StatusCode::BAD_REQUEST);
    }

    /// D21 no processo longo: senha no arquivo (como o crate a deixa) some ao abrir e não volta
    /// depois de reconstruir o cliente.
    #[tokio::test]
    async fn password_never_comes_back() {
        let dir = temp_dir("password");
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","password":"segredo","trust_token":"tt"}"#,
        )
        .unwrap();
        let mut engine = Engine::open(&dir, None).unwrap();
        let read = || -> Value {
            serde_json::from_str(&std::fs::read_to_string(dir.join("session.json")).unwrap()).unwrap()
        };
        assert!(read()["password"].is_null());
        assert_eq!(read()["trust_token"], "tt");
        engine.pending_owner = Some("1".into());
        engine.settle_after_sign_in().unwrap();
        assert!(engine.client.session().password.is_none());
        assert!(read()["password"].is_null());
        assert_eq!(read_owner(&dir).as_deref(), Some("1"));
    }

    /// D21 com o motor a partir da 0.1.60: a senha que ele guarda num arquivo próprio ao lado da
    /// sessão some ao abrir e some de novo depois de um login, e a sessão deixa de apontar para ela.
    #[tokio::test]
    async fn kept_password_file_is_erased() {
        let dir = temp_dir("kept-password");
        let session = r#"{"client_id":"auth-x","apple_id":"a@b.c","password":null,"password_kept":true,"trust_token":"tt"}"#;
        let keep = || {
            quince_auth::Store::file(&dir).unwrap().keep_password("segredo").unwrap();
            std::fs::write(dir.join("session.json"), session).unwrap();
        };
        let kept = || quince_auth::Store::file(&dir).unwrap().kept_password().unwrap().is_some();
        let read = || -> Value {
            serde_json::from_str(&std::fs::read_to_string(dir.join("session.json")).unwrap()).unwrap()
        };
        let on_disk = || {
            std::fs::read_dir(&dir).unwrap().flatten().any(|f| {
                f.file_type().map(|t| t.is_file()).unwrap_or(false)
                    && std::fs::read(f.path()).map(|b| b.windows(7).any(|w| w == b"segredo")).unwrap_or(false)
            })
        };
        keep();
        assert!(kept() && on_disk());
        let mut engine = Engine::open(&dir, None).unwrap();
        assert!(!kept() && !on_disk());
        assert_eq!(read()["password_kept"], false);
        assert_eq!(read()["trust_token"], "tt");
        // Como o motor deixa o estado logo depois de um login.
        keep();
        engine.pending_owner = Some("1".into());
        engine.settle_after_sign_in().unwrap();
        assert!(!kept() && !on_disk());
        assert_eq!(read()["password_kept"], false);
        assert!(!engine.client.session().password_kept && engine.client.session().password.is_none());
        // Senha órfã, sem sessão ao lado.
        quince_auth::Store::file(&dir).unwrap().keep_password("segredo").unwrap();
        std::fs::remove_file(dir.join("session.json")).unwrap();
        drop(engine);
        let _reopened = Engine::open(&dir, None).unwrap();
        assert!(!kept() && !on_disk());
    }

    fn write_session(dir: &Path) {
        std::fs::write(
            dir.join("session.json"),
            r#"{"client_id":"auth-x","apple_id":"a@b.c","password":null,"trust_token":"tt","session_token":"st"}"#,
        )
        .unwrap();
    }

    /// Com um login pela metade, conferir a sessão gravaria a senha digitada: `check` nem chega
    /// à Apple (aqui, sem rede, ele travaria ou erraria se chegasse).
    #[tokio::test]
    async fn no_session_check_while_a_login_is_pending() {
        let dir = temp_dir("pending");
        write_session(&dir);
        std::fs::write(dir.join("owner"), "1").unwrap();
        let mut engine = Engine::open(&dir, None).unwrap();
        engine.pending_owner = Some("1".into());
        engine.pending_since = Some(now());
        assert_eq!(engine.check(true).await, "awaiting_code");
        assert_eq!(engine.status_json("awaiting_code")["awaitingCode"], true);
    }

    #[tokio::test]
    async fn an_abandoned_login_expires() {
        let dir = temp_dir("expire");
        let mut engine = Engine::open(&dir, None).unwrap();
        engine.pending_owner = Some("2".into());
        engine.pending_since = Some(now() - PENDING_TTL_SECS - 1);
        // A empresa 1 não fica presa ao login abandonado da 2.
        assert!(allowed(&mut engine, "1").is_ok());
        assert!(engine.pending_owner.is_none());
    }

    /// A sessão da B0 (feita pela CLI) não tem dona: ninguém entra até `BRIDGE_OWNER` dizer.
    #[tokio::test]
    async fn a_session_without_owner_is_closed_to_everyone() {
        let dir = temp_dir("noowner");
        write_session(&dir);
        let app = app(&dir);
        assert_eq!(call(&app, "/status", Some(TOKEN), Some("1")).await, StatusCode::FORBIDDEN);
        assert_eq!(call(&app, "/status", Some(TOKEN), Some("2")).await, StatusCode::FORBIDDEN);

        let dir = temp_dir("ownerhint");
        write_session(&dir);
        let engine = Engine::open(&dir, Some("1")).unwrap();
        assert_eq!(read_owner(&dir).as_deref(), Some("1"));
        let app = router(Arc::new(Mutex::new(engine)), Arc::new(SyncBook::open(&dir, 900)), TOKEN.into());
        assert_eq!(call(&app, "/status", Some(TOKEN), Some("2")).await, StatusCode::FORBIDDEN);
        // Uma tentativa de login errada deixa um session.json sem tokens: não ganha dona.
        let empty = temp_dir("ownerempty");
        std::fs::write(empty.join("session.json"), r#"{"client_id":"auth-x"}"#).unwrap();
        drop(Engine::open(&empty, Some("1")).unwrap());
        assert!(read_owner(&empty).is_none());
        // Uma dona já gravada não é trocada pela dica.
        drop(Engine::open(&dir, Some("7")).unwrap());
        assert_eq!(read_owner(&dir).as_deref(), Some("1"));
    }

    /// Corpo malformado: 400 com código fixo, sem repetir nada do que veio.
    #[tokio::test]
    async fn a_bad_body_is_not_echoed() {
        let dir = temp_dir("badbody");
        let app = app(&dir);
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/login")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", "1")
            .header("content-type", "application/json")
            .body(Body::from(r#"{"appleId":"a@b.c","password":segredo123}"#))
            .unwrap();
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
        let bytes = axum::body::to_bytes(res.into_body(), 4096).await.unwrap();
        let text = String::from_utf8_lossy(&bytes);
        assert!(text.contains("bad_body"));
        assert!(!text.contains("segredo"));
    }

    /// Sair esquece o login em andamento (e o cliente que tinha a senha dele).
    #[tokio::test]
    async fn logout_forgets_a_pending_login() {
        let dir = temp_dir("logout");
        let engine = Arc::new(Mutex::new(Engine::open(&dir, None).unwrap()));
        {
            let mut e = engine.lock().await;
            e.pending_owner = Some("1".into());
            e.pending_since = Some(now());
        }
        let app = router(engine.clone(), Arc::new(SyncBook::open(&dir, 900)), TOKEN.into());
        let req = HttpRequest::builder()
            .method("POST")
            .uri("/logout")
            .header("authorization", format!("Bearer {TOKEN}"))
            .header("x-company-id", "1")
            .body(Body::empty())
            .unwrap();
        assert_eq!(app.clone().oneshot(req).await.unwrap().status(), StatusCode::OK);
        let e = engine.lock().await;
        assert!(e.pending_owner.is_none() && e.pending_since.is_none());
    }

    #[test]
    fn constant_time_compare() {
        assert!(same(b"abc", b"abc"));
        assert!(!same(b"abc", b"abd"));
        assert!(!same(b"abc", b"ab"));
    }
}
