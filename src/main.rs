//! skykeep-bridge — B0 (prova): login no iCloud e leitura de Notas, Lembretes, Fotos e Drive
//! com o motor do Skykeep, sem alterar as crates dele.
//!
//! Comandos:
//!   skykeep-bridge login   SRP + 2FA no terminal; guarda só a sessão e o trust token (D21:
//!                          a senha NÃO fica guardada — o crate a guarda por padrão, e este
//!                          binário a apaga do arquivo logo depois do login).
//!   skykeep-bridge status  diz se a sessão guardada ainda vale, sem pedir nada à Apple além
//!                          da conferência da própria sessão.
//!   skykeep-bridge sync    uma passada SÓ DE LEITURA de Notas, Lembretes e Fotos (o mesmo
//!                          `quince_sync::pass::run` do app) e da raiz do Drive; imprime contagens.
//!
//! Estado em `BRIDGE_STATE` (padrão `/state`): pasta 0700, arquivos 0600. Nunca imprime token,
//! senha nem conteúdo de nota/lembrete/foto — só contagens.
//!
//!   skykeep-bridge serve   B1: API HTTP interna para o cliente (login com 2FA e estado da
//!                          sessão); ver `server.rs`. Exige `BRIDGE_TOKEN`.
//!
//! O que escreve no iCloud (só pelo `serve`, nunca pelos comandos de terminal acima):
//!   - Lembretes (`reminders_write`): grava na fila do motor; quem envia é o agendador.
//!   - Drive (`drive_write`): nova pasta, renomear, mover, apagar para os Apagados recentemente
//!     e recuperar, direto na Apple e só na versão que a tela mostrou; envio de arquivo. Sem
//!     exclusão definitiva.

use anyhow::{bail, Context, Result};
use quince_auth::{Client, Endpoints, Kept, SignInOutcome, Store};
use quince_sync::pass::{self, Ctx, NoHooks};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::time::Instant;

mod drive_api;
mod drive_write;
mod notes_api;
mod notes_write;
mod photo_cache;
mod photos_api;
mod reminders_api;
mod reminders_write;
mod server;
mod sync;

fn state_dir() -> PathBuf {
    match std::env::var("BRIDGE_STATE") {
        Ok(v) => PathBuf::from(v),
        // O padrão /state é o do contêiner Linux; fora dele não existe pasta que sirva de padrão.
        #[cfg(target_os = "linux")]
        Err(_) => PathBuf::from("/state"),
        #[cfg(not(target_os = "linux"))]
        Err(_) => {
            eprintln!("skykeep-bridge: a variável BRIDGE_STATE é obrigatória neste sistema (pasta do estado).");
            std::process::exit(2);
        }
    }
}

/// Pasta e arquivos só do dono: o `Store::file` do crate grava com `std::fs::write`
/// (permissão da umask), então a umask fecha antes de qualquer escrita.
/// No Windows não há bits de modo: a proteção é a ACL da pasta onde o estado mora, então
/// `BRIDGE_STATE` deve apontar para dentro do perfil do usuário (ex.: %LOCALAPPDATA%).
fn lock_down(dir: &Path) -> Result<()> {
    #[cfg(unix)]
    unsafe {
        libc::umask(0o077);
    }
    std::fs::create_dir_all(dir)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))?;
    }
    Ok(())
}

fn client(dir: &Path) -> Result<Client> {
    Ok(Client::with(dir, Endpoints::default(), Store::file(dir)?)?)
}

fn prompt(label: &str) -> Result<String> {
    print!("{label}");
    std::io::stdout().flush()?;
    let mut s = String::new();
    std::io::stdin().read_line(&mut s)?;
    Ok(s.trim().to_string())
}

/// D21: apaga a senha que o motor guarda à parte. Desde a 0.1.60 ele tira a senha que acabou
/// de valer do `session.json` e a grava num arquivo próprio ao lado, para reentrar sozinho quando
/// a sessão vence; este serviço não guarda senha, então esse arquivo sai. Devolve se havia uma.
fn forget_kept_password(dir: &Path) -> Result<bool> {
    let store = Store::file(dir)?;
    let had = matches!(store.kept_password(), Ok(Some(_)));
    store
        .forget_password()
        .map_err(|e| anyhow::anyhow!("a senha guardada pelo motor não pôde ser apagada: {e:?}"))?;
    Ok(had)
}

/// D21: tira a senha (e só ela) do estado: o arquivo próprio do motor e o campo do arquivo de
/// sessão. O cliente já foi descartado, então nada em memória a grava de volta.
fn forget_password(dir: &Path) -> Result<bool> {
    // Primeiro o arquivo da senha: se a sessão não puder ser regravada, ela já não está no disco.
    let kept = forget_kept_password(dir)?;
    let path = dir.join("session.json");
    let raw = std::fs::read_to_string(&path).context("session.json não encontrado")?;
    let mut v: serde_json::Value = serde_json::from_str(&raw)?;
    let had = v.get("password").map(|p| !p.is_null()).unwrap_or(false);
    if let Some(o) = v.as_object_mut() {
        o.insert("password".into(), serde_json::Value::Null);
        // Sem isto o motor procuraria, a cada sessão vencida, uma senha que não existe mais.
        o.insert("password_kept".into(), serde_json::Value::Bool(false));
    }
    let tmp = dir.join(".session.json.tmp");
    std::fs::write(&tmp, serde_json::to_vec(&v)?)?;
    std::fs::rename(&tmp, &path)?;
    Ok(had || kept)
}

async fn login(dir: &Path) -> Result<()> {
    let mut c = client(dir)?;
    if c.has_stored_session() && c.resume().await? {
        println!("Sessão guardada ainda vale — nada a fazer.");
        return Ok(());
    }
    let apple_id = match std::env::var("APPLE_ID") {
        Ok(v) if !v.is_empty() => v,
        _ => prompt("Apple ID: ")?,
    };
    let password = rpassword::prompt_password("Senha (não aparece e não fica guardada): ")?;
    println!("Entrando por SRP…");
    match c.sign_in(&apple_id, &password).await? {
        SignInOutcome::Complete => println!("Entrou; a Apple já confiava nesta instalação."),
        SignInOutcome::NeedsTwoFactor => {
            let opts = c.two_factor_options().await?;
            println!(
                "A Apple mandou o código para {} aparelho(s) confiável(is).",
                opts.trusted_device_count
            );
            if opts.too_many_codes_sent {
                println!("Atenção: a Apple está limitando códigos novos; espere alguns minutos.");
            }
            for (i, p) in opts.phones.iter().enumerate() {
                println!("  [{}] mandar SMS para {}", i + 1, p.masked_number);
            }
            println!("Digite o código de 6 dígitos, `r` para reenviar ao aparelho ou o número do telefone para SMS.");
            let mut sms: Option<u64> = None;
            loop {
                let a = prompt("Código: ")?;
                if a.eq_ignore_ascii_case("r") {
                    c.resend_to_devices().await?;
                    println!("reenviado");
                    continue;
                }
                if a.len() <= 2 {
                    if let Ok(n) = a.parse::<usize>() {
                        if n >= 1 && n <= opts.phones.len() {
                            let p = &opts.phones[n - 1];
                            c.send_sms(p.id).await?;
                            sms = Some(p.id);
                            println!("SMS enviado para {}", p.masked_number);
                            continue;
                        }
                    }
                }
                if a.len() != 6 || !a.chars().all(|ch| ch.is_ascii_digit()) {
                    println!("não é um código de 6 dígitos");
                    continue;
                }
                let r = match sms {
                    Some(id) => c.submit_sms_code(id, &a).await,
                    None => c.submit_two_factor(&a).await,
                };
                match r {
                    Ok(()) => break,
                    Err(e) => println!("recusado: {e}"),
                }
            }
        }
    }
    let s = c.session();
    println!(
        "Sessão: trust token {}, session token {}.",
        if s.trust_token.is_some() { "guardado" } else { "AUSENTE" },
        if s.session_token.is_some() { "guardado" } else { "AUSENTE" }
    );
    let missing = c.data_access_missing();
    if !missing.is_empty() {
        println!("Serviços retidos pela Proteção Avançada: {missing:?}");
    }
    drop(c);
    drop(password);
    let had = forget_password(dir)?;
    println!(
        "Senha {} do arquivo de sessão (D21).",
        if had { "apagada" } else { "não estava" }
    );
    Ok(())
}

/// A sessão guardada, viva ou não. Sem senha guardada, uma sessão vencida exige `login`.
async fn alive(c: &mut Client) -> Result<()> {
    match c.ensure_session().await {
        Kept::Alive => Ok(()),
        other => bail!("sessão não está viva ({other:?}); rode `skykeep-bridge login`"),
    }
}

async fn status(dir: &Path) -> Result<()> {
    let mut c = client(dir)?;
    if !c.has_stored_session() {
        bail!("nenhuma sessão guardada; rode `skykeep-bridge login`");
    }
    alive(&mut c).await?;
    println!("Sessão viva. Retidos pela ADP: {:?}", c.data_access_missing());
    Ok(())
}

async fn sync(dir: &Path) -> Result<()> {
    let mut c = client(dir)?;
    alive(&mut c).await?;
    let params = c.service_params();
    let account = quince_sync::queue::asked_as(&params).context("sessão sem conta")?;
    let session = c.session().clone();
    let http = c.http().clone();

    // Uma biblioteca por conta, como o app do celular (`library_for`), marcada com a conta.
    let (data, lib_dir) = sync::open_library(dir, &account)?;
    let hooks = NoHooks;
    let ctx = Ctx::new(
        http.clone(),
        params.clone(),
        session.service_url("ckdatabasews"),
        c.data_access_missing(),
        &hooks,
    );

    for service in [pass::NOTES, pass::REMINDERS, pass::PHOTOS] {
        let (r, rounds, took) = sync::run_rounds(service, &ctx, &data, || true).await;
        println!(
            "{:<10} {:?} em {:.1}s, {} rodada(s): {}",
            r.label,
            r.outcome,
            took.as_secs_f64(),
            rounds,
            r.detail.clone().unwrap_or_default()
        );
    }

    // Drive: só a raiz, lida e guardada (sem descer em pastas nem baixar arquivo).
    match session.service_url("drivews") {
        None => println!("Drive      não oferecido para a conta"),
        Some(drivews) => {
            let t = Instant::now();
            match quince_icloud::drive::fetch_folder(
                &http,
                &drivews,
                params.clone(),
                quince_core::drive::ROOT,
            )
            .await
            {
                Err(e) => println!("Drive      Failed: {e}"),
                Ok(items) => {
                    let mut l = data.lock().await;
                    quince_icloud::drive::store_folder(&mut l, quince_core::drive::ROOT, &items)?;
                    println!(
                        "Drive      Ok em {:.1}s: {} item(ns) na raiz",
                        t.elapsed().as_secs_f64(),
                        items.len()
                    );
                }
            }
            if let Ok(s) = quince_icloud::drive::storage(&http, c.setup_url(), params.clone()).await {
                println!(
                    "iCloud     {:.1} GB usados de {:.1} GB",
                    s.used_bytes as f64 / 1e9,
                    s.total_bytes as f64 / 1e9
                );
            }
        }
    }

    // Contagens da cópia local, para comparar com o iPhone.
    let l = data.lock().await;
    let (notes, folders) = l.note_counts()?;
    println!("\n== Contagens locais (compare com o iPhone)");
    println!("Notas       {notes} em {} pasta(s)", folders.len());
    let rc = l.reminder_counts(i64::MAX)?;
    println!(
        "Lembretes   {} a fazer, {} concluídos, {} lista(s)",
        rc.all,
        rc.completed,
        rc.lists.len()
    );
    for (view, n) in l.photo_counts()? {
        println!("Fotos       {view:?}: {n}");
    }
    drop(l);
    println!("\nBiblioteca: {}", lib_dir.display());
    Ok(())
}

fn main() -> Result<()> {
    reminders_api::export_process_tz();
    tokio::runtime::Builder::new_multi_thread().enable_all().build()?.block_on(run())
}

async fn run() -> Result<()> {
    let dir = state_dir();
    lock_down(&dir)?;
    match std::env::args().nth(1).as_deref() {
        Some("login") => login(&dir).await,
        Some("status") => status(&dir).await,
        Some("sync") => sync(&dir).await,
        Some("serve") => server::serve(&dir).await,
        _ => bail!("uso: skykeep-bridge <login|status|sync|serve>"),
    }
}
