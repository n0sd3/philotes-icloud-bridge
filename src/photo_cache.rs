//! Cache de miniaturas em disco (B4).
//!
//! Fica em `<estado>/photo-cache` (pasta 0700, arquivos 0600) e é apagado inteiro no
//! `/logout`. O teto vem de `SKYKEEP_THUMB_CACHE_MB` (padrão 512; 0 desliga o cache); passou do
//! teto, saem as miniaturas usadas há mais tempo (LRU por um contador lógico em memória; na
//! subida a ordem inicial vem do mtime dos arquivos).
//!
//! O mutex guarda só a contabilidade (índice, total, LRU) e o `rename`; a leitura e a escrita
//! do conteúdo ficam fora dele. A escrita é `.tmp-N` (0600, sem fsync: é cache) + `rename`: um
//! leitor nunca vê arquivo pela metade. `put` pergunta, sob o mutex, antes de criar a pasta e
//! antes do `rename`, se o pedido ainda vale (a época do `SyncBook` não mudou); o `/logout` sobe
//! a época e só depois pega o mutex para apagar a pasta, então uma miniatura baixada durante o
//! logout nunca reaparece no disco.

use std::collections::HashMap;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Mutex;

pub const DEFAULT_MB: u64 = 512;
const TMP_PREFIX: &str = ".tmp-";

/// `SKYKEEP_THUMB_CACHE_MB` em bytes (padrão 512 MB; valor inválido cai no padrão).
pub fn limit_from_env() -> u64 {
    let mb = std::env::var("SKYKEEP_THUMB_CACHE_MB")
        .ok()
        .and_then(|v| v.trim().parse::<u64>().ok())
        .unwrap_or(DEFAULT_MB);
    mb.saturating_mul(1 << 20)
}

struct Entry {
    size: u64,
    tick: u64,
}

#[derive(Default)]
struct Inner {
    root: Option<PathBuf>,
    entries: HashMap<String, Entry>,
    total: u64,
    tick: u64,
}

pub struct ThumbCache {
    limit: u64,
    inner: Mutex<Inner>,
    seq: AtomicU64,
}

impl Inner {
    /// Lê a pasta uma vez por raiz: sobras `.tmp-*` somem, o resto entra na ordem do mtime.
    fn load(&mut self, root: &Path) {
        if self.root.as_deref() == Some(root) {
            return;
        }
        self.entries.clear();
        self.total = 0;
        self.root = Some(root.to_path_buf());
        let Ok(dir) = std::fs::read_dir(root) else {
            return;
        };
        let mut found: Vec<(std::time::SystemTime, String, u64)> = Vec::new();
        for e in dir.flatten() {
            let name = e.file_name().to_string_lossy().into_owned();
            let Ok(meta) = e.metadata() else { continue };
            if name.starts_with(TMP_PREFIX) {
                let _ = std::fs::remove_file(e.path());
            } else if meta.is_file() {
                let at = meta.modified().unwrap_or(std::time::UNIX_EPOCH);
                found.push((at, name, meta.len()));
            }
        }
        found.sort();
        for (_, name, size) in found {
            self.tick += 1;
            self.total += size;
            self.entries.insert(name, Entry { size, tick: self.tick });
        }
    }

    fn forget(&mut self, name: &str) {
        if let Some(e) = self.entries.remove(name) {
            self.total = self.total.saturating_sub(e.size);
        }
    }
}

/// Nome de arquivo seguro: só o que o próprio código monta (hex, ponto, hífen).
fn plain(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with('.')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'.' || b == b'-' || b == b'_')
}

impl ThumbCache {
    pub fn new(limit: u64) -> Self {
        Self { limit, inner: Mutex::new(Inner::default()), seq: AtomicU64::new(0) }
    }

    pub fn from_env() -> Self {
        Self::new(limit_from_env())
    }

    fn guard(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|p| p.into_inner())
    }

    /// Os bytes guardados, e a miniatura passa a ser a mais recente. O arquivo é lido fora do
    /// mutex: ele só guarda a contabilidade.
    pub fn get(&self, root: &Path, name: &str) -> Option<Vec<u8>> {
        if !plain(name) {
            return None;
        }
        {
            let mut g = self.guard();
            g.load(root);
            if !g.entries.contains_key(name) {
                return None;
            }
        }
        let path = root.join(name);
        match std::fs::read(&path) {
            Ok(bytes) => {
                {
                    let mut g = self.guard();
                    g.tick += 1;
                    let tick = g.tick;
                    if let Some(e) = g.entries.get_mut(name) {
                        e.tick = tick;
                    }
                }
                // Para a ordem sobreviver a uma reinicialização (melhor esforço).
                if let Ok(f) = std::fs::OpenOptions::new().write(true).open(&path) {
                    let _ = f.set_modified(std::time::SystemTime::now());
                }
                Some(bytes)
            }
            Err(_) => {
                // Sumiu (outro pedido a descartou): só esquece se o arquivo não existe mesmo.
                if !path.exists() {
                    self.guard().forget(name);
                }
                None
            }
        }
    }

    /// Grava (tmp fora do mutex + rename sob ele) se `valid()` ainda for verdade em cada passo;
    /// descarta as mais antigas até caber no teto. Devolve se gravou. É cache: não há `fsync`.
    pub fn put(&self, root: &Path, name: &str, bytes: &[u8], valid: &dyn Fn() -> bool) -> bool {
        let size = bytes.len() as u64;
        if !plain(name) || self.limit == 0 || size > self.limit {
            return false;
        }
        // Passo 1, sob o mutex: o pedido ainda vale e a pasta existe. O `/logout` sobe a época
        // e só então espera pelo mutex para apagar tudo, então a pasta não renasce depois dele.
        {
            let mut g = self.guard();
            if !valid() {
                return false;
            }
            g.load(root);
            if !root.is_dir() {
                if std::fs::create_dir_all(root).is_err() {
                    return false;
                }
                #[cfg(unix)]
                {
                    use std::os::unix::fs::PermissionsExt;
                    let _ = std::fs::set_permissions(root, std::fs::Permissions::from_mode(0o700));
                }
            }
        }
        // Passo 2, sem mutex: o arquivo temporário (nome único; o contador não zera no logout).
        let tmp = root.join(format!("{TMP_PREFIX}{}", self.seq.fetch_add(1, Ordering::Relaxed)));
        let mut opts = std::fs::OpenOptions::new();
        opts.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            opts.mode(0o600);
        }
        let wrote = opts.open(&tmp).and_then(|mut f| f.write_all(bytes));
        if wrote.is_err() {
            let _ = std::fs::remove_file(&tmp);
            return false;
        }
        // Passo 3, sob o mutex: confere de novo, troca o arquivo e faz a contabilidade e o LRU.
        let mut g = self.guard();
        if !valid() || std::fs::rename(&tmp, root.join(name)).is_err() {
            let _ = std::fs::remove_file(&tmp);
            return false;
        }
        g.forget(name);
        g.tick += 1;
        let tick = g.tick;
        g.entries.insert(name.to_string(), Entry { size, tick });
        g.total += size;
        while g.total > self.limit {
            let oldest = g
                .entries
                .iter()
                .filter(|(n, _)| n.as_str() != name)
                .min_by_key(|(_, e)| e.tick)
                .map(|(n, _)| n.clone());
            let Some(victim) = oldest else { break };
            let _ = std::fs::remove_file(root.join(&victim));
            g.forget(&victim);
        }
        true
    }

    /// Apaga a pasta inteira (logout).
    pub fn clear(&self, root: &Path) {
        let mut g = self.guard();
        let _ = std::fs::remove_dir_all(root);
        *g = Inner::default();
    }

    #[cfg(test)]
    pub fn names(&self, root: &Path) -> Vec<String> {
        let mut g = self.guard();
        g.load(root);
        let mut v: Vec<String> = g.entries.keys().cloned().collect();
        v.sort();
        v
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn root(name: &str) -> PathBuf {
        let d = std::env::temp_dir().join(format!("bridge-cache-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&d);
        d.join("photo-cache")
    }

    fn files(root: &Path) -> Vec<String> {
        let mut v: Vec<String> = std::fs::read_dir(root)
            .map(|d| d.flatten().map(|e| e.file_name().to_string_lossy().into_owned()).collect())
            .unwrap_or_default();
        v.sort();
        v
    }

    #[test]
    fn evicts_the_least_recently_used_and_keeps_modes_private() {
        let r = root("lru");
        let c = ThumbCache::new(30);
        let yes = || true;
        assert!(c.put(&r, "a.s", &[1; 10], &yes));
        assert!(c.put(&r, "b.s", &[2; 10], &yes));
        assert!(c.put(&r, "c.s", &[3; 10], &yes));
        // `a` é lida: passa a ser a mais nova, então `b` é a próxima a sair.
        assert_eq!(c.get(&r, "a.s").unwrap(), vec![1; 10]);
        assert!(c.put(&r, "d.s", &[4; 10], &yes));
        assert_eq!(files(&r), ["a.s", "c.s", "d.s"]);
        assert!(c.get(&r, "b.s").is_none());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(std::fs::metadata(&r).unwrap().permissions().mode() & 0o777, 0o700);
            for f in files(&r) {
                assert_eq!(std::fs::metadata(r.join(f)).unwrap().permissions().mode() & 0o777, 0o600);
            }
        }
        // Maior que o teto inteiro: nem entra, e nada sai por causa dele.
        assert!(!c.put(&r, "big.s", &[9; 31], &yes));
        assert_eq!(files(&r), ["a.s", "c.s", "d.s"]);
    }

    #[test]
    fn a_stale_request_writes_nothing_and_clear_removes_everything() {
        let r = root("stale");
        let c = ThumbCache::new(1000);
        assert!(!c.put(&r, "a.s", &[1; 10], &|| false));
        assert!(!r.exists(), "nem a pasta nasce para um pedido vencido");
        assert!(c.put(&r, "a.s", &[1; 10], &|| true));
        c.clear(&r);
        assert!(!r.exists());
        assert!(c.get(&r, "a.s").is_none());
    }

    #[test]
    fn the_order_survives_a_restart_and_leftover_tmp_files_go() {
        let r = root("restart");
        {
            let c = ThumbCache::new(25);
            assert!(c.put(&r, "old.s", &[1; 10], &|| true));
            std::thread::sleep(std::time::Duration::from_millis(30));
            assert!(c.put(&r, "new.s", &[2; 10], &|| true));
            std::fs::write(r.join(".tmp-99"), b"meia").unwrap();
        }
        let c = ThumbCache::new(25);
        assert_eq!(c.names(&r), ["new.s", "old.s"]);
        assert!(!r.join(".tmp-99").exists());
        assert!(c.put(&r, "x.s", &[3; 10], &|| true));
        assert_eq!(files(&r), ["new.s", "x.s"]);
    }

    #[test]
    fn zero_disables_and_odd_names_are_refused() {
        let r = root("zero");
        assert!(!ThumbCache::new(0).put(&r, "a.s", &[1], &|| true));
        let c = ThumbCache::new(100);
        assert!(!c.put(&r, "../x", &[1], &|| true));
        assert!(!c.put(&r, ".hidden", &[1], &|| true));
        assert!(c.get(&r, "../x").is_none());
    }
}
