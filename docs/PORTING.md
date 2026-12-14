# Windows e macOS: o que foi feito e o que ainda ninguém viu funcionar

Estado: **Linux é a única plataforma testada.** Este texto foi escrito sem compilar nada para
Windows ou macOS; quem compila é a CI (`.github/workflows/build.yml`) e quem testa em uso real
é um voluntário. Onde há palpite, está escrito "palpite".

## O que foi feito (portões)

- Tudo que é só do Unix ficou atrás de `#[cfg(unix)]`: o `umask`, os modos 0600/0700 em
  arquivos e pastas (`main.rs`, `server.rs`, `sync.rs`, `photo_cache.rs`, `drive_write.rs`) e
  as conferências de modo nos testes (`sync.rs`, `photo_cache.rs`, `photos_api.rs`). No Linux e
  no macOS (que é Unix) nada mudou. No Windows os modos simplesmente não existem.
- `libc` agora é dependência só de `cfg(unix)` no `Cargo.toml`.
- `BRIDGE_STATE` sem valor: no Linux continua `/state`; no Windows e no macOS o programa
  recusa subir e diz que a variável é obrigatória.
- A linha `skykeep-bridge ouvindo em <endereço>` imprime o endereço de fato ligado, então
  `BRIDGE_LISTEN=127.0.0.1:0` deixa o sistema escolher a porta e o programa pai a lê.
- A CI compila e testa em Linux x64, Windows x64 (MSVC, CRT estática) e macOS arm64 e x64.

## O que NÃO está verificado até a CI rodar em cada sistema

Tudo acima. Nenhum compilador viu estas mudanças. Os testes também não rodaram fora do Linux.

## Riscos conhecidos, do mais provável ao menos

1. **macOS nunca foi compilado nem testado pelo motor** (o Skykeep só tem CI de Windows).
   Qualquer quebra no motor (`quince-*`) aparece só no primeiro build. O código do Keychain
   existe lá, mas sem teste.
2. **Windows não apaga arquivo aberto.** O `/logout` apaga `libraries/` e o cache de
   miniaturas e ignora o erro (`let _ =` em `server.rs`). O que o código fecha antes: espera os
   passes de sincronização acabarem (até 30 s, e a biblioteca de cada passe é solta no fim
   dele) e as leituras HTTP abrem e soltam o SQLite a cada pedido. Mas uma leitura que esteja
   no meio do pedido durante o logout não é esperada, e o bridge não usa
   `LibraryLock::forget_readers` do motor. Palpite: o caso é raro, mas, se acontecer no
   Windows, sobram arquivos da conta anterior sem aviso (o que fere a regra "a próxima empresa
   nunca lê os dados da anterior"). Não foi mudado porque não dá para testar aqui.
3. **Proteção da pasta de estado no Windows.** Sem os modos 0700/0600, a proteção é a ACL da
   pasta onde o estado mora. Por padrão, dentro do perfil do usuário (`%LOCALAPPDATA%`) só o
   dono, o SYSTEM e os administradores acessam; fora do perfil (por exemplo `C:\estado`) isso
   pode não valer. Por isso `BRIDGE_STATE` deve apontar para dentro do perfil.
4. **Sessão em texto puro.** O bridge usa `Store::file`, que grava `session.json` (token de
   confiança e cookies) sem cifrar. No servidor Linux em contêiner isso é aceitável; no
   desktop é fraco. A correção de verdade é usar `Store::keyring` no Windows e no macOS
   (Credential Manager e Keychain). Custo: o nome da entrada deriva da pasta de estado; no
   macOS um binário sem assinatura pode provocar pedido de permissão do Keychain; é código novo
   que ninguém testou aqui. Não foi feito.
5. **Fuso horário no Windows.** O bridge põe `TZ=<-03>3` para o motor concordar com
   `SKYKEEP_TZ`. A documentação do `jiff` diz que `TZ` vale em todas as plataformas; palpite:
   funciona no Windows, mas não foi confirmado que `TimeZone::system()` lê esse formato POSIX
   lá. Se os horários dos lembretes saírem deslocados, é aqui.
6. **Nomes de arquivo.** `drive_write::stage` grava o arquivo enviado com o nome vindo do
   cliente; nomes com `: ? * " < > |` falham no Windows (vira erro de gravação, não perda de
   dados). Não alterado.
7. Sem tratamento de sinal: Ctrl+C ou fechar o console mata o processo sem limpeza (os
   arquivos são trocados por `rename`, então um corte não os corrompe). Um programa pai no
   Windows deveria usar um Job Object para o filho morrer junto.

## Roteiro para quem tem Windows ou Mac

1. `cargo build --release --locked` (Rust do `rust-toolchain.toml`; no Windows, Visual Studio
   Build Tools com C++). Anote erros e avisos.
2. `cargo test --release --locked`. Anote os testes que falham.
3. Criar uma pasta dentro do seu perfil e subir:
   - Windows (PowerShell): `$env:BRIDGE_STATE="$env:LOCALAPPDATA\skykeep-bridge-teste"; $env:BRIDGE_TOKEN="<32+ caracteres>"; $env:BRIDGE_LISTEN="127.0.0.1:0"; .\skykeep-bridge.exe serve`
   - macOS: `BRIDGE_STATE=~/skykeep-bridge-teste BRIDGE_TOKEN=<32+ caracteres> BRIDGE_LISTEN=127.0.0.1:0 ./skykeep-bridge serve`
   Confira se a linha `skykeep-bridge ouvindo em 127.0.0.1:<porta>` mostra a porta real.
   Sem `BRIDGE_STATE` deve aparecer uma linha pedindo a variável e o programa sair.
4. `GET /health` na porta mostrada (veja o README para o cabeçalho de autorização).
5. Entrar com uma conta de teste da Apple (sem Proteção Avançada de Dados), esperar uma
   sincronização e ler Notas/Lembretes.
6. Sair (`/logout`) e conferir se `libraries\` (ou `libraries/`) sumiu da pasta de estado. No
   Windows, se sobrar algo, anote o que e se havia uma leitura em andamento.
7. Informar: sistema e versão, resultado de cada passo, texto exato dos erros.
