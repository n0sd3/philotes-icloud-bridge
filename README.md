# philotes-icloud-bridge

Um serviço HTTP pequeno que dá a **um** programa cliente acesso aos dados do iCloud de **uma**
pessoa: login com código de dois fatores, Notas, Lembretes, Fotos e iCloud Drive (leitura e
algumas escritas). Foi feito para ser a "ponte do iCloud" do
[Philotes](https://github.com/n0sd3/philotes), um CRM pessoal auto-hospedado, mas fala só HTTP
e qualquer cliente que siga a API abaixo pode usá-lo.

O binário e a crate se chamam `skykeep-bridge` porque o serviço é construído sobre o motor do
[Skykeep](https://github.com/YashwanthKamireddi/Skykeep) (as crates `quince-*`). Este projeto
**não é afiliado** ao Skykeep, à Apple nem a ninguém.

## O que é e o que não é

- **Não oficial.** A Apple não oferece API para Notas, Lembretes, Fotos e Drive. O motor do
  Skykeep usa as interfaces web privadas que o site icloud.com usa. Quando a Apple as mudar, o
  serviço pode parar de funcionar sem aviso, até o motor ser atualizado.
- **Uma pessoa, uma Conta Apple.** Uma instalação guarda uma sessão só. Não é multiusuário.
- **Não é um cliente de iCloud completo.** Calendário e Contatos não são lidos (o `/status` só
  diz se a conta os oferece). Com a Proteção Avançada de Dados, os serviços que a Apple retém
  aparecem em `advancedProtectionWaiting` e o passe deles termina como `paused`.
- **Nada se apaga em definitivo na Apple.** Apagar nota, lembrete ou item do Drive sempre manda
  para os Apagados Recentemente.
- As crates `quince-*` entram **sem alteração**, presas num commit do upstream (ver "Licença").

## Riscos: leia antes de instalar

- **A senha da Conta Apple passa por este serviço.** Ela chega uma vez, no corpo de
  `POST /login` (ou digitada no terminal pelo comando `login`), e é usada pelo motor no login
  SRP com a Apple. **O motor, por conta própria, guardaria a senha no disco**: quando o login dá
  certo ele a grava, sem criptografia, num arquivo próprio ao lado da sessão (`apple-password`),
  para entrar de novo sozinho quando a sessão vence. Este serviço não guarda senha: logo depois
  do login ele apaga esse arquivo, zera o campo da senha e a marca "senha guardada" do
  `session.json` e reabre o cliente a partir do disco. Faz o mesmo toda vez que sobe, para o
  caso de uma versão anterior ter deixado a senha lá. É um apagamento comum de arquivo, não um
  apagamento seguro do disco, e a memória já usada pelo processo não é zerada. Enquanto o
  código de dois fatores não chega, a senha fica na memória por até 15 minutos; o login
  abandonado é descartado. Se o serviço não conseguir apagar a senha, ele desfaz o login (apaga
  a sessão); se não conseguir reabrir o cliente, o processo sai com código 70 em vez de
  continuar. A senha nunca vai para log nem para resposta, e um corpo JSON inválido é recusado
  sem eco.
- **O que fica no disco**, na pasta de estado (`BRIDGE_STATE`, modo 0700; arquivos com umask
  077), **sem criptografia**:
  - os arquivos do motor: `session.json` (o Apple ID e os tokens da sessão e de confiança do
    aparelho), `cookies.json` (os cookies da sessão, "lacrados" com uma chave que fica no
    arquivo `cookie-key` ao lado, ou seja, sem proteção contra quem tem a pasta) e
    `cooldown.json` (um resumo SHA-256 do Apple ID). Quem tiver esses arquivos entra na conta
    sem senha enquanto a sessão valer. O motor só oferece o chaveiro do sistema ou arquivo
    comum; num contêiner não há chaveiro, então é arquivo comum. **A documentação do próprio
    motor diz que esse armazenamento em arquivo é só para testes e que não deve ser usado com
    contas reais, porque grava os tokens em claro.** Este serviço o usa mesmo assim; a proteção
    é a da pasta (modo 0700) e a do disco onde ela está. Pese isso antes de usar;
  - `owner`: o id do dono (ver "O dono");
  - `libraries/<conta>/library.db`: a cópia local em SQLite, com o texto das notas, os
    lembretes, os dados das fotos (sem as imagens) e as pastas do Drive já abertas;
  - `photo-cache/`: miniaturas de fotos (até `SKYKEEP_THUMB_CACHE_MB`);
  - `sync-state.json` (estado do agendador, sem dado pessoal) e `session-watch.log` (uma linha
    a cada 30 minutos com o estado da sessão);
  - `drive-upload/`: arquivos em trânsito durante um envio, apagados ao fim do pedido e na
    subida do processo.

  Proteja essa pasta como protegeria a própria conta: disco criptografado, backup cifrado ou
  nenhum backup.
- **A sessão expira.** Segundo a documentação do motor, a Apple mantém a sessão web por dias,
  não meses. Como a senha não fica guardada, o serviço não reentra sozinho: o `/status` passa a
  `needs_sign_in` e é preciso fazer o login de novo, com a senha. Enquanto a Apple ainda confiar no aparelho, o login novo costuma não
  pedir código. O serviço confere a sessão a cada 30 minutos e no `/status` (com cache de 5
  minutos); com a sessão caída, o sync para, as leituras continuam servindo a cópia local e o
  que precisa da Apple responde `not_connected`.
- **Quem tem o token e alcança a porta lê a conta inteira** (e cria, edita e apaga). Ligue o
  serviço só em `127.0.0.1` ou numa rede privada (a rede interna do Docker, por exemplo). **Nunca
  o exponha na internet**, nem atrás de proxy público. Use um token longo e aleatório. O HTTP é
  simples, sem TLS: fora de uma rede privada o token e a senha da Apple viajariam em claro.
- **Um cliente só.** O primeiro id que fizer login vira o dono, e qualquer outro id é recusado.
  Use uma instalação por cliente.

## Requisitos

- Linux. Docker (recomendado) ou o Rust indicado em `rust-toolchain.toml` (1.98.1) com
  `libdbus-1-dev` e `pkg-config` (Debian/Ubuntu: `apt install libdbus-1-dev pkg-config`).
- Rede durante a compilação: as dependências vêm do crates.io e as crates `quince-*` do GitHub.
- **Linux é a plataforma testada.** Compilações para Windows (x64) e macOS (arm64 e x64) são
  tentadas pela CI (`.github/workflows/build.yml`), mas ainda não foram testadas em uso real. Em
  ambos `BRIDGE_STATE` é obrigatório (o padrão `/state` só vale no Linux). Detalhes, riscos e um
  roteiro para quem quiser testar: [docs/PORTING.md](docs/PORTING.md). No Linux o crate `keyring`
  do motor liga a `libdbus` no binário, por isso o pacote acima.

## Compilar

Com Docker (dois estágios; a imagem final só tem o binário sobre `debian:bookworm-slim`, roda
como o usuário 10002 e não leva o registro do cargo nem o `target`):

```sh
docker build -f docker/Dockerfile -t skykeep-bridge:local .
# o mesmo, rodando os testes antes:
docker build -f docker/Dockerfile --build-arg RUN_TESTS=1 -t skykeep-bridge:local .
# atalho, com RUN_TESTS=1, BUILD_JOBS=<n> (limita o cargo) e BRIDGE_IMAGE=<nome> opcionais:
scripts/build.sh
```

Sem Docker:

```sh
cargo build --release --locked      # binário em target/release/skykeep-bridge
```

## Rodar

### O token

O `BRIDGE_TOKEN` precisa de pelo menos 32 caracteres; sem ele o `serve` não sobe. Gere um
aleatório (funciona em Linux e macOS, sem programas extras):

```sh
head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n'; echo
```

Guarde o valor num gerenciador de senhas ou num `.env` fora do Git. O mesmo valor vai para o
cliente.

### Com Docker Compose

`docker-compose.example.yml` é um exemplo completo (volume nomeado para o estado, token vindo do
ambiente, porta só em `127.0.0.1`):

```sh
cp docker-compose.example.yml docker-compose.yml
export BRIDGE_TOKEN="$(head -c 32 /dev/urandom | od -An -tx1 | tr -d ' \n')"
docker compose up -d --build
curl -s http://127.0.0.1:8080/health
```

A imagem já cria `/state` com dono 10002 e modo 0700, e um volume nomeado herda isso. Se usar
uma pasta do host (bind mount), ajuste antes: `sudo chown 10002:10002 <pasta> && sudo chmod 700
<pasta>`, ou o serviço não consegue gravar a sessão.

### Sem Docker

```sh
mkdir -p ./state
BRIDGE_STATE=./state BRIDGE_LISTEN=127.0.0.1:8080 BRIDGE_TOKEN=<token> \
  target/release/skykeep-bridge serve
```

O padrão de `BRIDGE_STATE` é `/state` e o de `BRIDGE_LISTEN` é `0.0.0.0:8080` (pensados para o
contêiner): fora dele, defina os dois.

### Variáveis de ambiente

| Variável | Padrão | Uso |
|---|---|---|
| `BRIDGE_TOKEN` | (obrigatória no `serve`) | Token das rotas protegidas, mínimo 32 caracteres. Comparado em tempo constante. |
| `BRIDGE_LISTEN` | `0.0.0.0:8080` | Endereço e porta do HTTP. |
| `BRIDGE_STATE` | `/state` | Pasta de estado (criada com modo 0700). |
| `BRIDGE_OWNER` | (nenhum) | Dá dono a uma sessão feita pela linha de comando (ver "O dono"). Só dígitos, até 18. Só vale na subida, se a sessão tiver tokens e ainda não houver dono; um dono já gravado nunca é trocado. Tire a variável depois. |
| `APPLE_ID` | (pergunta) | Só para o comando `login` no terminal. |
| `SKYKEEP_SYNC_INTERVAL` | `900` | Segundos entre passes do agendador; mínimo 300 (valor menor vira 300). |
| `SKYKEEP_TZ` | `America/Sao_Paulo` | Fuso do "hoje" dos Lembretes e do `month` das Fotos. Aceita `America/Sao_Paulo` (-03:00), `UTC`, `Etc/UTC`, `Z` ou um deslocamento fixo `±HH:MM` (ou `±HHMM`). Outro nome de fuso não é interpretado (o serviço não lê banco de fusos): cai no padrão, com aviso no log. Sem horário de verão. |
| `TZ` | derivado de `SKYKEEP_TZ` | Se não estiver definido, o processo o define a partir de `SKYKEEP_TZ` (o motor lê lembretes sem fuso no fuso do sistema). Um `TZ` definido é respeitado; se divergir, o log avisa. |
| `SKYKEEP_DEFAULT_LIST` | (primeira lista ativa) | Id da lista de Lembretes marcada `isDefault` (o motor não sabe qual é a padrão da Apple). |
| `SKYKEEP_THUMB_CACHE_MB` | `512` | Teto do cache de miniaturas em MB; `0` desliga o cache. |

### Comandos

| Comando | O que faz |
|---|---|
| `skykeep-bridge serve` | O serviço HTTP (padrão da imagem). |
| `skykeep-bridge login` | Login no terminal (SRP + código de dois fatores); guarda a sessão sem a senha. |
| `skykeep-bridge status` | Diz se a sessão guardada ainda vale. |
| `skykeep-bridge sync` | Um passe de leitura de Notas, Lembretes e Fotos e da raiz do Drive; imprime só contagens. |

Os três últimos servem para diagnóstico e **não devem rodar com o `serve` ligado** sobre a mesma
pasta de estado (os dois processos disputariam o arquivo de sessão). Com Compose:
`docker compose stop icloud-bridge && docker compose run --rm -it icloud-bridge status`
(com `BRIDGE_TOKEN` definido no terminal, como na subida).
O caminho normal de login é pela API (`POST /login`), feito pelo cliente.

### O dono

Toda rota protegida exige o cabeçalho `X-Company-Id`. O nome vem de uma versão anterior com
vários clientes; aqui ele é **o id do dono**: o primeiro id que completa o login vira o dono do
estado (arquivo `owner`), e qualquer outro id recebe 403 `not_owner`. O valor tem de ser só
dígitos, de 1 a 18; outro valor dá 400 `missing_company`. O cliente deve mandar sempre o mesmo
número. `POST /logout` esquece o dono.

Uma sessão criada pelo comando `login` não tem dono, e fica fechada para todos (403
`owner_unknown`) até o serviço subir uma vez com `BRIDGE_OWNER=<id do cliente>`.

## Ligar a um cliente (Philotes)

1. Suba o bridge numa rede que o cliente alcance. Com o Philotes em Docker, ponha o bridge na
   mesma rede dele (o bloco comentado `networks` do `docker-compose.example.yml`) e o
   endereço fica `http://icloud-bridge:8080`, sem publicar porta nenhuma.
2. No cliente, informe o endereço e o `BRIDGE_TOKEN`. No Philotes isso fica em Conexões,
   "Lembretes, Notas, Arquivos e Fotos da Apple"; o Philotes manda `X-Company-Id: 999999`
   (se a sessão foi criada pelo comando `login`, suba o bridge uma vez com
   `BRIDGE_OWNER=999999`).
3. Faça o login com a Conta Apple pelo cliente (ele chama `POST /login` e `POST /login/code`).
4. O primeiro passe de cada serviço leva de segundos a muitos minutos (Fotos é o mais longo).
   Até ele terminar, as rotas daquele serviço respondem 409 `not_synced`.

## API HTTP

Tudo em JSON. Toda rota, menos `/health`, exige `Authorization: Bearer <BRIDGE_TOKEN>` (o
prefixo `Bearer ` com essa grafia) e `X-Company-Id`. Ids que vêm da Apple podem ter `/` (os de
lembrete são `Reminder/<UUID>`): no caminho da URL, codifique como `%2F`.

**Erros** das rotas têm a forma `{"error": "<código>", "detail": "<texto>"}`. A exceção: um caminho que não existe ou um método errado respondem 404 ou 405 com corpo vazio, antes de o token ser conferido. O cliente deve decidir
pelo `error`; `detail` costuma vir vazio e, nos erros de login, traz a frase da Apple em inglês
(não mostre ao usuário sem tratar). Códigos comuns a quase todas as rotas:

| Status | `error` | Significado |
|---|---|---|
| 401 | `bad_token` | Token ausente ou errado. |
| 400 | `missing_company` | `X-Company-Id` ausente ou não numérico. |
| 403 | `not_owner`, `owner_unknown` | Outro id é o dono; sessão sem dono (ver "O dono"). |
| 400 | `bad_body`, `bad_query`, `bad_id`, `bad_cursor` | Corpo, consulta, id ou cursor inválido. |
| 416 | `bad_range` | Nos downloads: `Range` mal formado ou com várias faixas. |
| 409 | `not_connected` | A sessão não está `alive` (login pendente, vencida, sem dono). |
| 409 | `not_synced` | O primeiro passe do serviço ainda não terminou, ou houve logout no meio do pedido. |
| 409 | `paused` | A Apple pede aprovação num aparelho (Proteção Avançada). |
| 404 | `not_found` | Não existe (ou está escondido/apagado). |
| 503 | `not_offered` | A conta não oferece o serviço. |
| 502/504/503 | `apple_error`, `apple_unreachable`, `apple_timeout`, `apple_busy` | A Apple falhou, não respondeu ou pediu espera. |
| 503 | `store_failed` | Falha ao gravar a cópia local. |
| 500 | `internal` | Erro interno. |

### Sessão

| Método e caminho | Uso |
|---|---|
| `GET /health` | Aberta, sem token: `{ok: true, version}`. |
| `GET /status` | `{state, owner, accountName, awaitingCode, advancedProtectionWaiting, lastCheckAt, services:{notes,reminders,photos,drive,calendar,contacts}}`. `state`: `alive`, `away` (Apple fora do ar ou pedindo espera), `needs_code`, `needs_sign_in`, `signed_out`, `awaiting_code`. Com um login pela metade, não confere a sessão com a Apple. |
| `POST /login` | `{appleId, password}` → `{state:"alive"}` ou `{state:"awaiting_code", trustedDevices, tooManyCodes, securityKey, phones:[{id, masked}]}`. Um `POST /login` com login pendente recomeça do zero. |
| `POST /login/resend` | Reenvia o código aos aparelhos confiáveis. `{ok:true}`. |
| `POST /login/sms` | `{phoneId}`: manda o código por SMS para esse telefone. |
| `POST /login/code` | `{code, phoneId?}` (6 dígitos; `phoneId` se o código veio por SMS) → `{state:"alive"}`. Código errado mantém o login aberto até o prazo de 15 min. |
| `POST /logout` | Encerra a sessão, esquece o dono, para o passe em curso e apaga a cópia local (`libraries/`) e o cache de miniaturas. `{state:"signed_out"}`. Lembretes ainda na fila de envio se perdem. Os arquivos de sessão, cookies e chave do motor saem; `cooldown.json` fica. |

Erros próprios do login: 400 `missing_fields`, 400 `bad_code_format`, 409 `already_signed_in`
(a sessão está `alive`/`away`: faça logout antes; uma senha errada derrubaria a sessão boa),
409 `no_login` (código, reenvio ou SMS sem login pendente), 401 `bad_credentials`, 401
`bad_code`, 403 `account_locked`, 409 `code_again`, 409 `repair_needed`, 429 `cooling_down`,
429 `rate_limited`, 503 `apple_unavailable`.

### Sincronização

O agendador roda `notes`, `reminders`, `drive` (só a raiz) e `photos` (só os dados das fotos,
nunca as imagens), um por vez, a cada `SKYKEEP_SYNC_INTERVAL`. Só roda com a sessão `alive`;
fora disso olha de novo em 1 minuto. Falha dobra o intervalo até 6 horas; um passe bom zera.

| Método e caminho | Uso |
|---|---|
| `GET /sync/status` | `{services:[{service, lastOkAt, lastErrorAt, lastError, running, nextAt, counts}]}`. `lastError`: `failed`, `paused`, `preparing`, `unavailable`. `counts`: `{notes,folders}`, `{reminders,lists}`, `{rootItems}` ou `{photos,albums}`; `null` sem cópia local. Em `reminders`, também `outbox:{pending, retrying, refusedCount, refused:[{id,kind,reason,at}]}` (até 20). |
| `POST /sync` | `{service}` (`notes`, `reminders`, `drive`, `photos`): adianta o próximo passe. 202 `{ok, service}`; 400 `unknown_service`; 409 `not_connected`; 429 `rate_limited` se o mesmo serviço foi pedido há menos de 25 s. Em recuo por falhas, não adianta. |

Datas nas respostas: ISO-8601 em UTC. Listas paginadas: `limit` de 1 a 200 (padrão 50) e
`cursor` opaco; devolva o `nextCursor` como veio (`null` na última página). Nas Notas e nos
Lembretes o cursor é um deslocamento: um passe entre duas páginas pode repetir ou pular um item.

### Notas

| Método e caminho | Uso |
|---|---|
| `GET /notes/folders` | `[{id, name, count, isTrash, parentId}]`. |
| `GET /notes?folder=&q=&limit=&cursor=` | `{items:[{id, title, snippet, folderId, pinned, locked, modifiedAt, hasAttachments}], nextCursor}`. Sem `folder`: todas menos a lixeira. `q` (até 200 caracteres) busca palavras, sem acento. Fixadas primeiro, depois a mais recente. |
| `GET /notes/{id}` | O item mais `createdAt`, `body` (texto puro; `null` em nota trancada), `runs` (formatação), `editable` e `editableReason`. |
| `POST /notes` | `{id, folder?, body}`: cria nota de texto. `id` é um UUID em maiúsculas escolhido pelo cliente (repetir o pedido não duplica). Responde a nota como `GET /notes/{id}`. |
| `POST /notes/{id}/save` | `{base, baseRuns, body, runs, sent?}`: salva texto e formatação. `base` é o texto que o cliente leu; se a Apple mudou outro trecho, as duas edições se juntam (`merged:true`); o mesmo trecho dá 409 `note_conflict`. |
| `POST /notes/{id}/attach?name=&head=` | Corpo cru: `head` bytes de JSON `{base, at, attachments}` seguidos do arquivo (até 50 MB; o `head` até 2.000.000 de bytes). Põe o arquivo na nota na posição `at`. |
| `POST /notes/{id}/move` | `{folder}` → `{ok, folderId}`. |
| `POST /notes/{id}/trash` | Para os Apagados Recentemente. |
| `POST /notes/{id}/restore` | `{folder?}` (padrão: Notas) → `{ok, folderId}`. |
| `POST /notes/folders` | `{name}` (até 120 caracteres) → `{id, name}`. |
| `POST /notes/folders/{id}/rename` | `{name}` → `{id, name}`. |

As escritas vão à Apple dentro do pedido (prazo de 50 s; anexo, 70 s): o cliente deve esperar
mais que isso. Erros próprios: 409 `shared` (nota ou pasta compartilhada: só leitura),
`read_only`, `in_trash`, `not_in_trash`, `note_conflict`, `note_refused`, `attach_moved`,
`folder_name_taken`; 400 `bad_runs`, `bad_folder`, `bad_name`; 413 `too_large`; 503
`notes_busy` (outra escrita demorou; nada foi feito); 504 `note_unconfirmed` (a Apple não
respondeu e a releitura não confirma: confira antes de repetir).

### Lembretes

| Método e caminho | Uso |
|---|---|
| `GET /reminders/lists` | `[{id, name, color, count, isDefault, smart, sections:[{id,name}]}]`: listas ativas e depois as inteligentes personalizadas (`smart:true`). `count` = não concluídos. |
| `GET /reminders?list=&view=&q=&limit=&cursor=` | `{items:[{id, title, notes, due, allDay, flagged, priority, completed, completedAt, listId, sectionId, parentId, hasSubtasks}], nextCursor}`. `view`: `all` (pendentes, padrão), `today` (inclui atrasados), `scheduled`, `flagged`, `completed`. |
| `GET /reminders/{id}` | O item mais `subtasks`. |
| `GET /reminders/index` | `{account, syncedAt, complete, items:[{id, etag, listId}]}` dos lembretes de topo. Nunca dá erro por falta de dados: responde `complete:false`, e com `complete:false` o cliente não deve concluir que algo foi apagado. |
| `GET /reminders/batch?ids=a,b` | Até 100 ids (mais: 400 `too_many_ids`) → `{items:[{id, listId, title, notes, dueAt, allDay, priority, completed, completedAt, recurring, etag}], missing}`. |
| `POST /reminders` | `{listId, title, notes?, dueAt?, allDay?, priority?, clientRef}` → `{id, etag}`. `clientRef` (`[A-Za-z0-9._:-]`, até 128) torna o pedido idempotente; se o lembrete daquele `clientRef` foi apagado, 410 `gone`. |
| `PATCH /reminders/{id}` | `{title?, notes?, dueAt?, allDay?, priority?, completed?, listId?, baseEtag?}` (`null` em `notes`/`dueAt` limpa) → `{etag}`. `baseEtag` diferente do atual: 409 `conflict`, com o etag atual em `detail`. Concluir um lembrete que repete responde `{etag, advanced:true, dueAt}`. |
| `DELETE /reminders/{id}` | `{deleted:true}` (vai para os Apagados Recentemente). |

`dueAt` é `AAAA-MM-DD` (dia inteiro) ou RFC 3339. `priority` vai de 0 a 9 na escala da Apple
(0 nenhuma, 1 alta, 5 média, 9 baixa). O `etag` é um resumo opaco dos campos acima, não o da
Apple. As escritas só gravam na cópia local e na fila de envio; quem envia à Apple é o
agendador, logo em seguida. Erros próprios: 400 `bad_title`, `bad_notes`, `bad_due`,
`bad_priority`, `bad_list`, `bad_client_ref`; 404 `list_not_found`.

### Fotos (só leitura)

| Método e caminho | Uso |
|---|---|
| `GET /photos/counts` | `{all, favorites, videos, screenshots, albums:[{id,name,count}]}`. |
| `GET /photos?view=&month=&limit=&cursor=` | `{items:[{id, takenAt, kind, width, height, durationMs?, favorite}], nextCursor}`. `view`: `all`, `favorites`, `videos`, `screenshots`; `month`: `AAAA-MM` no fuso de `SKYKEEP_TZ`. Mais recentes primeiro. |
| `GET /photos/albums` | `{items:[{id, name, count}]}`. |
| `GET /photos/albums/{id}?limit=&cursor=` | Como `/photos`, na ordem do álbum. |
| `GET /photos/{id}/thumb?size=s\|m` | A miniatura (padrão `s`) com o tipo real e `Cache-Control: private, max-age=86400`; guardada no cache em disco. 404 `no_thumb`. |
| `GET /photos/{id}/full` | A foto em tamanho cheio como o iPhone mostra (a versão editada, se houver). Em fluxo, com `Range`. 404 `no_full`. |
| `GET /photos/{id}/original` | O arquivo original em fluxo, com `Range` (206/416) e `Content-Disposition: attachment`. 404 `no_original`. |

Foto escondida ou apagada não aparece e dá 404. Os endereços de download da Apple são
assinados e nunca aparecem em resposta nem log.

### iCloud Drive

| Método e caminho | Uso |
|---|---|
| `GET /drive/items?parent=root\|<id>` | `{items:[{id, name, kind, size, modifiedAt, ext, etag}], path:[{id,name}], stale?}`. Pastas primeiro. A pasta é buscada na Apple se nunca foi aberta ou se a cópia tem mais de 10 minutos; se a busca falhar e houver cópia, ela volta com `stale:true`. Sem paginação. |
| `GET /drive/items/{id}/download` | O arquivo em fluxo, com `Range`. HTML e SVG saem como `application/octet-stream`. |
| `GET /drive/storage` | `{usedBytes, totalBytes}`. |
| `GET /drive/recents` | `{items:[…, openedAt]}`: abertos por último (consulta viva à Apple). |
| `GET /drive/trash` | `{items:[…, expiresAt]}`: os Apagados Recentemente (consulta viva). |
| `POST /drive/folders` | `{parent?, name}` → `{item}`. |
| `POST /drive/items/{id}/rename` | `{etag, name}` → `{ok:true}`. |
| `POST /drive/items/{id}/move` | `{etag, destination}` → `{ok:true}`. |
| `POST /drive/items/{id}/trash` | `{etag}` → `{ok:true}` (Apagados Recentemente). |
| `POST /drive/trash/{id}/restore` | `{etag}` → `{ok:true}`. |
| `POST /drive/upload?parent=&name=` | Corpo cru, até 50.000.000 bytes → `{item}`. Nunca sobrescreve. |

As escritas mandam o `etag` que o cliente mostrou; se o item mudou desde então, 409 `changed`
e nada é feito. Elas vão à Apple dentro do pedido (prazo de 50 s; envio, 70 s): o cliente e
qualquer proxy no meio devem esperar mais que isso. Erros próprios: 400 `bad_name`,
`bad_destination`; 409 `name_taken`, `refused`, `unavailable`; 413 `too_large`; 503 `busy`; 504
`unconfirmed` (a Apple não respondeu e a releitura não mostra a escrita: confira antes de
repetir).

## Desenvolvimento

```sh
cargo test --release --locked
```

Os testes usam pastas temporárias e, no lugar da Apple, servidores HTTP falsos em `127.0.0.1`.
Os comentários do código estão em português e citam etapas do desenvolvimento:

| Rótulo | Significado |
|---|---|
| B0 | A prova pela linha de comando (`login`, `status`, `sync`). |
| B1 | O serviço HTTP: login, sessão, dono. |
| B2, B3, B4, B5 | Leitura de Notas, Lembretes, Fotos e Drive, com o agendador. |
| B3b | Escrita de Lembretes (fila de envio). |
| N1, N2 | Formatação das notas na leitura; escrita de Notas. |
| "Arquivos, etapa 1 e 2" | Escritas no Drive; envio de arquivo. |
| D21 | Decisão: a senha da Apple nunca fica guardada. |
| D22 | Decisão: uma conta por instalação. |

Para atualizar o motor, troque o `rev` das crates `quince-*` no `Cargo.toml` e rode
`cargo update -p quince-auth` (e as demais), depois os testes.

## Licença

GPL-3.0-only (arquivo `LICENSE`). O motor são as crates `quince-auth`, `quince-core`,
`quince-icloud` e `quince-sync` do [Skykeep](https://github.com/YashwanthKamireddi/Skykeep),
também GPL-3.0-only, usadas sem alteração, no commit
`90b79ee0c1d90aeb59ef334f0de900a71f6d0c84` (Skykeep 0.1.61), declarado no `Cargo.toml` (campo
`rev`) e no `Cargo.lock`; o código-fonte delas é o do repositório do Skykeep nesse commit.

Copyright (C) 2026 n0sd3. Este programa é software livre: você pode redistribuí-lo e
modificá-lo nos termos da GNU General Public License, versão 3. Ele é distribuído SEM NENHUMA
GARANTIA; veja o arquivo `LICENSE`.

## Problemas de segurança

Não abra issue pública. Use "Report a vulnerability", na aba Security deste repositório no
GitHub, para mandar o relato em particular.
