# stayConnect P2P — протокол

Все удалённые P2P, нотариальные и синхронизационные соединения используют HTTP поверх
TCP в Yggdrasil (`yggdrasil-lite/tcp_node`). Клиент принимает только Yggdrasil IPv6
адреса и порты; прямой LAN или публичный IP fallback отсутствует. Телефон поднимает
`tcp_node --connect-api 127.0.0.1:<C> --forward 7700 --open 7700`. Исходящий TCP-поток
открывается локальным connect API с Yggdrasil-адресом и портом в каждом запросе;
входящие подключения к overlay-порту 7700 попадают на локальный HTTP-сервер приложения
`127.0.0.1:7700`. Connect API слушает только loopback. Собственные локальные сервисы,
например локальный нотариус телефона, могут обращаться к loopback напрямую.
Linux-сервер публикует свой порт тем же Yggdrasil forwarding; его исходящие запросы
идут через локальный SOCKS5 bundled `tcp_node` (или через настроенный внешний Yggdrasil-узел).
Проброс публичных портов роутера не требуется.

Все тела — бинарные (`application/octet-stream`).

## Кодирование

| Тип | Кодирование |
|---|---|
| `u8/u16/u32/u64` | big-endian |
| `i32` | big-endian, дополнительный код |
| `uv` | беззнаковый LEB128 (varint) |
| `bytes` | `uv` длина + данные |
| `str` | `bytes` в UTF-8 |
| `K32`, `S64`, `A16`, `I16`, `H32` | фиксированные 32/64/16/16/32 байта: ключ, подпись, адрес Yggdrasil, id записи, хеш |

`CID = SHA-256(весь блок)`. Ключи подписи — Ed25519, ключи шифрования — X25519.

## Запись (`SCR1` / `SCR2`)

```
"SCR1" I16 id  u64 version  K32 owner
u8 flags (bit0 скрытая, bit1 есть координаты)  u8 security (0 WPA, 1 WEP, 2 OPEN)
str ssid  bytes bssid (0 или 6 байт)  i32 lat*1e7  i32 lon*1e7  u8 locSource
u64 takenAt  u32 price  u8 threshold
uv n  { K32 signKey  K32 boxKey  A16 ygg  u8 shareIndex } × n     -- хранители долей
bytes nonce(12)  bytes ciphertext
S64 sig    -- Ed25519(owner, всё до sig)
```

`SCR2` имеет те же поля, что `SCR1`, но после `bytes ciphertext` содержит
`bytes memberKey` — ключ данных, завернутый общим ключом участника (`info = "SCRM" ‖ id`).
Пароль, заметка и камера остаются в шифротексте и не передаются в открытом виде.

`ciphertext = AES-256-GCM(K, private, aad = "SCR1" ‖ id ‖ owner)`, где
`private = "SCP1" str password  str note  str camera`.
Подпись обязательна для приёма на телефоне и сервере; проверка членства в журнале — отдельный статус,
а не условие сохранения. Телефон хранит корректно подписанные блоки как `trusted` (автор найден в журнале)
или `pending` (журнал ещё неизвестен либо автор не найден). Pending-блоки реплицируются, но не попадают
в проверенный каталог и не доступны для продажи. При обновлении журнала телефон пересчитывает статус без
повторного скачивания. `SCM1` остаётся исключением: его подписывает одноразовый ключ, автор не проверяется.
Для одного `id` хранится максимальный `version`; сервер также проверяет подпись и неизменность владельца.

## Узел (`SCN1`)

```
"SCN1" K32 signKey  K32 boxKey  A16 ygg  u16 port  u8 flags (bit0 постоянный узел, bit1 сервер-нотариус)
u64 ts  S64 sig(signKey)
```
Запись старше 7 дней игнорируется.

## Доля ключа (`SCS1`) — схема Шамира k из n над GF(256)

```
"SCS1" I16 recordId  K32 owner  u8 index(1..255)  u8 threshold
bytes wrapped    -- wrap(share, guardian.boxKey, info = recordId‖index)
S64 sig(owner)
```

`wrap(m, pub, info)`: эфемерный X25519, `k = HKDF-SHA256(ikm = X25519(eph, pub),
salt = ephPub ‖ pub, info = "stayconnect share v1" ‖ info, 32)`,
результат `ephPub(32) ‖ nonce(12) ‖ AES-256-GCM(k, m, aad = info)`.

## Журнал нотариуса (`SCL1`)

```
"SCL1" u64 seq  H32 prev  u64 ts  u8 type  K32 actor  bytes body  S64 actorSig
uv n { K32 from (нули = выпуск)  K32 to  u32 amount } × n
S64 notarySig
```
`actorSig = Ed25519(actor, "SCQ1" ‖ u8 type ‖ K32 actor ‖ bytes body)`;
`notarySig` — над всем до неё; `prev = SHA-256` предыдущей записи (у первой — нули).
Баланс любого ключа = сумма переводов; любой узел может пересчитать журнал.

| type | Тело (`body`) | Правила нотариуса |
|---|---|---|
| 1 REGISTER | `K32 boxKey  H32 deviceHash  u8 secLevel  bytes nonce` | аттестация ключа обязательна; одно устройство = один активный ключ; новый ключ на том же устройстве забирает баланс старого; новое устройство получает стартовые баллы |
| 2 PUBLISH | `I16 recordId  H32 cid  u64 version  u32 price  bytes nonce` | только владелец id; версия растёт; после провала проверки новая версия снова ждёт проверки |
| 3 TICKET | `I16 recordId  K32 buyerBox  K32 publisher  bytes nonce` | бесплатная проверка: одна на запись, не владельцу и не с его устройства, действует 1 час |
| 4 CONFIRM | `I16 recordId  u64 ticketSeq  u8 ok  bytes nonce` | только держатель билета; `ok=1` — награда публикатору и проверяющему, запись подтверждена (один раз); `ok=0` — запись провалила проверку |
| 5 PURCHASE | `I16 recordId  K32 buyerBox  K32 publisher  bytes nonce` | только подтверждённые записи; цена переходит от покупателя публикатору |
| 6 REFUND | `u64 purchaseSeq  bytes nonce` | покупатель, в течение 24 ч; цена возвращается; 3 возврата от разных устройств — запись снимается с продажи |
| 8 ADMIN | `K32 target  u8 op (1 назначить, 0 снять)  str note  bytes nonce` | только администратор; назначать можно подтверждённого участника; администраторов из `SC_ADMIN_KEYS` журналом не снять |
| 9 ADMIN_KEYS | `u32 epoch  K32 groupSign  K32 groupBox  uv n × bytes envelope  bytes vault  bytes nonce  bytes proof  uv m × H32 commitment  bytes leave` | при создании actor=groupSign, proof=`K32 bootstrapAdmin ‖ S64(bootstrapAdmin, "SCGEN1"‖groupSign‖groupBox)`; далее actor — прежний groupSign и epoch увеличивается на 1; состав скрыт commitment-ами |
| 10 LIB_KEYS | `u32 epoch  K32 box  uv n × bytes envelope  bytes vault  bytes nonce` | только текущий groupSign; epoch увеличивается на 1 |
| 11 NOTARY_NODES | `uv n × (str id  str http  str raft  K32 sign)  bytes nonce` | только текущий groupSign; 1–15 узлов с уникальными id и ключами |
| 12 USE | `u64 accessSeq  bytes nonce` | только получатель доступа NEARBY, один раз, в течение 24 ч; автору — новые баллы (с дневным пределом) |
| 13 NEARBY | `I16 recordId  K32 buyerBox  K32 publisher  bytes nonce` | бесплатный доступ к сети рядом (телефон видит её BSSID); не к своей записи; дневной предел; квитанция для хранителей действует 90 мин |
| 14 MEMBER_BUY | `bytes nonce  [K32 получатель]` | обычный доступ (полный каталог) навсегда — себе или другому активному участнику без доступа; платит отправитель, цена сгорает — перевод на нулевой ключ |
| 15 MEMBER_SET | `K32 target  u8 on  bytes nonce` | только ключ группы администраторов: выдать или забрать обычный доступ |
| 16 REPORT | `I16 recordId  bytes nonce` | пароль не подошёл: одна жалоба с устройства на версию записи, не автор и не с его устройства, нужен обычный доступ; `SC_REPORTS_TO_STALE` жалоб — запись снята |
| 17 REPLACE | `I16 old  I16 new  bytes nonce` | new — своя запись участника; разрешено, если старая не прошла проверку/снята или это устройство на неё пожаловалось; старая получает состояние «заменена» сразу (если была снята) или когда new подтвердят |
| 18 OCR_SERVED | `K32 node  H32 sha256(снимок)  bytes nonce` | участник подтверждает, что узел распознал его снимок: узлу новые баллы; один снимок — одна оплата; узел — другое подтверждённое устройство; дневной предел на участника |
| 7 GRANT | `K32 to  u32 amount  str memo  bytes nonce` | только администратор (`SC_ADMIN_KEYS`, проверяет лидер в Prepare); выпуск 1–1 000 000 баллов подтверждённому участнику |

Записи TICKET и PURCHASE — это квитанции: хранитель выдаёт свою долю только по ним.
При ротации ADMIN_KEYS новый состав обязан сохранить прежние commitment-ы, кроме максимум одного. Удаление требует
`leave = K32 member ‖ K32 secret ‖ S64(member, "SCLEAVE1"‖u32 epoch)`; сервер проверяет подпись и
`SHA-256("SCADMC1"‖member‖secret)` для удаляемого commitment-а.

## HTTP

Узел (`/p2p/v1`):

| Запрос | Ответ |
|---|---|
| `GET /node` | `SCN1` этого узла |
| `GET /peers` | `uv n` + n × `bytes SCN1` |
| `POST /announce` (тело `SCN1`) | 204 |
| `GET /index?since=ms&offset=N` | `uv n` + n × `{I16 id  H32 cid  u64 version}`; до 20 000 объектов, `offset` — смещение в выборке |
| `GET /block/<cid hex>` | подписанный блок (`SCR1`, `SCR2`, `SCK2`, `SCV1`, `SCG1` или `SCM1`) |
| `PUT /block` (тело подписанного блока) | 204 |
| `PUT /share` (тело `SCS1`) | 204 |
| `POST /release` | см. ниже |

`/release`: `bytes receipt(SCL1)  u8 index  u64 ts  S64 sig(receipt.actor, "SCREL1" ‖ receipt ‖ index ‖ ts)`.
Хранитель проверяет подпись нотариуса, тип 3/5 (тип 3 — не старше 1 часа), что
`receipt.publisher` = владелец доли, и возвращает `wrap(share, receipt.buyerBox, recordId‖index)`.

Rust PC-сервер (`scserver`) хранит hash-addressed блоки общей P2P-базы в `SC_DATA/p2p/blocks/`, объявления узлов в
`SC_DATA/p2p/peers/`, а курсоры синхронизации — в `SC_DATA/p2p/sync.bin`. При запуске он
перепроверяет подписи и CID файлов. Для исходящих соединений к Yggdrasil-узлам используется
локальный SOCKS5 `SC_SOCKS`; `SC_BOOTSTRAP` принимает список URL вида `http://[200::...]:7700`.
Отдельный `sctracker` читает прямые подключения из loopback Admin JSON-line API Yggdrasil-NG (`getPeers`),
проверяет на `SC_PUBLIC_PORT` только узлы `up=true` и пишет подтверждённые подписи SCN1 в тот же каталог peers.
Обход ограничен бюджетом времени, числом узлов и новых блоков за цикл; курсоры сохраняются между
перезапусками. `offset` позволяет продолжить выборку, не пропуская записи после первых 20 000.
Телефон сохраняет постоянные отказы по CID и больше не запрашивает такой блок. Временные ошибки
попадают в очередь `pending_blocks`: курсор продолжается, а повторно запрашивается только этот CID.
Блочный кэш телефона ограничен 5 GB; при превышении вытесняются старейшие публичные записи, кроме
собственных публикаций и записей, для которых сохранён ключ доступа.

`sctracker` параллельно проверяет до 32 прямых Yggdrasil-соседей с таймаутом 5 секунд. Tracker и
`scserver` используют общий каталог `p2p/`; записи peer-файлов сериализуются блокировкой `p2p.lock`.

Журнал ПК-серверов хранится в локальном Sled state machine и реплицируется Raft-кворумом. Внутренние
`POST /raft/v1/vote`, `/append` и `/snapshot` RPC доступны только с Ed25519-подписью общего ключа кластера
(`scserver.key`). Новые серверы сначала добавляются как learner, затем включаются в voter membership
командой действующего лидера; изменение membership фиксируется текущим quorum. Записи `/n/v1/tx` принимаются
только после commit большинства, а запросы к follower пересылаются текущему лидеру. Потеря большинства
останавливает запись. Клиентский формат SCL1 и ключ нотариуса остаются прежними.

Нотариус (`/n/v1`):

| Запрос | Ответ |
|---|---|
| `GET /info` | `K32 notaryKey  u32 starter  u32 publishReward  u32 confirmReward  u32 maxPrice  u32 ticketTtlSec  u32 refundWindowSec  u8 refundLimit  uv n  n×str url  uv m  m×K32 admin` (url — все серверы кластера, admin — ключи администраторов) |
| `POST /challenge` | `bytes nonce` (для аттестации) |
| `POST /tx` | тело `u8 type  K32 actor  bytes body  S64 actorSig  bytes attachment` → `SCL1` |
| `GET /ledger?from=seq` | `uv n` + n × `bytes SCL1` (до 500) |

`attachment` для REGISTER: `uv n` + n × `bytes certDER` (цепочка аттестации; challenge =
`SHA-256("SCATT1" ‖ nonce ‖ actor)`).

## Поиск серверов

Приложение знает серверы из четырёх источников: встроенный стартовый список, ручной ввод,
списки кластера из `/n/v1/info` и объявления узлов с флагом «нотариус», найденные при обходе сети.
Серверы с одинаковым ключом нотариуса — одна «сеть баллов» (кластер). Одна сеть активна: её серверы
используются по очереди, от самого быстрого. Каталог и узлы обмениваются со всеми найденными серверами.
Телефон-хранитель принимает квитанции любого известного ему нотариуса.

## Библиотека знаний о роутерах

Сведения о сетевых устройствах со снимков (если пользователь согласился или он администратор) уходят на сервер
подписанным запросом (`X-SC-*`, как `/v1/*`):

```
"SCK1" H32 id(SHA-256 исходного файла)  K32 contributor  u64 takenAt  i32 lat*1e7  i32 lon*1e7  u8 hasLoc
str camera  str llmModel  str infoJson  bytes image(пусто; если прислано старой версией — отбрасывается)  u64 ts  S64 sig(contributor)
```

`infoJson` = `{"router": {…сведения модели об устройстве…}}`; `takenAt`, координаты и `camera` — нули/пусто.
Сервер в любом случае сохраняет только объект `router` (записи прежних версий очищаются при запуске).
Сервер хранит только сведения (`SCKM`, поле размера изображения всегда 0), изображений нет; ищет по n-граммам (512 измерений, без внешней модели)
и, если задан `OPENROUTER_API_KEY`, по вектору модели `SC_EMBED_MODEL`.

| Запрос | Кто | Ответ |
|---|---|---|
| `POST /lib/v1/add` (тело `SCK1`) | подтверждённый участник | `{"id", "added"}` |
| `POST /admin/v1/search` `{"query", "filters": {поле: значение}, "limit"}` | администратор | `{"hits": […], "mode", "matched", "total"}` |
| `POST /admin/v1/facets` `{"filters"}` | администратор | `{"fields", "facets": {поле: [{key, count}]}}` |
| `GET /admin/v1/lib/<id>` | администратор | сведения и метаданные снимка (JSON) |
| `GET /admin/v1/stats` | администратор | сводка журнала и библиотеки (JSON) |

У каждого сервера кластера своя часть библиотеки; приложение ищет по всем серверам сети сразу.
Журнал нотариуса и учёт/администрирование отдельны от общей P2P-базы объектов. Кворум синхронизирует журнал,
но библиотека знаний и P2P-блоки по-прежнему распространяются отдельно.

Поля фильтров: `manufacturer, model, device_type, isp, hardware_version, firmware_version, wifi_standard, band,
mac_prefix, default_admin_url, country_of_origin, power_input`. Значение — подстрока без учёта регистра;
`mac_prefix` — начало MAC в любом написании (`60:9B:B4`, `609bb4`). Несколько фильтров — все одновременно.

## Замеры сигнала (`SCM1`)

```
"SCM1" I16 id(случайный)  K32 signer(одноразовый ключ)  u64 version(1)
bytes { uv n × (6 байт BSSID  i32 lat*1e7  i32 lon*1e7  u8 −rssi  u16 число замеров) }  S64 sig
```
Клетки ~11 м (координаты округлены до 1e-4°), без времени. Узлы принимают SCM1 от любого ключа (до 8 КБ).
