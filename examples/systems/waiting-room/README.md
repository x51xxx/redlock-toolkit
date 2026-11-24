# Waiting room: робоча система до статті 04

Код і тести до [статті про waiting room](https://trishchuk.com/projects/redlock-toolkit/). Це не ескіз: усе нижче запускається проти справжніх процесів `redis-server` (Redis 8.10), які піднімає `harness/global-setup.ts`. Postgres тут не потрібен.

Бібліотека `@trishchuk/redlock-toolkit` 1.1.0 робить у системі одну річ: lease admitter-а через `toolkit.using()`. Решта — звичайний Redis і Lua.

## Склад

| Файл | Що робить |
|---|---|
| `tickets.ts` | HMAC-SHA256 квитки й access token-и (`node:crypto`, секрет інжектується). Підпис покриває і тип токена, тож квиток не можна підсунути як access token |
| `scripts.ts` | Lua: `ADVANCE` (дослівно зі статті), `CAS_SET` (відкинутий підхід, для порівняння), `ENQUEUE`, `START_SALE`, `ADMIT` |
| `waiting-room.ts` | `WaitingRoom`: `enqueue`, `startSale` (лотерея), `admit`, `advance`, `advanceCas`, `close`, `snapshot` |
| `aimd.ts` | `HealthReading`, `nextRate()` — чиста функція AIMD з числами статті |
| `admitter.ts` | `runAdmitter()` під lease, `AdmitterPod` — планувальник, який запускає кожен под |
| `active-shoppers.ts` | Активні покупці: ZSET з heartbeat-ами, годинник інжектується |
| `fakes.ts` | `RecordingPublisher` замість CDN (записує кожен `state.json`), `MutableHealth` замість метрик бекенду |
| `paused-pod.child.ts` | Тестовий под в окремому процесі, щоб заморозити його `SIGSTOP` |
| `*.test.ts`, `test-helpers.ts` | Тести |

## Дизайн

**Ключі** (`<prefix>:<eventId>:…`, усе на одному Redis черги):

| Ключ | Тип | Зміст |
|---|---|---|
| `seq` | string | Скільки квитків видано (`INCR`) |
| `admitted` | string | До якого номера пропущено |
| `tick` | string | Секунда Redis останнього зсуву (`ADVANCE`) |
| `started` | string | Продаж почався, лотерею розіграно |
| `pre` | ZSET | Передчерга: сесія → випадковий score |
| `numbers` | HASH | Сесія → номер. Та сама сесія завжди отримує той самий номер |
| `used:<n>` | string | `session\|issuedAt`: квиток обміняно, SET NX |
| `closed` | string | Квитків немає, черга закрита |
| `active` | ZSET | Активні покупці: сесія → «вважати зниклим о» |

**Вхід у чергу.** `ENQUEUE` — один Lua-скрипт: якщо продаж почався, `INCR`; якщо ні, `ZADD NX` у передчергу з випадковим score, який генерує Node (`crypto.randomInt`). Скрипт атомарний щодо `START_SALE`, тому ніхто не потрапить у передчергу, яку вже розіграли. `START_SALE` одним проходом роздає номери 1..M у порядку випадкових score, ставить `seq = M` і далі працює звичайний `INCR`.

**Обмін квитка.** `admit(ticket, sessionId)`: спершу перевірка підпису (до будь-якого звернення в Redis), потім збіг події і **сесії, що пред'являє квиток**, потім `ADMIT`: `n <= admitted` і `SET used:n NX`. Токен підписується з `issuedAt` першого обміну, тому повторний запит тієї ж сесії отримує той самий токен, а 15 хвилин не продовжуються. Межа: `used:<n>` живе годину (`usedTtlSec`), після цього повторний обмін випише новий токен.

**Admitter.** Кожен под крутить `AdmitterPod`: спроба взяти lease (`using`, `retryCount: 0`), всередині — цикл зі статті: прочитати здоров'я, перевірити sold out, AIMD, `ADVANCE`, опублікувати `{admitted, rate, soldOut, allInCarts}`. `ConsensusError` з голосами «зайнято» (`classify` → `busy`) планувальник ковтає. Усе інше (`degraded`, помилки Redis черги, помилки метрик) іде в `onError` і `stats.errors`.

**Активні покупці.** `ZADD active <now+ttl> session` на heartbeat, `ZREMRANGEBYSCORE -inf now` + `ZCARD` для підрахунку, в одному `MULTI`.

## Що доводить кожен тест

| Твердження статті | Тест |
|---|---|
| Квиток не підробити | `queue.test.ts` › «a ticket with an altered number, a forged signature, a foreign secret or an access token in its place is rejected before Redis is touched» |
| Квиток прив'язаний до сесії | «a valid ticket presented by another session is rejected; the owner still gets in» |
| Один квиток — один токен | «a number already exchanged by another session never yields a second token (defense in depth on SET NX)» |
| Повторний обмін ідемпотентний | «re-admitting the same session is idempotent: the same token, also under 20 concurrent requests» |
| (Знахідка) `admit(ticket)` зі статті не відхиляє чужу сесію | «article excerpt as printed: admit(ticket) without the presenting session hands a copied ticket a token…» |
| Раніше прийшов — раніше зайшов | «tickets with n > admitted wait; after each advance exactly those with n <= admitted get in» |
| Лотерея замість гонки за F5 | «pre-queue entrants get numbers 1..M in random order, F5 does not re-roll, later arrivals continue from M+1» |
| Старт продажу не губить і не дублює людей | «enqueue racing with the start of the sale: every session gets exactly one number, 1..N without gaps» |
| CAS подвоює темп, скрипт — ні | `advance.test.ts` › «without a lease, CAS admits R per admitter per second (2x, 5x), the ADVANCE script admits R per Redis second» |
| Не далі за видані квитки | «admitted never moves beyond the number of issued tickets» |
| Наздоганяє не більше 2 с | «after a pause the script catches up at most 2 seconds of rate» |
| Не частіше разу на секунду Redis | «three admitters hammering the script for 2 s get at most one advance per Redis second» |
| Lease тримає один под, решта — `ConsensusError` | `admitter.test.ts` › «of three pods exactly one holds the lease; the others get ConsensusError (classify: busy) and retry» |
| Плавне вимкнення пода | «graceful shutdown of the holder (stop loop, then toolkit.shutdown): another pod takes over within one retry interval» |
| Под помер — двері зачинені до TTL | «holder pod dies (connections cut, lease not released): another pod takes over within ~TTL, the dead one reports errors» |
| Втрачений lease не подвоює темп | «lease lost while the holder still believes it holds (key gone): two admitters overlap, the rate stays at R per Redis second» |
| Admitter заснув і прокинувся | «holder process frozen (SIGSTOP) past its TTL: another pod takes over; the resumed stale pod is aborted and the rate stays at R per Redis second» |
| (1.1.0) `shutdown()` не будить цикл | «1.1.0: toolkit.shutdown() releases the lease but never aborts the signal; the orphaned loop keeps ticking and ADVANCE keeps the rate at R» |
| неправильний `autoExtendThreshold` (виправлено в 1.3.0) | «(fixed in 1.3.0) using() rejects autoExtendThreshold >= ttl - 100 before acquiring: the lease stays free» |
| AIMD: адитивно вгору | «rate grows additively while healthy, up to the cap» |
| AIMD: мультиплікативно вниз | «rate drops multiplicatively (x0.7) on slow p95, errors or a full shop, down to the floor» |
| AIMD у живому admitter-і | «the running admitter publishes the AIMD rate: up while healthy, x0.7 after the backend degrades» |
| «Усе в кошиках» | «no free seats but some held: publishes allInCarts with the rate capped at expected returns; queue stays open» |
| (Відхилення 5) Поки темп обмежено, AIMD не росте | «AIMD stays put while allInCarts caps the rate: when seats come back the first rate is the pre-carts rate + one step, not a rate that kept climbing» |
| «Квитків немає» за секунду | «no free and no held seats: publishes soldOut once, closes the queue, the admitter exits» |
| Без Redis черги двері зачинені | `queue.test.ts` › «queue Redis unreachable…», «queue Redis lost mid-sale…»; `admitter.test.ts` › «queue Redis lost mid-run…» |
| Без lease-Redis двері зачинені, помилка видна | «lease Redis unreachable: the error surfaces as degraded (not busy), nothing is published, nobody is admitted» |
| Збій метрик — не «0 місць» | «health read fails: no advance and no publication (never mistaken for "0 seats"), the error surfaces» |
| Heartbeat-и рахують покупців | `active-shoppers.test.ts` › обидва тести |

## Як запустити

З кореня репозиторію:

```bash
pnpm vitest run --config examples/systems/vitest.config.ts waiting-room
```

Потрібен `redis-server` у `PATH` (Docker для Postgres піднімає спільний harness, цій системі він не потрібен). Увесь набір (32 тести) — близько 40 с, з них 6 с — порівняння CAS і скрипта, ще ~15 с — сценарії lease з реальними TTL.

## Виміряні цифри

**CAS проти ADVANCE**, rate = 100/с, 6 с, admitter-и без lease, кожен на своєму з'єднанні, старти рознесені в межах першої секунди. Усі шість сценаріїв ідуть одночасно.

| Admitter-ів | CAS | ADVANCE | Стаття |
|---|---|---|---|
| 1 | 600 | 600 | 600 |
| 2 | 1 200 | 600 | CAS 1 200, скрипт 600 |
| 5 | 3 000 | 600–700 | скрипт 700 |

Твердження статті відтворюється точно. Число в колонці ADVANCE — це R × прийняті тіки: кожен прийнятий `ADVANCE` тут додає рівно R, бо в кожній секунді Redis хтось із admitter-ів його викликає. П'ять admitter-ів стартують рознесено в межах першої секунди, тож за 6-секундне вікно їхні виклики заповнюють 6 або 7 секунд Redis: 6 або 7 прийнятих тіків, звідси 600 або 700. Окремо тест рахує, скільки секунд Redis торкнувся прогін від першого до останнього читання часу (7 або 8). Це лише межа для перевірки: скрипт гарантує суворе `admitted ≤ R × (ці секунди)`, і тест перевіряє саме це. Для CAS тест перевіряє `admitted = R × успішних CAS`: кожен admitter додає свій R щосекунди.

**Lease** (TTL 1,5 с, `autoExtendThreshold` 600 мс, повтор кожні 100 мс):

| Сценарій | Перехід lease |
|---|---|
| Плавне вимкнення (зупинити цикл, потім `shutdown()`) | ~100 мс (один інтервал повтору) |
| Под помер, з'єднання обірвано | ~1 220 мс (залишок TTL) |
| Процес заморожено `SIGSTOP` | ~1 220 мс |
| Ключ lease зник, власник ще не знає | ~700 мс двоє вважають себе власниками, старий встигає кілька разів викликати `ADVANCE`; темп не зріс |

В усіх сценаріях з двома admitter-ами тест перевіряє межу без запасу: приріст `admitted` ≤ R × (на скільки секунд зсунувся `tick`). Кожен прийнятий `ADVANCE` додає не більше R × (now − last) і зсуває `tick` рівно на цей проміжок, тож одне подвійне спрацювання в секунді її порушить.

**Лотерея:** M = 500, |ρ| Спірмена між порядком приходу і номером від 0,006 до 0,075 за кілька прогонів (для випадкової перестановки σ ≈ 0,045), нерухомих точок 0–3 (для випадкової перестановки очікується 1). Гонка старту з потоком входів: 152 до розіграшу, 148 після, номери 1..300 без пропусків і дублів.

**Скрипт під навалою:** три клієнти без пауз, від 54 до 112 тисяч викликів за 2 с, прийнято рівно по одному на кожну секунду Redis.

## Відхилення від першої версії статті

Статтю [04](https://trishchuk.com/projects/redlock-toolkit/) уже переписано під ці зміни. Список лишається як пояснення, чому код відрізняється від ранніх ескізів.

1. **`admit(ticket)` → `admit(ticket, sessionId)`.** У статті сесія береться з самого квитка, і перевірка «квиток уже використала інша сесія» порівнює квиток сам із собою. Гілка недосяжна: бот, що пред'явив злитий квиток, отримує токен (тест «article excerpt as printed…»). Токен виписаний на сесію власника, тож без викраденої сесії він боту не допоможе, але обіцяної статтею відмови немає. Тут сесія, що пред'являє квиток, береться із запиту, а SET NX лишився як другий рубіж.
2. **`ADMIT` — один Lua-скрипт, токен детермінований.** У статті кожен повторний `admit` підписує новий токен на 15 хвилин, тобто сесія може продовжувати собі доступ нескінченно. Тут `exp` фіксується першим обміном (поки живе `used:<n>`, за замовчуванням година).
3. **`ENQUEUE` — Lua-скрипт, атомарний щодо старту продажу.** Перевірка «продаж почався?» у Node перед `ZADD` могла б кинути людину в уже розіграну передчергу. Випадковий score генерує Node: `math.random` у Lua — не джерело випадковості. Та сама сесія отримує той самий номер, тож F5 не перекидає жереб і не купує нового місця.
4. **Публікація sold out містить `admitted`.** У статті `publishState(eventId, { soldOut: true })` — CDN віддав би `state.json` без лічильника. Тут `{admitted, rate: 0, soldOut: true, allInCarts: false}`, черга закривається (`enqueue` → `closed`, `admit` для тих, хто не встиг, → `sold-out`).
5. **«Усе в кошиках» — явний прапорець `allInCarts`,** темп обмежено `expectedReturnsPerSec` з метрик. Код статті цей стан описує словами, але нічого відмінного не публікує. Поки темп обмежено, AIMD не росте: інакше після повернення місць двері відчинилися б одразу на `maxRate`. Тест «AIMD stays put…» це перевіряє: опубліковано 700, потім тричі 7 (`allInCarts`), а після повернення місць — 900, тобто темп до кошиків плюс один крок.
6. **AIMD робить крок лише після прийнятого `ADVANCE`.** З `tickMs < 1000` цикл статті змінював би темп на кожній ітерації, зокрема на тих, де скрипт повернув −1.
7. **Цикл admitter-а має власний сигнал зупинки** (`stop`), а не лише `lease.aborted`. Причина — в розділі 1.1.0 нижче.
8. **`ADVANCE` залишено дослівно.** Помилок не знайдено. Два наслідки, які варто знати:
   - «застарілий» admitter, що виграв секунду, застосовує **свій** темп, а не темп нового власника;
   - перший тік після паузи пропускає до 2R (наздоганяння).
9. **Уточнення до таблиці «Що буває»:** «Admitter прокинувся після втрати lease → скрипт поверне −1» — не завжди. Під `SIGSTOP` ми бачили обидва варіанти: прокинутий процес встигав зробити один тік, перш ніж `abort` спрацює, і отримував або −1 (секунду вже зсунув новий власник), або справжній зсув (секунда ще вільна — тоді −1 отримує новий власник). Темп у обох випадках не перевищує R за секунду Redis, а це і є суть твердження.

## Застереження 1.1.0

- **Зайнятий lease — це `ConsensusError`, а не `ResourceLockedError`.** Тому `retryCount: 0` і `classify()` зі `shared/lock-failure.ts`: `busy` ковтаємо, `degraded` показуємо. З `retryCount > 0` вийшов би `LockTimeoutError` без голосів, і «зайнято» не відрізнити від «Redis лежить».
- **`toolkit.shutdown()` відпускає lease, але не будить `using()`.** Сигнал не абортиться (автопродовження вважає lock «відпущеним власником», а не втраченим), тож `while (!lease.aborted)` зі статті крутиться далі без lease. Тест «1.1.0: toolkit.shutdown()…» показує, що такий осиротілий цикл продовжує тікати, а `ADVANCE` тримає темп на R. Правильний порядок у shutdown-хуку пода: спершу зупинити цикл (`AdmitterPod.stop()`), потім `toolkit.shutdown()`.
- **`autoExtendThreshold >= ttl - 100` у `using()` до 1.2.0 включно кидав помилку вже після `acquire`,** поза `try/finally`: lease лишався зайнятим до TTL, і жоден под не відчиняв двері. З 1.3.0 `toolkit.using()` перевіряє це до `acquire`; `runAdmitter` усе ще перевіряє сам, для старших версій.
- **Lease на одній ноді**, як у статті. Нода недоступна → двері зачинені (fail closed), помилка видна як `degraded`.
- **Обрив з'єднання власника** abort-ить сигнал: продовження не вдається, а `ADVANCE` на мертвому з'єднанні кидає помилку раніше. Lease переходить після TTL.
