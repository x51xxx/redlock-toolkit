# Продаж квитків: Postgres тримає інваріанти, Redis-лок — лише щит

Робоча система, на якій стоїть стаття [«Лок — це щит, а не гарантія»](https://trishchuk.com/projects/redlock-toolkit/). Справжній Postgres 18, три справжні Redis-ноди, справжні транзакції через `pg.Pool`, бібліотека з робочого дерева (`src/`, 1.1.0). PSP — чесна in-memory заміна з тією семантикою, на яку спирається дизайн ([`fake-psp.ts`](fake-psp.ts)).

Кожне твердження нижче має свій тест. Назви тестів — це і є твердження.

## Як запустити

```bash
pnpm vitest run --config examples/systems/vitest.config.ts ticketing        # ~30 с разом зі стартом інфраструктури
EXAMPLES_FULL_BENCH=1 pnpm vitest run --config examples/systems/vitest.config.ts ticketing/split-votes   # повний замір, ~2,5 хв
```

Потрібні `redis-server` у `PATH` і Docker: `harness/global-setup.ts` піднімає три тимчасові Redis-ноди й контейнер Postgres і прибирає їх після прогону. Кожен тест отримує власну схему Postgres (`migrate.ts`: унікальне ім'я, `search_path`, `DROP SCHEMA` після тесту) і власний префікс ключів Redis.

## Архітектура

```mermaid
flowchart LR
    U[Користувач] --> API[Inventory API, N подів]
    API -->|щит: multi-key лок на 3 с| R[(Redis)]
    API -->|hold, checkout, cancel| PG[(Postgres)]
    PSP[PSP webhooks] --> PAY[Payments] --> PG
    SW[Sweeper під lease] --> PG
    SW -->|lease 30 с| R
    PG -->|outbox: refund_requested| RW[Refund worker] --> PSP
```

Бібліотека робить рівно дві речі:
1. **Щит** ([`shield.ts`](shield.ts)): короткий лок на всі запитані місця одразу. З сотні одночасних претендентів до транзакції доходить один, решта одразу отримує «зайнято».
2. **Lease** для singleton-задачі ([`sweeper.ts`](sweeper.ts)): прибирання протухлих hold-ів і звірка завислих оплат.

Обидві ролі — про ефективність. Якщо Redis зникне, продаж триває без жодного подвійного продажу, просто з більшим навантаженням на Postgres. Це перевірено, а не обіцяно (таблиця інваріантів нижче).

## Модель даних

Повністю — у [`schema.sql`](schema.sql).

| Таблиця | Ключове | Що гарантує |
|---|---|---|
| `seats` | один стовпець `status` (`available`/`held`/`paying`/`sold`), `hold_id`, `hold_expires_at`, `order_id`; `CHECK ((status='available') = (hold_id IS NULL))` | Один власник на місце. `hold_id` — fencing token: кожен перехід умовний по ньому |
| `ga_buckets` | `(zone_id, bucket)`, `capacity`, `held`, `sold`, `CHECK (held + sold <= capacity)` | Овербукінг неможливий навіть із багом у коді |
| `holds` | `idempotency_key UNIQUE`, `request_hash`, `status` (`active`/`paying`/`converted`/`expired`/`cancelled`), `expires_at`, `pay_deadline` | Ідемпотентність; кожен hold має дедлайн за годинником бази |
| `hold_ga_allocations` | `(hold_id, zone_id, bucket, qty)` | Що повертати при протуханні й що продавати при оплаті |
| `orders` | `hold_id UNIQUE`, `status`, `psp_intent_id` | Одне замовлення на hold; рядок замовлення — точка серіалізації подій |
| `psp_events` | PK = id події PSP | Дедуплікація webhook-ів, у тій самій транзакції, що й ефект |
| `outbox` | `topic`, `dedup_key UNIQUE` (лише для повернень), `processed_at` | Повернення ставиться в чергу атомарно з рішенням про нього |

Порядок блокувань один на всю систему: `orders` → `holds` → `seats` за `(event_id, seat_id)` → `ga_buckets` за `(zone_id, bucket)`. Кожна зміна кількох рядків іде після впорядкованого `SELECT … FOR UPDATE` ([`store.ts`](store.ts)), тому транзакції стають у чергу, а не в deadlock. За весь прогін жодного `40P01`.

## Потоки

**Hold місць** (`Inventory.holdSeats`, [`inventory.ts`](inventory.ts)):
1. Пошук за `Idempotency-Key`. Повторний запит отримує свій hold, а не «зайнято» від власних же місць. Той самий ключ з іншими місцями — `idempotency-mismatch`.
2. Щит: `acquireOrClassify` на ключі `seat:{event}:{seat}` усіх місць. `busy` → `unavailable` без жодного запиту в базу.
3. `degraded` (Redis недоступний) → у базу напряму, але лише через `InFlightLimiter` пода (`limited` понад ліміт).
4. Транзакція: `INSERT holds … ON CONFLICT (idempotency_key) DO NOTHING` (одночасний дублікат чекає на унікальному індексі й повертає hold переможця) → `SELECT … ORDER BY seat_id FOR UPDATE NOWAIT` → `UPDATE seats … WHERE status='available' OR (status='held' AND hold_expires_at < now())`. Оновлено менше рядків, ніж просили → `ROLLBACK`, `taken`.
5. `release()` щита у `finally`. Не вдалося — звільнить TTL.

**Hold GA** (`Inventory.holdGa`): без Redis. Транзакція 1 — випадковий bucket, `UPDATE … WHERE held + sold + q <= capacity`. Не влізло — транзакція 2: спершу сума вільного без блокувань (менше за запит → «sold out» одразу), потім усі bucket-и зони `ORDER BY bucket FOR UPDATE`, набір кількості з кількох. Без цієї перевірки біля sold-out кожен відхилений запит ставав у чергу на блокування всієї зони, щоб почути «ні»: у першій версії GA-сплеск під навантаженням падав на очікуванні з'єднання з пулу. Дві транзакції, а не одна, бо невдалий `UPDATE`, що чекав на рядок, лишає за собою row lock, і впорядкований скан після нього міг би дати deadlock.

**Checkout** (`startCheckout`): hold і його місця → `paying`, `pay_deadline`, замовлення, intent у PSP з ключем `order:{id}` (поза транзакцією, повтор безпечний). `paying` не чіпає ні sweeper, ні ліниве перехоплення, тож 3-D Secure не втратить місця.

**Webhook «не оплачено»** (`onPaymentFailed`): дедуплікація, row lock замовлення, `paying`-місця й GA-кількість повертаються, hold → `cancelled`, замовлення → `payment_failed`.

**Webhook «оплачено»** (`Payments.onPaymentSucceeded`, [`payments.ts`](payments.ts)), одна транзакція:
1. `INSERT psp_events … ON CONFLICT DO NOTHING` — дублікат → `duplicate`.
2. `SELECT … FOR UPDATE` на замовленні: webhook, його дубль з іншим id, reconciler і refund worker стають у чергу тут. Redis-лок `order:{id}` не потрібен.
3. Місця належать цьому hold-у → `sold`. Hold уже звільнено, але ті самі місця вільні (або в чужому протухлому hold-і) → перехоплюємо (`reclaimed`). Для GA — перерозподіл одразу в `sold`, якщо зона ще має місце.
4. Інакше `orders.status = 'refund_required'` і рядок `refund_requested` в `outbox` — у цій самій транзакції.

**Протухання** (`sweepExpiredHolds`): кожен под пробує взяти lease; переможець пакетами переводить протухлі `active` hold-и в `expired` (`FOR UPDATE SKIP LOCKED`), повертає місця й GA-кількість, пише по рядку `hold_expired`. Lease перевіряється між пакетами.

**Звірка завислих оплат** (`reconcileStalePayments`, під тим самим lease): `paying` після `pay_deadline` → питаємо PSP. Оплачено (webhook загубився) → той самий шлях, що й webhook. Не оплачено → `cancelIntent` і звільнення. `processing` (асинхронний метод, скасувати не можна) → місця звільняються, замовлення лишається `pending_payment`, і фінальний webhook прийде пізно: саме звідси пізні webhook-и, хоча `paying` захищає місця на час 3-D Secure.

**Скасування** (`cancelHold`): лише з `active`, ідемпотентне. `paying` чекає результату від PSP.

## Роль бібліотеки й точні опції

| Де | Виклик | Опції | Чому |
|---|---|---|---|
| Щит | `acquireOrClassify(toolkit, keys, { ttl, splitRetries })` → `lock.release()` | `ttl: 3000`, `retryCount: 0` (примусово), `splitRetries: 2` на трьох нодах, `0` на одній | TTL має бути більшим за бюджет транзакції: очікування з'єднання з пулу (у продакшені ≤ 500 мс через `connectionTimeoutMillis`) плюс кілька коротких запитів, кожен під `statement_timeout` 1,5 с. Це налаштування, а не гарантія: якщо транзакція переживе TTL, захистить база (тести «A stalls…»). Тестові пули чекають до 2 с, щоб GA-сплеск не падав на очікуванні. Бібліотечний retry ламає класифікацію (тест нижче). Повтор лише розділених раундів прибирає раунди без переможця. `using()` і auto-extension для 3 с не потрібні |
| Конфіг щита | `SHIELD_TOOLKIT_CONFIG` | `circuitBreaker: { failureThreshold: 20, resetTimeout: 5000, operationTimeout: 300 }` | Невдале захоплення чекає відповіді всіх нод, тож нода-blackhole коштує кожному «зайнято» `operationTimeout`, поки не відкриється breaker |
| Sweeper | `toolkit.acquire(lease)` → `lock.using(routine, { ttl, autoExtendThreshold })` | `ttl: 30000`, `autoExtendThreshold: 10000` (тести: 600/300 і 3000/1000), `retryCount: 0` | `toolkit.using()` — це те саме `acquire` + `lock.using`, але розділене: інакше помилка Postgres усередині рутини класифікується як `degraded` (тест нижче). `autoExtendThreshold < ttl − 100`, інакше `Lock.using` кидає вже після захоплення |
| GA, оплати, скасування | — | — | Redis не потрібен: `CHECK`, row lock і дедуплікація в Postgres роблять це сильніше |

Семафор, optimistic, hybrid, latch і pub/sub свідомо не використовуються. Причини — у знахідках аудиту R3, R4, R11, R17 ([`tests/audit-2026-11-regression.test.ts`](../../../tests/audit-2026-11-regression.test.ts)).

## Інваріант → що гарантує → який тест доводить

Файли тестів: [`holds.test.ts`](holds.test.ts), [`ga.test.ts`](ga.test.ts), [`payments.test.ts`](payments.test.ts), [`sweeper.test.ts`](sweeper.test.ts), [`split-votes.test.ts`](split-votes.test.ts).

| Інваріант | Що гарантує | Тест |
|---|---|---|
| Місце не продане двічі | Один `status`, `FOR UPDATE NOWAIT`, умовний `UPDATE`, `hold_id` у кожному `WHERE` | `3 nodes + split retries, 10 pods, jitter 0–3 ms: every seat is held by at most one hold and losers get "unavailable"; an unwon seat is provably free`; `1 node, 10 pods: every seat is held by exactly one hold` |
| …і групи не половинчасті | Multi-key лок + «оновлено рівно N рядків, інакше ROLLBACK» | `no seat ends up in two holds and no hold is partial (every winner owns exactly its seats, losers own nothing)` |
| …навіть коли щит пропустив двох | Postgres, не Redis | `A stalls after locking the rows, its shield lock (TTL 500 ms) expires, B passes the shield and loses on FOR UPDATE NOWAIT`; `A stalls before locking the rows, its shield lock (TTL 500 ms) expires, B takes the shield and the seat; A then loses on the conditional UPDATE`; `stress: shield TTL 150 ms, transactions sleeping 0–250 ms, staggered overlapping groups — never a seat in two holds, never a partial hold` |
| …і коли Redis лежить | `degraded` → база напряму під лімітером | `single shield node down: every request classifies degraded, goes to Postgres behind the per-pod limiter, and each seat still gets at most one hold`; `2 of 3 nodes down under contention: invariant holds; outcomes are a mix of degraded and busy (pinned below)` |
| GA не продана понад місткість | `CHECK (held + sold <= capacity)` на кожному bucket | `concurrent holds asking for 10× the capacity: held never exceeds capacity, the successful holds add up to exactly what the DB holds, and nothing is refused while it would still fit`; `the CHECK rejects an oversell even from buggy code that skips the conditional UPDATE` |
| Невдала оплата повертає інвентар рівно раз | Та сама дедуплікація + умовне звільнення по `hold_id` | `a failed payment releases the paying seats and GA quantity once (duplicate is a no-op) and another buyer can take them; a repeated checkout returned the same order and intent` |
| Повторний запит не створює другий hold | `holds.idempotency_key UNIQUE`, вставка першою в транзакції | `a replay with the same key returns the same hold; the same key with other seats is rejected`; `concurrent duplicates through the shield produce one hold; …`; `concurrent duplicates without the shield (straight to Postgres) all receive the same single hold: …`; `concurrent duplicates of one GA hold (same idempotency key) allocate the quantity once` |
| Оплачене замовлення не губиться | Дедуплікація + перехід + рядок повернення в одній транзакції | `a webhook delivered three times (two of them concurrently) is applied once: …`; `seats still free: the late payment re-claims the same seats and sells them`; `seats taken by another buyer: order becomes refund_required and a refund row is queued in the same transaction; …`; `a crash between dedupe and the refund row loses nothing: …`; `GA: a late payment re-claims the quantity …` |
| …а окремий крок після коміту його губить | (антипатерн) | `anti-pattern: queueing the refund in a separate step after the dedupe commit loses it when the process dies in between` |
| Події одного замовлення не перетинаються | `SELECT … FOR UPDATE` на `orders` / `holds` | `per-order serialisation is a row lock: two distinct success events for one payment plus the reconciler settle the order exactly once`; `checkout and cancel racing on one hold: exactly one of them wins` |
| Повернення виконується один раз | `outbox.dedup_key UNIQUE` + ідемпотентний `refund` PSP | `a crash between dedupe …` (друга половина: два refund worker-и одночасно → один refund) |
| Hold не живе вічно | `expires_at` + sweeper; `pay_deadline` + reconciler для `paying` | `no hold lives forever: a 'paying' hold past its pay deadline is resolved against the PSP — …`; `Redis down: the sweeper cannot get a lease, classifies degraded and sweeps without it, so holds still expire` |
| `paying` захищає 3-D Secure | Sweeper бере лише `active`; перехоплення лише `held` + протухлий | `'paying' seats past the hold expiry are neither swept nor taken over (shield path and unshielded path), and the payment then sells them` |
| Протухлий `held` перехоплюється, старий hold нічого не зламає | `hold_id` як fencing token | `an expired 'held' seat (no checkout) IS taken over lazily by the next buyer, and the old hold's late transitions find nothing (hold_id fencing)` |
| Rolling deploy не чіпає hold-и | Hold живе в Postgres, `shutdown()` знімає лише ключі щита | `shutdown() of a pod releases only its shield locks; holds live in Postgres and survive it` |
| Sweeper: один за раз, кожен hold — рівно раз | Lease + `SKIP LOCKED` + перехід з `active` | `several pods sweeping concurrently: only one does work at a time and every expired hold is released exactly once`; `a sweeper that loses its lease mid-run stops between batches; …`; `double sweeping is harmless: …`; `a held lease makes other pods skip the round (busy), not sweep` |

## Виміряні числа

Прогін на macOS, Redis 8.10 (`redis-server` з `PATH`) і Postgres 18 на loopback. Jitter — модель мережевого розкиду: кожен `evalsha`/`eval` пода затримується на випадкові 0–3 (або 0–1) мс (`harness/redis.ts`). Без jitter один процес шле команди на всі ноди в однаковому порядку, і розділів не буває. Безпеку в кожному раунді перевіряє `expect`: двох переможців на місці не було жодного разу.

**Одне гаряче місце, частка раундів без переможця** (`EXAMPLES_FULL_BENCH=1`, 200 раундів на клітинку; тест `one hot seat: rate of rounds with NO winner — …`). Обидва рядки з jitter — діапазони кількох повних прогонів:

| Конфігурація | 3 претенденти | 10 | 100 |
|---|---:|---:|---:|
| 3 ноди, `retryCount: 0`, jitter 0–3 мс | 14,5–17,0% | 46,0–51,0% | 53,5–62,0% |
| 3 ноди, `retryCount: 0`, jitter 0–1 мс | 7,0–12,0% | 22,5–24,0% | 18,0–23,0% |
| 3 ноди + повтор лише розділених раундів (обидва jitter) | 0% | 0% | 0% |
| 1 нода | 0% | 0% | 0% |

Короткий прогін за замовчуванням (20 раундів, лише jitter 0–3 мс) дає той самий порядок: 0–15% / 40–65% / 45–60%.

**Групи по 2–4 сусідні місця з ряду на 12, скільки груп розсаджено за раунд** (тест `overlapping groups …: groups seated per round …`):

| Конфігурація | 10 претендентів, 0–3 мс | 100, 0–3 мс | 10, 0–1 мс | 100, 0–1 мс |
|---|---:|---:|---:|---:|
| 3 ноди, `retryCount: 0` | 2,49 | 1,72 | 2,69 | 2,73 |
| 3 ноди + повтор розділених раундів | 3,04 | 4,13 | 2,94 | 4,08 |
| 1 нода | 3,00 | 3,94 | 2,94 | 3,96 |

**Від початку до кінця, через `holdSeats` і Postgres**: 50 вільних місць (`EXAMPLES_FULL_BENCH=1`; короткий прогін — 20), по 10 претендентів на кожне, jitter 0–3 мс. Без повтору розділених раундів **25–55%** вільних місць лишилися непроданими (усім показали «зайнято»; діапазон кількох прогонів обох розмірів); з повтором і на одній ноді — 0%.

**Інше з прогонів** (діапазони кількох запусків):

| Що | Результат |
|---|---|
| Гаряче місце, 200 запитів на 4 місця, 10 подів | 4 переможці; 182–196 відбито щитом (`busy`), 0–14 дійшли до бази й програли (`taken`) |
| Те саме з бібліотечним `retryCount: 2` (100 запитів на одне місце) | до Postgres дійшли **100 із 100**; з `retryCount: 0` + `classify` — 3–6 |
| Нода щита лежить, 100 запитів, лімітер 2 на под | 4 переможці (`degraded`), 17–31 `taken`, 65–79 `limited` |
| 2 з 3 нод лежать | 4 переможці (`degraded`), 49–72 `busy`, решта — `taken` і `limited` (у прогонах із 63–72 `busy`: 15–22 `taken`, 8–18 `limited`) |
| GA на 100 місць, 300 запитів на 1354 квитки | зайнято рівно 100, залишок 0, 27–32 успішних hold-и |
| GA як 100 рядків-одиниць зі `SKIP LOCKED`, те саме навантаження | здебільшого теж рівно 100 і 0 хибних відмов; в одному з чотирьох прогонів зайнято 99, 1 місце лишилось вільним, 33 запити відхилено, хоча вони вмістилися б у залишок |
| Sweeper, 220 протухлих hold-ів, 6 подів | 1–3 раунди (у першому буває 0 переможців lease через розділ голосів), 8 пакетів, кожен hold рівно раз |
| Увесь каталог | 41 тест, 24–30 с разом зі стартом інфраструктури |

## Поведінка 1.1.0, яку треба знати

- **Зайняте місце — це `ConsensusError`, а не `ResourceLockedError`.** Розрізняти «зайнято» і «Redis лежить» доводиться за голосами нод (`shared/lock-failure.ts`).
- **`retryCount: 2` відправляє гарячі місця в обхід щита.** Вичерпані спроби кидають `LockTimeoutError` без голосів, `classify` каже `degraded`. Тест: `retryCount: 2 — a shield-locked seat surfaces as LockTimeoutError, classifies as degraded, and the request bypasses the shield into Postgres`. На гарячому місці це 100 із 100 запитів у базі проти 3–6 із 100 (тест `hot seat with library retries: …`). `acquireOrClassify` примусово ставить `retryCount: 0`, тож помилковий `defaultLockOptions` його не зламає.
- **2 з 3 нод лежать — під конкуренцією найчастіший результат `busy` (49–72 зі 100), а не `degraded`.** Невдалі спроби встигають записати ключ на єдину живу ноду, і сусіди бачать там `ResourceLockedError`. Кворуму не бере ніхто, тож це хибне «зайнято». Інваріант не страждає, але вільне місце в цей момент може лишитися непроданим (у прогонах кожне з 4 місць усе ж знайшло переможця через `degraded`). Детерміновано: `2 of 3 nodes down: a key present on the surviving node classifies as busy, not degraded (a lone survivor still answers "taken")`.
- **Розділені голоси б'ють і по lease.** У тесті sweeper-а шість подів одночасно не взяли lease жодного разу в першому раунді; взяв один у другому. Для sweeper-а це нешкідливо: наступний тік.
- **Протухлий лок не заважає другому власнику.** Тести «A stalls…» показують двох одночасних власників одного ключа щита: A ще в транзакції, B уже отримав лок. Захищає лише база.
- **`toolkit.using()` повертає помилку рутини як є,** тож `classify` вважає помилку Postgres усередині рутини недоступністю Redis. Тест: `why the sweeper splits toolkit.using() into acquire() + lock.using(): …`.
- **`acquire()` повертається на кворумі**, запис на третю ноду може приїхати пізніше. Тести, що тримають ключ «вручну», чекають 50 мс перед перевіркою `busy`.

## Звідки які рішення

Рішення зібрано з трьох вихідних дизайнів (Claude, Codex, Gemini; не публікуються).

| Рішення | Звідки | Чому саме так |
|---|---|---|
| Postgres — джерело правди, Redis-лок лише щит на 3 с | Усі троє | Hold на 10 хв у Redis-ключі ламається від рестарту ноди, паузи процесу чи `shutdown()` пода |
| Один `status` на місце, `hold_id` як fencing token | Claude (стаття) | Простіше за `generation` (Codex) і `version` (Gemini) і достатньо: кожен перехід містить `hold_id = $мій` |
| `classify` за голосами нод, `retryCount: 0` | Claude і Gemini незалежно | Інакше «зайнято» не відрізнити від відмови Redis |
| Повтор лише розділених раундів / одна нода | Claude | Виміряно вище: 7–62% раундів без переможця на трьох нодах без повтору (залежно від числа претендентів і jitter) |
| GA як bucket-и з `CHECK` | Claude і Gemini | Codex пропонував `capacity` рядків-одиниць зі `SKIP LOCKED`. Я заміряв обидва на тому самому навантаженні. Bucket-и щоразу заповнювали зону рівно до місткості. Рядки-одиниці — у трьох прогонах із чотирьох теж, а в одному зайняли 99 зі 100 і відмовили 33 запитам, які вмістилися б у залишок. Тож різниця не лише в кількості рядків. Bucket-и — це 8–64 рядки на зону замість 20 000, один `UPDATE` на hold замість вибірки й оновлення N рядків, і явна гарантія відмови: упорядкований fallback-скан каже «sold out», лише коли зоні справді бракує кількості (тест GA перевіряє: залишок менший за будь-який відхилений запит). У `SKIP LOCKED` такої гарантії немає: рядки, заблоковані транзакцією, що потім відкотиться, вважаються зайнятими. Ціна bucket-ів — дві транзакції в гіршому разі |
| Пізня оплата: перехоплення, якщо вільно, інакше refund в одній транзакції | Claude і Gemini | Codex завжди повертав гроші. Це строго, але дорожче для бізнесу, а перехоплення не послаблює жодного інваріанта |
| `paying` захищає місця на час 3-D Secure | Claude | Gemini мав grace 3 хв; окремий статус простіший і не залежить від годинника |
| `pay_deadline` + звірка з PSP | Claude (reconciler) і Gemini (активна звірка) | Без цього `paying` міг би жити вічно |
| Дедуплікація `psp_events` у транзакції ефекту | Усі троє (Codex — inbox) | Тест-антипатерн показує, що окремий крок губить повернення |
| Серіалізація замовлення через `SELECT … FOR UPDATE` | Claude і Codex | Gemini брав Redis-лок `order:{id}`; row lock сильніший і без Redis |
| Ідемпотентність: вставка hold-у першою, `request_hash` | Gemini (вставка першою), Codex (хеш запиту) | Одночасний дублікат чекає на унікальному індексі й отримує той самий hold |
| Деградований шлях: `NOWAIT` під лімітером пода | Claude, з поправкою Codex про rate limiter | Без лімітера всі запити всіх подів ринуть на primary, щойно зникне Redis |
| Sweeper працює й без Redis | (нове тут) | Пакет ідемпотентний, тож краще прибрати двічі, ніж не прибрати |

Від bitmap-кешу зайнятих місць і waiting room тут свідомо відмовився: перше стаття радить як окремий крок, друге — окрема система ([`waiting-room`](../waiting-room)).

## Файли

| Файл | Що |
|---|---|
| [`schema.sql`](schema.sql) | Таблиці й обмеження |
| [`migrate.ts`](migrate.ts) | Свіжа схема на тест, пули з `search_path` |
| [`db.ts`](db.ts) | `withTx`, коди помилок Postgres |
| [`store.ts`](store.ts) | Спільний SQL: впорядковані блокування, звільнення, розподіл GA |
| [`shield.ts`](shield.ts) | `SeatShield`, `SHIELD_TOOLKIT_CONFIG`, `InFlightLimiter` |
| [`inventory.ts`](inventory.ts) | `holdSeats`, `holdGa`, `startCheckout`, `cancelHold` |
| [`payments.ts`](payments.ts) | Webhook-и, refund worker, звірка завислих оплат |
| [`sweeper.ts`](sweeper.ts) | `sweepExpiredHolds` під lease, `releaseExpiredBatch` |
| [`fake-psp.ts`](fake-psp.ts) | In-memory PSP |
| [`seed.ts`](seed.ts) | Схема залу й GA-зони |
| [`test-env.ts`](test-env.ts) | Тестова обв'язка: схема, поди, очікування за годинником бази |

## Що не перевірено

- **Бюджет часу під реальним навантаженням.** `statement_timeout` 1,5 с і TTL 3 с узгоджені арифметично, але пік у тисячі транзакцій на секунду тут не відтворюється.
- **Нода-blackhole** (TCP без відповіді): мертва нода в тестах відмовляє одразу (`ECONNREFUSED`), тож затримку в `operationTimeout` на кожне «зайнято» тут не видно.
- **Розбіжність суми з PSP** і другий справжній платіж за вже оплачене замовлення не обробляються окремо.
- **Абсолютні відсотки розділених голосів** залежать від моделі jitter (рівномірні 0–3 мс на виклик), а не від реальної мережі.
