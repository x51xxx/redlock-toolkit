# Ліміти одночасності: м'який і жорсткий

Робочий код і тести на справжніх Redis-нодах для статті [«М'який і жорсткий ліміт»](https://trishchuk.com/projects/redlock-toolkit/). Версія бібліотеки — `@trishchuk/redlock-toolkit` 1.3.0 (робоче дерево `src/`).

## Бюджет чи межа

- **М'який ліміт (бюджет).** Перевищили — отримали відмову й повторили. NVENC-сесії на GPU-пулі, запити до LLM на ключ, прогріви моделей. Тут підходить семафор бібліотеки.
- **Жорсткий ліміт (межа).** Перевищили на одну — простій. Банк блокує сертифікат на четвертій одночасній SFTP-сесії. Тут семафор-лічильник на кількох нодах не годиться, потрібні K окремих mutex-слотів: власна обгортка `withSlot` або `acquireSemaphore` з `mode: 'slots'` (з 1.2.0).

## Скільки власників пускає семафор на кворумі

Цей розділ — про типовий режим `counter`.

Кожна нода рахує власників сама й пускає, якщо в неї менше K. Кожен власник займає місце щонайменше на Q = ⌊N/2⌋+1 нодах, кожна нода має K місць. Отже власників не більше ⌊N·K/Q⌋, і цю межу можна досягти без жодної відмови.

| Ноди N | Ліміт K | Максимум ⌊N·K/Q⌋ | Відтворено в тесті |
|---:|---:|---:|---|
| 3 | 2 | 3 | так, детерміновано; кожна нода тримає рівно 2 |
| 3 | 3 | 4 | так: банк із лімітом 3 блокує сертифікат |
| 3 | 8 | 12 | так, детерміновано |
| 3 | 12 | 18 | так, детерміновано |
| 5 | 3 | 5 | так, але 5 «нод» — це 5 логічних баз на 3 процесах redis-server (емуляція) |
| 1 | K | K | так: 40 задач, пік рівно K, жодної відмови GPU |

Як відтворено. Тестовий «шлюз» (`Gate` у `test-helpers.ts`) тримає кожен виклик скрипта пари (под, нода), доки тест не пропустить його. Тест пропускає на кожну ноду спершу «її» K претендентів, потім решту, коли нода вже повна. Розклад генерує `overAdmissionPlan`: обходимо ноди по колу K разів і ріжемо послідовність на групи по Q. Це той самий ефект, що дає мережевий розкид, тільки без sleep-ів. Наприкінці пізній претендент без шлюзу отримує `SemaphoreFullError`: межа — це стеля, а не витік.

З випадковим розкидом 0–5 мс (6 претендентів, K=2, 3 ноди, 300 раундів) більше K власників було у 12–17 раундах із 300 (4–6%). Більше трьох не було ніколи, і це перевіряється строго.

## Дизайн

### М'який ліміт: `soft-budget.ts`

`SoftBudget.run(job, identifier?)` бере permit через `acquireSemaphore`, виконує задачу в `permit.using()` і передає їй справжній `AbortSignal` (місток у `abort-bridge.ts`). До `identifier` він додає назву ресурсу (знахідка 3). Конструктор перевіряє `autoExtendThreshold < ttl − 100`: `permit.using()` цього не робить (і в 1.3.0) і за замовчуванням бере поріг 500 мс.

`maxHolders(N, K)` рахує найгірший випадок, `safeMaxPermits(N, фізична_межа)` — найбільше K, яке в нього вкладається.

Фейковий ресурс — `FakeNvencPool` (`fake-nvenc.ts`): фізична межа сесій, а зайва сесія отримує `EncoderBusyError`, тобто відмову й повтор, а не аварію.

### Жорсткий ліміт: `hard-slots.ts`

`withSlot(toolkit, pool, slots, fn, options)`:
- слоти `<pool>:slot:0..K-1` пробуються у випадковому порядку, кожен через `acquireOrClassify` зі `shared/lock-failure.ts`: `retryCount: 0`, розділені раунди повторює бібліотека (`splitRetries`);
- `degraded` → `LockServiceUnavailableError`, і `fn` не викликається. Без lock-сервісу сесія не відкривається;
- усі слоти зайняті → пауза `idleBackoffMs`, після `deadlineMs` → `NoFreeSlotError`;
- `fn(signal, slot)` отримує `AbortSignal`, який спрацьовує, коли слот втрачено. Від цієї миті слот може належати іншому, тож сесію треба закрити одразу;
- `autoExtendThreshold < ttl − 100` перевіряється **до** захоплення. `Lock.using()` перевіряє це вже після захоплення, і слот лишається зайнятим на весь TTL (тест нижче).

Викликач передає `slots = BANK_LIMIT − 1`: один слот у запасі на «привида», тобто процес на паузі, чий слот уже забрав інший.

Фейковий ресурс — `FakeBank` (`fake-bank.ts`): рахує відкриті сесії й пік. Якщо одночасно відкрито більше `limit`, банк фіксує порушення й блокує сертифікат: усі наступні сесії отримують `CertificateLockedError`.

## Твердження → тест

Тести лежать у `soft-budget.test.ts` (S) і `hard-slots.test.ts` (H). Назви цитуються дослівно.

| Твердження статті | Тест | Результат |
|---|---|---|
| Семафор на здорових нодах пускає ⌊N·K/Q⌋, і жодна нода нічого не порушує | S: `N=3, K=2: a semaphore on healthy nodes admits ⌊N·K/Q⌋ = 3 holders…` (і K=8, K=12, N=5) | підтверджено |
| Досить звичайного мережевого розкиду, відмова не потрібна | S: `N=3, K=2 with random 0–5 ms network jitter: over-admission happens without any failure, and never exceeds ⌊N·K/Q⌋ = 3` | підтверджено (4–6% раундів) |
| Семафор із K = ліміту банку відкриває четверту сесію | H: `a semaphore with maxPermits = bank limit (3) on 3 healthy nodes opens a 4th session and locks the certificate…` | підтверджено |
| На одній ноді перекосу немає | S: `one node: 40 jobs from 8 pods with jitter never run more than K=4 encoder sessions at once (strict), and K is actually reached` | підтверджено |
| Протухлі permit-и прибираються за часом Redis; под упав — слот звільниться після TTL | S: `a pod that dies without release or shutdown frees its permit once the TTL passes by REDIS time (score = TIME + ttl)` | підтверджено |
| Повторне захоплення зі стабільним `identifier` не займає другий слот | S: `re-acquire with the same identifier (a restarted pod retrying the job) refreshes the permit instead of taking a second one` | підтверджено, але див. знахідку 2 |
| `permit.using()` продовжує permit, поки задача працює | S: `permit.using() keeps extending a permit past its TTL while the job runs…` | підтверджено |
| Сигнал треба перетворити на `AbortSignal` | S: `the LockSignal→AbortSignal bridge stops the job when the permit cannot be extended…` | підтверджено |
| Однаковий TTL для всіх: короткий TTL «вбиває» довгий permit (R5) | S: `PINNED 1.3.0 (R5): a short-TTL admission sets PEXPIRE ttl*2 on the whole ZSET…` | підтверджено |
| `shutdown()` відпускає всі permit-и пода | S: `shutdown() releases every permit the pod holds…` | підтверджено, але див. знахідку 3 |
| `SoftBudget.run` додає до `identifier` назву ресурсу, тож одна задача на двох бюджетах тримає два permit-и | S: `SoftBudget scopes the identifier by resource: the same job id on two budgets keeps two permits, and shutdown() releases both` | підтверджено (обхід знахідки 3) |
| Запасний слот покриває одного «привида» | H: `spare slot: with SLOTS = LIMIT − 1 a ghost session that outlives its expired slot brings the bank to exactly LIMIT, without lockout` | підтверджено: пік рівно 3 |
| Без запасного слота той самий «привид» блокує банк | H: `without the spare slot (SLOTS = LIMIT) the same single ghost locks the certificate` | підтверджено |
| Слоти: межа не перевищується | H: `slots: 40 workers from 10 jittered pods on 3 nodes never open more than SLOTS=2 bank sessions at once (strict)…` | підтверджено |
| Вбудований режим `slots` не пускає більше K | H: `the library's own slots: acquireSemaphore with mode: 'slots' and maxPermits = 3 on 3 jittered nodes never admits a 4th holder (strict)…` | підтверджено: 100 раундів, щоразу рівно 3 |
| Вбудований режим `slots` без кворуму нод каже «недоступно», а не «зайнято» | H: `the library's own slots with 2 of 3 nodes dead: ConsensusError with kind 'unavailable', not SemaphoreFullError` | підтверджено |
| Без lock-сервісу — не працювати | H: `slots: with 2 of 3 Redis nodes dead, withSlot refuses with LockServiceUnavailableError and the bank sees zero sessions` | підтверджено |
| Одна мертва нода з трьох не зупиняє роботу | H: `slots: with 1 of 3 nodes dead the quorum still holds and sessions run` | підтверджено |
| Redis відповідає помилкою → на закриття ≈ `autoExtendThreshold` | H: `Redis answering errors: the signal aborts ≈ autoExtendThreshold before the slot expires…` | підтверджено вимірюванням |
| Redis «мовчить» → ≈ `autoExtendThreshold − operationTimeout` | H: `Redis silent (blackhole): the extension waits operationTimeout first, so the window is ≈ T − O…` | підтверджено вимірюванням |
| Правило `autoExtendThreshold > operationTimeout` | H: `threshold below operationTimeout (T = 200, O = 500): only the expiry watchdog fires…` | підтверджено: лишається лише drift |

## Вимірювання

Типовий прогін на ноутбуці, 3 локальні redis-server:

| Що | Значення |
|---|---|
| Детермінований найгірший випадок, N=3: K=2 / 8 / 12 | 3 / 12 / 18 власників, на кожній ноді рівно K |
| Розкид 0–5 мс, 6 претендентів, K=2, 300 раундів | 3 власники у 12–17 раундах (4–6%); 0 власників у 3–8 раундах; 1 власник у 90–113 із 300 раундів (~третина) |
| Одна нода, 40 задач, K=4 | пік 4, відмов GPU 0, ~0,5 с |
| Слоти, 40 сесій, 2 слоти, 10 подів, розкид 3 мс | пік 2, усі 40 завершено, ~1 с |
| Відмова при 2 мертвих нодах із 3 | 1–2 мс (з'єднання відхилено; «повисла» нода коштувала б `operationTimeout`) |
| Вікно на закриття, помилки, T=600, O=250, ttl=1500 | 616–618 мс ≈ T + drift (17 мс) |
| Вікно на закриття, «тиша», T=600, O=250 | 368–369 мс ≈ T − O + drift |
| Вікно на закриття, «тиша», T=200 < O=500 | 18–20 мс: лише drift, сигнал дає watchdog закінчення |
| Падіння пода, ttl=800 | слот вільний через 802–803 мс |
| «Привид» + слоти, ліміт 3 | 2 слоти: пік 3, без блокування; 3 слоти: пік 4, сертифікат заблоковано |

Вікно виміряно як PTTL ключа слота на справжніх нодах у мить, коли спрацював сигнал. «Тиша» реалізована проксі, що ковтає `evalsha` ще до відправки (`NodeFault`, режим `blackhole`). Тож Redis не продовжує ключ «за спиною», і вимірюється саме T − O.

## Знахідки (1.3.0)

1. **Семафор на кворумі дає не лише «забагато», а й «замало».** З розкидом 0–5 мс приблизно в третині раундів пройшов один власник при K=2, а в 1–3% — жодного. Це той самий розділ голосів, що й у mutex. Перша версія статті згадувала для семафора лише «забагато»; тепер стаття описує обидва випадки.
2. **Повторне захоплення з тим самим `identifier` не продовжує життя ZSET.** Гілка «вже тримаю» робить `ZADD` без `PEXPIRE`. Якщо ключ ніхто інший не чіпає (чужий вхід або `extend` знову ставлять `PEXPIRE`), permit, який лише перезахоплюють, зникає через 2×ttl після першого входу, хоча локально він ще дійсний: `expiration` пізніше за кінець ключа. Після цього при K=1 заходить другий власник. Тест: `PINNED 1.3.0: a refresh-only re-acquire does not move the ZSET expiry…`. `permit.using()` і `extend()` роблять `PEXPIRE`, тому там проблеми немає. Висновок: продовжуйте permit через `using()`/`extend()`, а не повторним `acquireSemaphore`.
   Ще одна сторона того самого: дві живі спроби з одним `identifier` (скажімо, повторна доставка задачі) ділять один permit. Перша, відпускаючи свій, звільняє слот під другою. Тест: `PINNED 1.3.0: two live attempts with the same identifier share one permit…`. Стабільний identifier рятує від подвійного слота при повторі, але не робить дублікат задачі безпечним.
3. **Permit-и в пам'яті пода індексовані за `identifier`.** Один стабільний `identifier` на двох семафорах (скажімо, `pod:job` для `gpu` і `llm`) лишає один запис у `activeSemaphores`. `shutdown()` відпускає лише останній permit, перший живе до TTL. Тест: `PINNED 1.3.0: permits are tracked by identifier…`. Додавайте до identifier назву ресурсу; `SoftBudget.run` так і робить (тест `SoftBudget scopes the identifier by resource…`).
4. **`Lock.using()` перевіряє `autoExtendThreshold` після захоплення,** і відхилений лок лишається в Redis на весь TTL. Тест: `PINNED 1.3.0: Lock.using() validates autoExtendThreshold only after acquire…`. `toolkit.using()` з 1.3.0 перевіряє до захоплення, `lock.using()` окремо — ні. `withSlot` перевіряє це заздалегідь. `permit.using()` не перевіряє взагалі.
5. **Помилка в сигналі.** Втрачений permit дає `signal.error` типу `ConsensusError` («0/1 votes»), а не `PermitExtensionError` (тест про місток). Втрачений лок дає `LockExtensionError`, а якщо спрацював watchdog — `LockExpiredError` (тести вікна на закриття).
6. **Приклад із GPU у статті.** Максимум за формулою — K = 11: ⌊3·11/2⌋ = 16, рівно фізична межа (`safeMaxPermits(3, 16) = 11`). K = 10 лишає ще одну сесію запасу на хвіст після втрати permit-а, про який каже коментар у статті. Варто сказати це явно, щоб читач не вважав 10 результатом формули.
7. **Висновок статті про вікно закриття тепер виміряний, а не лише виведений з коду.** Додатково: якщо порушити правило T > O, watchdog усе одно сповістить, але лише за drift = 1% TTL + 2 мс до звільнення слота.

## Застереження 1.3.0

- Однаковий TTL для всіх власників одного семафора в режимі `counter` (R5).
- Однаковий `mode` у всіх клієнтів одного семафора: `counter` і `slots` пишуть різні ключі.
- Продовження — через `permit.using()`/`extend()`, не повторним `acquireSemaphore` (знахідка 2).
- `identifier` унікальний для пари (ресурс, задача) (знахідка 3).
- `retryCount: 0` для слотів: зайнятий слот означає «спробуй інший», а не «чекай на цей».
- `getSemaphoreStatus` читає лише першу ноду.
- Сигнал `using()` — не `AbortSignal`: потрібен місток.
- Запасний слот покриває одного «привида» (це перевірено), але не корельовану відмову: заморожений хост із двома власниками, рестарт усіх нод без persistence. Тести цього не моделюють.
- «Тиша» Redis у тестах — клієнтський проксі, а не справжній мережевий розрив; N=5 — емуляція логічними базами.

## Запуск

```bash
cd <корінь репозиторію>
pnpm vitest run --config examples/systems/vitest.config.ts concurrency-limits
pnpm exec tsc --noEmit 2>&1 | grep "examples/systems/concurrency-limits"   # має бути порожньо
```

Harness сам піднімає три одноразові redis-server на вільних портах. Postgres цій директорії не потрібен. Увесь набір — 30 тестів, ~17 с тестового часу.

## Файли

| Файл | Що |
|---|---|
| `abort-bridge.ts` | `toAbortSignal(LockSignal)` і `work(ms, signal)` |
| `soft-budget.ts` | `SoftBudget`, `maxHolders`, `safeMaxPermits`, `quorum` |
| `hard-slots.ts` | `withSlot`, `LockServiceUnavailableError`, `NoFreeSlotError` |
| `fake-bank.ts` | банк із жорсткою межею й блокуванням сертифіката |
| `fake-nvenc.ts` | GPU-пул із фізичною межею NVENC-сесій (м'яка відмова) |
| `test-helpers.ts` | `Gate`, `overAdmissionPlan`, `NodeFault` (error/blackhole), `kit`, `connectDb`, `preload`, `redisNow` |
| `soft-budget.test.ts` | семафор: перекіс, одна нода, TTL, повторне захоплення, R5, shutdown |
| `hard-slots.test.ts` | слоти: банк, «привид» і запасний слот, деградація, вікно на закриття |

## Звідки ідеї

| Ідея | Оригінал (ранні скетчі, не публікуються) |
|---|---|
| Банк host-to-host, K = ліміт − 1 mutex-слотів, «не семафор», чесне порівняння з gateway-процесом | Claude, UC2 (`claude/README.md`, `claude/use-cases.ts`) |
| Місток `LockSignal → AbortSignal`, семафор для прогріву моделей як м'який ліміт | Codex, 03 voice model warm-up (`codex/03-voice-model-warmup.ts`) |
| NVENC-пул: K нижче фізичної межі для кворуму, стабільний `identifier = pod:job` | Gemini, 01 GPU session lease (`gemini/01-gpu-session-lease.ts`) |
| Ручний повтор розділених раундів, відмова працювати без lock-сервісу, вікно T / T − O | стаття 03 і `shared/lock-failure.ts` |
| Відтворення R4b порядком приходу на ноди | `tests/audit-2026-11-regression.test.ts` (там затримками, тут шлюзом) |
