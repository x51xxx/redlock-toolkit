# Приклади систем на redlock-toolkit: робочий код із тестами

Тут лежать системи, на яких побудовано [статті](https://trishchuk.com/projects/redlock-toolkit/). Це не скетчі: кожна система — робочий код, і кожне твердження статті підтверджує тест на справжній інфраструктурі:
- **три незалежні Redis-ноди** (окремі процеси `redis-server` на вільних портах, без persistence);
- **Postgres** у Docker-контейнері, там, де він є джерелом правди.

Інфраструктуру піднімає й прибирає [`harness/global-setup.ts`](harness/global-setup.ts). Чужих баз і Redis тести не торкаються.

| Система | Патерн | Стаття |
|---|---|---|
| [`ticketing/`](ticketing/) | Короткий лок-щит перед Postgres, який тримає всі інваріанти | [1](https://trishchuk.com/projects/redlock-toolkit/) |
| [`set-lease/`](set-lease/) | Lease на набір ресурсів, fencing на боці ресурсу | [2](https://trishchuk.com/projects/redlock-toolkit/) |
| [`concurrency-limits/`](concurrency-limits/) | Семафор для м'якого ліміту, K mutex-слотів для жорсткої межі | [3](https://trishchuk.com/projects/redlock-toolkit/) |
| [`waiting-room/`](waiting-room/) | Admitter під lease і зсув лічильника за годинником Redis | [4](https://trishchuk.com/projects/redlock-toolkit/) |
| [`latch-fan-in/`](latch-fan-in/) | Latch як тригер fan-in, ідемпотентний фінальний крок і reconciler | 5 (у роботі) |

Спільне:
- [`shared/lock-failure.ts`](shared/lock-failure.ts) — тонка обгортка, яка зводить помилки `acquire()` до `busy` або `degraded` (`classify`, `acquireOrClassify`). Саму класифікацію з 1.2.0 робить бібліотека: `ConsensusError.kind` (`busy` / `split` / `unavailable`), `isResourceLocked()` і `splitRetries` для розділених раундів. Тести: [`shared/lock-failure.test.ts`](shared/lock-failure.test.ts).
- [`harness/redis.ts`](harness/redis.ts) — лише для тестів: toolkit «як у окремого пода», модель мережевого розкиду (`jitterMs`), унікальні префікси ключів.

## Запуск

Потрібні `redis-server` у `PATH` і Docker.

```bash
pnpm run test:examples                                                    # усі системи
pnpm vitest run --config examples/systems/vitest.config.ts ticketing       # одна
```

Можна підставити свою тимчасову інфраструктуру: `EXAMPLES_REDIS_PORTS=7001,7002,7003`, `EXAMPLES_PG_URL=postgres://…`. Не вказуйте тут спільні дані: тести пишуть ключі й створюють та видаляють схеми.

Основний набір тестів бібліотеки (`pnpm test:run`) ці приклади не запускає.

## Правила прикладів

- Код застосунку імпортує бібліотеку з `../../../src/index`, тож тести перевіряють поточний код із робочої копії.
- Зовнішні системи без Redis і Postgres (PSP, git remote, сховище об'єктів, банк, GPU) мають маленькі чесні реалізації з тією семантикою, на яку спирається дизайн. Їхні файли мають префікс `fake-`.
- Тести на безпеку перевіряються строго: жодного подвійного власника, оверселу чи втраченої оплати. Імовірнісні величини, як-от частку розділених голосів, тести вимірюють і друкують.

Ранні скетчі трьох авторів (Claude, Codex, Gemini), з яких виросли ці системи, не публікуються. Розділи «Звідки ідеї» в README систем посилаються на них за назвами.
