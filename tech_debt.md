# ============================================================
# FILE: tech_debt.md
# ROLE: Technical debt registry, post-mortems, and architectural decision records
# ============================================================

## 1. Протокол разработки (от Самсонова Николая):

1. Старайся писать код на классах по принципами ООП. (но без фанатизма). Код должен быть написан таким образом, что отдельное решение (в виде класса или модуля) (например узел тг интерфейса) можно бы было легко интегрировать в другой проект. Это решение -- класс или модуль -- должен быть легко тестируемыми. Первый принцип SOLID -- принцип единой ответствености самый главный.
2. Конфиги, при инициализации читай напрямую при помощи [''] а не get(..., default) 2.1. Смежный принцип. Прежде чем задавать дефолт в боевом коде (уже в самой логике) нужно тщательно думать о последствиях этого дефолта, документировать и согласовывать со мной как со старшим Тим Лидом. 2.2 Вытекает из предыдущего. Золотое правило всех дефолтов -- None type. Абсолютное зло -- 0. Ноль надо всегда согласовывать потому что это скрытая бомба.
3. В коде не должно быть магических переменных и констант -- все выносим на свет Божий в конфиги.
3.1. Не должно быть двойного объявления констант, за исключением дефолтов, которые в свою очередь должны быть заданы явно в конфигах. В коде не должно быть двойных источников истины.
4. Каждый файл -- новые и старые помечаем шапкой вверху с именем-путем файла (путь относительно проекта) и коротко ролью. (без дублирования шапки)
5. Жесткое соблюдение семантики имен и системы измерений (Никакой каши!):
   - Суффикс `_pct` — строго **проценты от ста** (`0.50` = 0.5%, `1.0` = 1.0%).
   - Суффикс `_ratio` / `_rate` — строго **доли от единицы** (`0.0050` = 0.5%, `0.01` = 1.0%).
   - Имя любой переменной (в `cfg.json`, коде, аргументах функций и ключах словарей) обязано прямо отражать математическую суть. Категорически запрещено хранить доли (`0.005`) в переменных с суффиксом `_pct` и наоборот.
   - Никакой скрытой или эвристической «нормализации» (пытаться угадать, что имел в виду оператор): кодовая база строго и буквально исполняет инструкцию конфига, а не пытается быть «умнее» конфигов и оператора. В подсказке конфига (`_desc`) помимо семантики имени обязательно приводится наглядный числовой пример единицы измерения (например, введите `0.0050` для `0.5%` в `_ratio`, либо `0.50` для `0.5%` в `_pct`).
6. Единая система измерений внутри логических групп:
   - Все сущности чисел, объединенные определенной логической группой (пороги входа, спреды, проскальзывания, стоп-лоссы, комиссии, PnL), должны быть приведены к единой системе измерений внутри этой группы. То же касается временного формата (если в миллисекундах, то везде в миллисекундах и т.п)
   - В HFT-ядре априори предпочтительно использовать доли от единицы (`_ratio` / `_rate`), чтобы исключить лишние операции с множителем 100 или 1/100 в циклах вычислений.

7. После каждой правки агент сам должен коммитить изменения в текущую ветку.

8. Серьезные изменения кодовой базы должны сопровождаться планом имплементации с подробными примерами реализации, вариантами реализации и открытыми вопросами.

9. Агенту строго **ЗАПРЕЩЕНО** самостоятельно выполнять команды `git push`

10. Жесткие ограничения на длину файлов кода:

    - **Абсолютный верхний лимит:** 600 строк кода на один файл. Превышение лимита — признак архитектурного перекоса, требующий немедленной декомпозиции. Временное исключение может составить файл Оркестрации.
    - **Золотой стандарт:** 150 – 450 строк кода. Код должен быть компактным, модульным, атомарным и легко кэшироваться ИИ-моделями (Prompt Caching).

11. **Частный случай для трейдинг-разработки — строгая работа от сайзов без плеча:**
    - В боевых/бумажных паспортах и расчётах позиций **запрещено умножать размер позиции на плечо** (`notional * leverage` / `risk * leverage` / скрытая маржинальная математика) — работаем исключительно с прямыми номинальными сайзами и риском в USDT (`risk_parity_grid`, `reinvest`, `fixed`).
    - Поле плеча допустимо **только** в одном из двух случаев:
      1. В **бэктесте** — исключительно для детерминации маржинальных ликвидаций/ограничения свободной маржи;
      2. В боевых/бумажных конфигах — исключительно как декоративная подсветка с префиксом `_` (вид `_leverage_display`, `_desc_*`), никогда не участвующая в расчёте объёма ордеров.







=====================================================

Пилим бота. Суть: классический гридовый бот в основе, в качестве определителя направления -- индикатор цепей Маркова. Стоп-лосс и край сетки (можно с + 1 зазором размера сетки). Соотношение верхней разгрузочной зоны сетки по отношению к нижней закупочной зоны сетки нужно подумать (возможно в зависимости от силы тренда Маркова или от удаленности-приближенности к неким локальным хаям-лоям или даже на основании индикатора PVVR -- профиль визибл волюм рендж).

Источник по Маркову -- C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\Mario

Грида пиши самописного модульного классового, пользуйся стандартными по этой части решениями. Генерация грида должна поддерживать несколько вариантов ребута:
  1. Шаг сетки в % + количество уровней + пропорция верхней зоны к нижней. Способ построения простой арифметический
  2. Кастомный, где границы сетки и их объемы прописаны заранее в джейсоне и могут быть например с более широкими отступами и геометрическими по фибоначчи

Идеи для реализации сеточного модуля смотри тут:

C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\sax_grid_bot

пул монет:

            "symbols": [
                "ADAUSDT",
                "SOLUSDT",
                "AVAXUSDT",
                "DOGEUSDT",
                "1000SHIBUSDT",
                "HBARUSDT",
                "SUIUSDT",
                "UNIUSDT",
                "XRPUSDT",
                "BCHUSDT",
                "BNBUSDT",
                "ETHUSDT",
                "LINKUSDT",
                "XLMUSDT"
            ]

Принцип работы бота:

В режиме монитора ожиждается сигнал по Маркову (строго Лонг либо Шорт), генерится сетка под капотом и выставляется с соблюдением минимального рейт лимита для бинанса. Кусок котлеты на выделенный на сетку капитал расходуется на открытие позиции по маркету сразу (ну классика построения сетки). если на момент отработки одыной сетки (например лонговой) пришел сигнал по той же монете соответственно шортовый то построенесмежной сетки или скипинг должен детерминироваться параметром паспорта hedge_mode: true | false (это не то чтобы биржевой хедж а концептуальный). Торгуем исключительно в режиме хеджирования (то есть сами апи адапторы). Брать апи -- либо в проектах Хрон либо в Марио -- оно рабочее и проверенное.

Обязательно: создать классы моделей -- статы позиции с флагами идемпотентности вроде pending (момент когда пришел сигнал но ще поза не открыта), флаг in_position, направдленность и координаты сетки, включая текущий индекс прогресса. Дальше, эту стату нужно дублировать в джейсоне то есть на жесткий диск, во-первых для доступа к рантам-кишкам для оператора, во-вторых, что главное -- для ресторации данных позиции после перезапуска бота.

Если монета в стороно-позиции и был повторный сигнал по этой монете по той же стороне позиции (например лонг -- лонг, шорт -- шорт), то повторный вход скипается (в частности для того и флаги идемпотентности).


Жизненный цикл позиции: дефолтная модель статы, сигнал-пендинг, вход в позу, генерация сетки, мониторинг сетки, мониторинг статуса позиции (если по какой либо причине закрылась то остаточные лимитные ордера подчищаем, и стату сбрасываем до дефолтной, данные безопасно и идемпотентно записываем в аналитику). если сетка отработала по последнему краю разгрузочного уровня сетки и позиции ноль то стату сбрасываем до дефолта и также фиксируем аналитику. Если на момент отработки этого края остался кусок позиции в размере меньше 1го уровня сетки (кусочка позы выделяемого на уровень) то этот остаток принудительно ликвидруем по маркету то сбрасываем лимитки (на всякий случай), сбрасываем стату и фиксируем аналитику. Если цена коснулась стоп лосса то позу принудительно ликвидируем по маркету и повторяем тот же рутинный жизненный цикл позиции (отмена лимиток, сброс статы и аналитика). лучше всего это реализовать в виде машины состояний с четкими инвариантами сценариев.

Аналитика: оставь некий минмум, необходимый для отчета. Табло (дашборд) аналитики должен мочь обновляться кнопкой (как в проекте Марио)

Тг интерфейс -- +- как в проекте Марио (перенесешь и минимально модифицируешь).

Источник состояния позиций и лимиток -- смотри как в проекте Хрон (у Марио наверное тоже есть) -- C:\Users\user\Desktop\My_Pro\HP_EliteBook_735_old\MY\HRON_3\cron3


Составь подробный план имплементации и согласуй тонкие вопросы.

---

## 2. Реестр архитектурных решений (ADR) и статус имплементации

- **ADR-001 (Механика сетки и лечение топологии):** Реализована классическая **Ping-Pong** сетка на биржевых `LIMIT`-ордерах (`CORE/GRID/topology_healer.py` + `CORE/FSM/grid_order_executor.py`). В рантайме (`CFG/runtime/<slot_id>/<sym>.json`) жёстко фиксируются точные ценовые уровни и ползунок `cur_grid_index`. При сработке лимиток по `UserDataStream` (`ORDER_TRADE_UPDATE`) и после рестарта (`ExchangeReconciler`) сетка **не пересобирается с нуля**, а перепроверяется ползунок и точечно закрываются дыры/дубли строго на сохранённых ценах.
- **ADR-002 (Пропорции зон и отдельные паспорта под бэктест):** Реализованы все 5 полиморфных стратегий (`static`, `markov_strength`, `local_extremes`, `vpvr_profile`, `hybrid`) и разнесены по отдельным паспортам в `MarioGridBot/CFG/strategies/` (`markov_grid_arith_static.json`, `markov_grid_arith_markov_strength.json`, `markov_grid_arith_vpvr.json`, `markov_grid_arith_hybrid.json`, `markov_grid_fibo_custom.json`).
- **ADR-003 (Роль Маркова и каденс):** Марков (`CORE/MARKOV/`) работает строго как определитель входа и направления (`LONG`/`SHORT`) с каденсом `00:00 UTC` на 4H свечах (прогрев 220д, паритет с `Mario`). Открытая сетка сопровождается автономно до края разгрузки или SL.
- **ADR-004 (Край разгрузки и деструктивные позиции):** Любой остаток на краю разгрузки (`< 1` уровня или `>= 1` уровня) принудительно ликвидируется по `MARKET` с отменой лимиток и идемпотентной записью цикла. Деструктивные позы без сетки в рантайме по пулу монет не усыновляются — лимитки отменяются, остаток ликвидируется `MARKET`, стейт сбрасывается в `IDLE`.
- **ADR-005 (Сайзинг, плечо, единицы измерения):** Плечо и тип маржи бот не трогает; реализованы 3 режима бюджета (`fixed`, `reinvest`, `risk_parity_grid` по границе риска до SL). `max_open_grids` считает стороны (сетки). В JSON-конфигах все процентные параметры заданы строго с суффиксом `_pct` (проценты от 100) с `_desc_*`, явная конвертация `/ 100.0` выполняется на границе `StrictConfigLoader`.
- **ADR-006 (Структура кластера и графики):** Заложены отдельные пакеты `MarioGridBot/` (боевой LIVE HEDGE), `MarioGridPaper/` (заглушка) и `MarioGridBacktest/` (заглушка). В аналитике и TG-дашборде реализованы кнопка `🔄 Обновить` и генератор графика эквити `matplotlib` (`ANALYTICS/plotter.py`).
- **ADR-007 (Строгое разделение слоёв: Логика — Интерфейс — База данных):** Проведён рефакторинг по принципу Ports & Adapters с нулевыми межслойными утечками:
  - **Логика (`CORE/` + `ANALYTICS/`):** Чистый домен без импортов `API`, `TG`, `STORAGE` и без HTML/дисковой записи. Введены единые DTO и доменные события (`CORE/events.py`) и контракты `typing.Protocol` (`CORE/ports.py`: `ExchangeBrokerPort`, `RuntimeStateStorePort`, `SpecCacheStorePort`, `AnalyticsStorePort`, `RuntimeControlPort`, `BackupExportPort`, `DomainEventSink`). Устранена циклическая зависимость `CycleFinalizer ↔ GridLifecycleFSM` и вызовы приватных методов из `reconciler.py`.
  - **База данных (`STORAGE/`):** Все атомарные операции диска (runtime JSON, кэш спецификаций, JSON/CSV аналитика, траектория эквити, бэкапы) вынесены в `STORAGE/{json_io,runtime_store,spec_cache_store,analytics_store}.py`.
  - **Интерфейсы (`API/` + `TG/`):** `API/` зависит только от `CORE.{events,models,config_loader}`; `TG/` работает как Dumb View строго через `RuntimeControlPort` / `BackupExportPort`, а HTML-рендеринг событий вынесен в `TG/alert_formatter.py`.
  - **Composition Root (`MarioGridBot/runtime.py`):** Сборка всех слоёв и подписка TG-алертов на `DomainEventSink` вынесены из `CORE/` на верхний уровень.
  - **AST-страж границ (`tests/test_architecture_boundaries.py`):** Автоматический тест гарантирует `0` нарушений графа импортов, `0` HTML и дисковых записей в `CORE/`, `0` прямых записей в `ANALYTICS/`, наличие `# Path:`/`# Role:`, лимит `<= 600` строк и отсутствие `.get(` в `config_loader.py`.
- **ADR-008 (Продакшен-харднинг боевого контура):**
  - `fetch_open_orders()` возвращает `Optional[List[...]]` (`None` при сбое REST/сети); `ExchangeReconciler` и `PositionLifecycleFSM` откладывают ремонт при `None` вместо дублирования сетки.
  - `CycleFinalizer` выполняет до 3 попыток `MARKET`-ликвидации с округлением `stepSize` и возвращает `None` при провале — `LifecycleFSM` сохраняет статус `ACTIVE` для немедленного повтора и никогда не обнуляет незакрытую позицию в `IDLE`.
  - `OrderValidator.validate_batch_create(..., expected_count=...)` гарантирует сохранение длины чанка при сбое HTTP/таймауте без сдвига `orderId` между уровнями сетки.
  - Устранена гонка `ACCOUNT_UPDATE ↔ ORDER_TRADE_UPDATE`: `position_qty` синхронизируется авторитетно без двойного учёта, а ранний `ACCOUNT_UPDATE (pa=0)` на крайнем разгрузочном уровне корректно классифицируется как `EDGE_TP` (проверкой исчезновения `edge_lvl.order_id` из открытых ордеров).
  - Live 4H-свечи переведены на официальный биржевой `<sym>@kline_<tf>` (точные OHLCV с реальным объёмом для VPVR/Маркова + REST-догонялка при реконнекте WS); `BinanceUserDataStream` переведён на нативный `ws.receive(timeout=5.0)`.
  - `IncomeCollector` режет длинные циклы (> 7 дней) на чанки `<= 6` дней с дедупликацией сделок/фандинга и паузой `settle_delay_sec` под индексацию свежей `MARKET`-сделки. Все 7 кейсов покрыты регрессионными тестами в `tests/test_prod_hardening.py`.
- **ADR-009 (Бумажный бот `MarioGridPaper`):** Закрыт `[TD-PAPER-1]`. Реализован полноценный бумажный бот поверх общего ядра `MarioGridBot/CORE` + `STORAGE` + `ANALYTICS` + `TG`:
  - `MarioGridPaper/BROKER/paper_broker.py` + `MarioGridPaper/STORAGE/paper_broker_store.py` реализуют `ExchangeBrokerPort` и `IncomeCollectorPort` (виртуальный HEDGE-стакан на живых тиках, проскальзывание MARKET, maker/taker-комиссии, немедленно-исполнимые лимитки, атомарная персистенция для честного рестарта).
  - `MarioGridPaper/runtime.py` и `MarioGridPaper/CFG/app_paper.json` работают без биржевых API-ключей (публичный Binance WS `@trade` + `@kline_4h` + `exchangeInfo`/`klines`), с отдельной папкой аналитики/рантайма/логов и отдельным Telegram-токеном `TG_TOKEN_PAPER` (`PAPER HEDGE`). Покрыто 5 E2E-тестами в `MarioGridPaper/tests/test_paper_bot.py`.
- **ADR-010 (Потиковый бэктестер `MarioGridBacktest` и прекомпиляция):** Закрыт `[TD-BT-1]`. Реализован потиковый бэктестер поверх общего ядра `MarioGridBot/CORE` (инъекция симулируемых часов `clock_ms`) и read-only сырых архивов `aggTrades` (`Cocand` + `HRON_3`, 0 копирования на диск):
  - `DATA/trade_source.py` читает суточные `.zip` через Polars (8 потоков), 220д 1m-прогрев из `Mario` + `CHERRY_ROD` строго до `start_date`, 8h Funding и спецификации Binance.
  - `ENGINE/precompiler.py` компилирует компактный кэш (`~808 КБ`) 4H OHLCV + Funding + каузальные сигналы `MarkovSignalEngine` с SHA-256 отпечатком и гарантией 0 look-ahead.
  - `ENGINE/corridor_scanner.py` (Numba `@njit`) + `ENGINE/sim_broker.py` + `ENGINE/backtest_runner.py` прогоняют все 5 паспортов в Lockstep за один проход (`597,946,360` трейдов за `216с`, `$0.000000` паритет с RAW-режимом и паритет с `PaperGridBroker` доказаны в `MarioGridBacktest/tests/test_backtest_integrity.py`).
  - Отчёты и сравнение с эталонами `Mario` сохраняются в `MarioGridBacktest/REPORTS/halfyear_tick_comparison.{md,json,png}`.
- **ADR-011 (Полный паритет входного контура Mario и потиковое исследование риска `markov_grid_arith_vpvr`):** Закрыт `[RD-RISK-1]`.
  - В `MarioGridBot/CORE/MARKOV/` полностью перенесён 100% входной стек `Mario`: `IncrementalEMA`, `IncrementalADX`, `calc_atr_volatility_multiplier`, `MarketSentinel` (неторгуемый 4H-барометр `BTCUSDT`: `EMA(50)`, `ADX(14) < 18` CHOP `×0.50`, `LONG vs BTC BEAR ×0.40`, `SHORT vs BTC BULL ×0.50`) и `PortfolioRiskGuard` (`max_same_side_grids`, `max_portfolio_risk_pct`, `dd_throttle`, `funding_guard`).
  - Контур `BTCUSDT` подключён во все 3 приложения (`MarioGridBot`, `MarioGridPaper`, `MarioGridBacktest` + прекомпилятор v2 с кэшированием `sig_vol` и `BTCUSDT` 4H-свечей). Покрыто тестами в `MarioGridBot/tests/test_mario_signal_parity.py` и `MarioGridBacktest/tests/test_backtest_integrity.py` (`$0.000000` паритет JIT vs RAW с активными Sentinel + RiskGuard).
  - Проведено 3-раундовое контролируемое потиковое исследование (18 прогонов × `597,946,360` трейдов, `2026-06-08 .. 2026-12-08`, отчёты в `MarioGridBacktest/REPORTS/vpvr_mario_{parity_ablation,risk_engineering,diversified_frontier}.{md,json,png}`):
    - Полный сигнал Mario на `markov_grid_arith_vpvr` при `risk=2.5%`: `+$1,944.45 (+194.45%)`, `MaxDD 46.02%`, `MinEq $905.80` (`+$112` к MinEq старта), `PF 1.44`, `6/7 +мес` (против `+$2,596.68 / DD 39.91% / MinEq $793.59` без BTC/Vol).
    - Доказан оптимум шага `1.2% × 8` против `1.0% / 1.8% / 2.0% / 2.5%` и преимущество `vol_max=1.0` (без разгона плеча в штиль перед флеш-крашами) + снятие конфликтующего `cap=10%` при `same_side=5`.
    - Создан отдельный паспорт `MarioGridBot/CFG/strategies/markov_grid_arith_vpvr_mario_r15.json` (`risk 1.5% + same_side=5 + funding_guard + vol_max=1.0 + BTC Sentinel`): сжал `MaxDD` до **`20.39%`** и `MinEq` до **`$980.61`** (уровень `Mario Alpha14 21.23% / $981.53`, `6/7 +мес`), при честном `ROI +43.86%` (`PF 1.31`; диверсифицированный аналог `risk=1.0%` без `same_side=5` дал `+52.37% / DD 24.12% / PF 1.40`).
- **ADR-012 (Эволюционный естественный отбор по Кальмару — Gen 1..6, 36 потиковых прогонов × 597.9M трейдов):**
  - В `MarioGridBacktest/run_evolution.py` проведён 6-поколенческий отбор по целевой метрике **Calmar = ROI% / MaxDD%** (`MarioGridBacktest/REPORTS/evolution_gen{1..6}.{md,json,png}`).
  - Доказанные законы естественного отбора для Ping-Pong сеток:
    1. `BTC Sentinel` (`Calmar 5.06`) и `ATR% Vol` (`4.23`) проигрывают чистому Маркову (`6.51`) — сетка зарабатывает именно в `BTC CHOP`.
    2. `step = 1.2% × 8` с `sl_gap = 1.0` и VPVR `[35..75%]` — жёсткий глобальный оптимум (хуже все соседи: `6/10/12` интервалов, `sl_gap 0.5/2.0`, `step 1.0/1.4/1.8/2.0/2.5%`).
    3. `confidence_sizing = true` — реальная альфа (`+50%` Кальмара); `hedge_mode = true` усиливает Кальмар (`6.51 → 6.62`); `funding_guard = true` поднимает `PF`.
    4. Ключевой прорыв Gen 5–6: порог Кауфмана **`ER(18) >= 25%`** (отсёк 48 самых пилообразных циклов, поднял `PF 1.44 → 1.55`, `WR 70.0% → 71.7%`).
  - Создан чемпионский паспорт `MarioGridBot/CFG/strategies/markov_grid_arith_vpvr_er25_hedge.json` (**Classic Ping-Pong + VPVR `[35..75%]` + `ER(18)>=25%` + `hedge_mode=true` + `funding_guard`**, без BTC/Vol):
    - При дефолтном `risk=2.5% / cap=$1200`: **`$3,763.57 (+276.36%)`**, `MaxDD 36.47%`, **`Calmar 7.58`** (уже выше `Mario Alpha14 R15 = 7.49`).
    - При `risk=3.0% / cap=$1200`: **`$3,839.22 (+283.92%)`**, `MaxDD 35.44%`, **`Calmar 8.01`**, `PF 1.55`, `WR 71.7%`, `6/7 +мес`.
    - При консервативном `risk=3.0% / cap=$800`: **`$2,986.39 (+198.64%)`**, `MaxDD 27.69%`, `MinEq $904.74`, **`Calmar 7.17`**, `PF 1.58`.
- **ADR-013 (Пятилетний стресс-тест 2021-11-01..2026-11-18 — критический вердикт против фиксированного шага 1.2%):**
  - Собран 5-летний Lockstep-раннер `MarioGridBacktest/run_fiveyear_1m.py` (`Intrabar1mBacktestRunner` с честным исполнением SL по `stop_loss_price` + 0.01% slippage, откалиброванный на 6M `2026-06..11`: `$2,692`, `WR 72.0%`, `PF 1.46`, и защитой от торговли после обнуления).
  - На полном 5-летнем окне Mario (`1,844` дня, `61` месяц, `145.4M` 4pt-тиков, реальный 8h Funding, старт `$1,000`) **все 5 профилей `markov_grid_arith_vpvr_er25_hedge` показали отрицательное матожидание (`PF 0.85–0.91`, `WR 60–62.6%`)**:
    - `Champ_cap1000_r25_live` / `Champ_comp_r25_nocap`: ликвидация `$0.00` (`-100%`, сгорают в 2022–2024).
    - `Champ_comp_r15_nocap`: `$122.56` (`-87.7%`, `MaxDD 99.94%`, `PF 0.89`).
    - `Champ_comp_r10_nocap`: `$222.06` (`-77.8%`, `MaxDD 89.92%`, `PF 0.91`).
    - `Champ_reinv15_nocap`: `$356.52` (`-64.3%`, `MaxDD 80.04%`, `PF 0.91`).
    - Против эталонов `Mario 5Y`: `Alpha14 R15` = `$15,744` (`+1,474%`, `PF 1.72`), `V2_PROFIT_TRAIL10` = `$14,763` (`+1,376%`, `PF 1.59`), `BASE` = `$9,288` (`+829%`, `PF 1.65`).
  - **Диагноз:** 6M окно `2026-06..12` оказалось аномально спокойным трендом (`WR 72%` > точки безубыточности сетки `~67%`). В волатильных 2022–2024 гг. фиксированный шаг `1.2% × 8` (~4.5% до SL) постоянно выбивало по стопу (`WR 62%` < `67%`), тогда как `Mario` адаптировал стоп к `5*ATR` и не резал трендовые ракеты потолком `EDGE_TP`.
  - **Вывод для прода:** `markov_grid_arith_vpvr_er25_hedge.json` **НЕ пригоден для долгосрочной боевой торговли без переработки геометрии** (отчёты в `MarioGridBacktest/REPORTS/fiveyear_champion_vs_mario.{md,json,png}`).
- **ADR-014 (Единая ATR-Range Ping-Pong архитектура, 3-дневный ребилд и 5-летнее превосходство над Mario Forecast):**
  - Полностью удалены устаревшие `CORE/GRID/zone_ratio_resolver.py` (VPVR/hybrid/markov_strength/extremes/static), `custom_json`/`arithmetic` сетки и `run_vpvr_ablation.py`/`run_evolution.py`.
  - Реализованы чистые SRP-классы: `AtrRangeGridBuilder` (`CORE/GRID/grid_builder.py`, 3 главных параметра: `sl_atr_mult`, `tp_atr_mult`, `target_step_pct` + 3 политики высокого ATR: `cap_sl_pct`, `auto_widen_step`, `strict_skip`) и `GridRangeRebuilder` (`CORE/GRID/grid_rebuilder.py`, периодическая перестройка раз в `rebuild.interval_days = 3` суток в режимах якоря `current_price` и `entry_price` с храповиком `sl_ratchet_only` и жёстким риск-лимитом `+2%`).
  - Подключены в `PositionLifecycleFSM.maybe_rebuild_grids(...)`, `MarioGridBot`, `MarioGridPaper` и `MarioGridBacktest`; доказан `$0.00000000` JIT-vs-RAW паритет с активным 3-дневным ребилдом, а в `BacktestMetricsCollector` добавлена аналитика среднего **Cycle Edge** (`Avg Cycle $`, `Avg ROI%`, `Avg R`, `Payoff`) и декомпозиция `Trend vs Ping-Pong`.
  - Проведено 3-раундовое 5-летнее исследование (`2021-11-01 .. 2026-11-18`, 61 мес., `$1,000`, risk `1.5%`, 14 монет, 8h Funding) + независимый сплит IS (3Y) / OOS (2Y) (`MarioGridBacktest/REPORTS/fiveyear_atr_{r1,r2,r3,is_3y,oos_2y}.{md,json,png}`):
    - **R1 (`2:4 ATR(4H)`):** провал всех 7 архитектур (`PF 0.84–0.88`, `-92%..-100%`) — `2*ATR(4H)` (`~4–5%`) в `2.45×` уже дневного стопа Mario (`13.4%`), а линейная разгрузка режет `Payoff` до `1.16`.
    - **R2–R3 (дневной масштаб `5*ATR(4H)` + асимметрия `1:4..1:6` + 3д ребилд):** прорыв. Абсолютный чемпион **`atr_grid_5x30_curpx_r3d.json`** (`5:30 ATR`, шаг `2.0%`, `cap_sl<=30%`, ребилд 3д `current_price` + храповик SL):
      - **5Y (`RP 1.5% eq`):** **`$25,907.45` (`+2,490.8%`, `CAGR +90.5%`, `MaxDD 43.5%`, `Calmar 57.31`, `GeomC 2.08`, `WR 43.2%`, `PF 1.60`, `Avg Cyc +$29.87`, `Avg ROI +1.73%`, `Avg R +0.226R`, `35/61 +мес`, 2022–2026 в плюсе)** — против единственного бумажного Mario `markov_pure_4h_gmm_conf_antichop_exit_sw_sl5_v3_ratchet5_1h.json` (`Comp RP 2.0% eq`: `$6,203.24 / DD 43.7% / Calmar 11.91 / PF 1.32 / Avg +$2.59`).
      - **5Y (идентичный сайзинг Mario Paper `RP $25 fix, cap $700`):** **`$9,263.89` (`+826.4%`, `MaxDD 40.8%`, `Calmar 20.26`, `PF 1.63`, `Avg Cyc +$9.63`)** против Mario Paper (`$4,828.81`, `+382.9%`, `MaxDD 44.8%`, `Calmar 8.55`, `PF 1.34`, `Avg +$1.90`) — **×2.16 прибыли при меньшей просадке**.
      - **Каденс ребилда лидера `5:30` (5Y):** `2d = $22,500 (DD 39.9%, GeomC 2.14)`, **`3d = $25,907 (DD 43.5%, Calmar 57.31)`**, `5d = $10,781 (DD 52.9%)`, `7d = $12,165 (DD 54.0%)` — доказано плато `2d–3d` с пиком на `3d` (`MarioGridBacktest/REPORTS/fiveyear_leader_rebuild_vs_mario_v3.{md,json,png}`).
      - **6M потиковый прогон (`2026-06-08 .. 2026-12-08`, `597.9M` реальных `aggTrades`, отчёт `MarioGridBacktest/REPORTS/halfyear_champion_vs_mario_v3.json`):**
        - Идентичный сайзинг Mario Paper (`RP $25 fix, cap $700`): **`$2,538.34` (`+153.83%`, `MaxDD 26.50%`, `Calmar 5.80`, `PF 2.64`, `WR 51.3%`, `Avg Cyc +$20.24 / +0.528R`, `76` циклов, `516` ребилдов)** против Mario Paper (`$2,013.95`, `+101.40%`, `MaxDD 17.05%`, `Calmar 5.95`, `PF 2.14`, `WR 67.8%`, `Avg +$5.54`).
        - Текущий профиль `app.json` (`RP 2.5% eq, cap $1,000`): **`$2,637.56` (`+163.76%`, `MaxDD 23.29%`, `Calmar 7.03`, `PF 2.72`, `Avg Cyc +$21.55 / +0.495R`)** против Mario `RP 2.5% eq` (`$2,534.02`, `+153.40%`, `MaxDD 21.07%`, `Calmar 7.28`, `PF 2.43`, `Avg +$8.43`).
        - Консервативный компаундинг `RP 1.5% eq`: `$1,912.30` (`+91.23%`, `MaxDD 18.08%`, `Calmar 5.05`, `PF 2.42`, `Avg Cyc +$10.99 / +0.437R`).
      - **IS (3Y `2021-11..2024-10`):** `#1` — `$4,238.85` (`+323.9%`, `MaxDD 37.5%`, `Calmar 8.65`, `Avg R +0.174R`), обогнал `One-Way` (`$3,533.37`, `+0.144R`).
      - **OOS (2Y `2024-11..2026-11`):** `#1` — `$6,648.55` (`+564.9%`, `MaxDD 38.4%`, `Calmar 14.70`, `PF 1.78`, `Avg Cyc +$15.91`, `Avg ROI +2.48%`, `Avg R +0.313R`), также обогнал `One-Way` (`$6,564.50`, `+0.289R`).
  - В `MarioGridBot/CFG/strategies/` по естественному отбору оставлен **единственный паспорт `atr_grid_5x30_curpx_r3d.json`**; 4 A/B-паспорта перенесены в `MarioGridBot/CFG/artifacts/`; закрыт `[RD-EXIT-1]`.
- **ADR-015 (Out-of-sample проверка `atr_grid_5x30_curpx_r3d.json` на непересекающемся пуле Binance Rank #20–#40 за 5Y + 6M по сырым `aggTrades`):**
  - Собран независимый пул **`RANK20_40_MIX18`** (`18` ликвидных перпетуалов без пересечений с `Mario14` и Top-15: `NEAR, LTC, TAO, QNT, 1000PEPE, AAVE, ENA, ONDO, DOT, ALGO, ICP, WLD, ETC, ARB, JUP, ATOM, INJ, FIL`) + классическая 5Y-когорта **`TIER2_CLASSIC17_5Y`** (`17` альтов с историей с 2021 г.); добавлен синк [`vision_sync.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/DATA/vision_sync.py), [`alt_pool_sync.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/DATA/alt_pool_sync.py) и раннер [`run_alt_pool_study.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/run_alt_pool_study.py).
  - **6M по сырым `aggTrades` (`2026-06-08 .. 2026-12-08`, `497,060,211` трейдов, `220d` 4H прогрев, 8h Funding, старт `$1,000`, отчёт [`alt_pool_6m.md`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/REPORTS/alt_pool_6m.md)):**
    - `RANK20_40_MIX18` **обогнал контроль `Mario14` во всех 4 режимах сайзинга**: `app.json (RP 2.5%, cap $1k)` = **`$3,138.69 (+213.87%, MaxDD 38.43%, PF 3.01, WR 53.8%, Avg Cyc $+26.73 / +0.508R)`** против `Mario14` `$2,637.56 (+163.76%)`; `RP 1.5% eq (c=10)` = **`$2,592.17 (+159.22%, MaxDD 22.50%, Calmar 7.08, PF 3.72, Avg R +0.601R)`** против `Mario14` `$1,912.30 (+91.23%)`; `RP 1.5% eq (c=15)` = **`$3,065.58 (+206.56%, MaxDD 30.31%, Calmar 6.81, PF 3.34, 5/7 +мес)`**; `RP $25 fix (cap $700)` = `$2,731.32 (+173.13%, PF 2.82)` (`16/18` монет в плюсе, топ: `ARBUSDT $+406`, `FILUSDT $+330`, `NEARUSDT $+274`).
    - Калибровка `1m-4pt` vs `aggTrades` на `T2_18_RP15_c10` разошлась всего на **`$19.63` (`0.76%`)**: `$2,572.54` vs `$2,592.17`, `81` vs `81` циклов, `PF 3.68` vs `3.72`.
  - **5Y (`2021-11-01 .. 2026-12-08`, `1,864` дня, `1m-4pt`, отчёт [`alt_pool_5y.md`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/REPORTS/alt_pool_5y.md)):**
    - Контроль `M14_RP15_c10` на 62 мес.: **`$29,223.54` (`+2,822.3%, CAGR +93.7%, MaxDD 43.5%, Calmar 64.94, PF 1.68`)** против `RANK20_40_MIX18`: `fix25` = `$4,667.69 (+366.8%, MaxDD 74.1%, PF 1.27)`, `RP15_c10` = `$3,704.46 (+270.4%, MaxDD 66.2%, PF 1.29)`, `live25` = `$3,455.10 (+245.5%, MaxDD 83.7%, PF 1.21)`, `RP15_c15` = `$2,458.89 (DD 78.8%)`.
    - На чистой 5Y-когорте `TIER2_CLASSIC17_5Y` (`RP15` = `$1,409.12, DD 77.4%, PF 1.08`), а `live25 (RP 2.5%, min_notional $150)` слил до `$0.00` в 2022 г. — выявлена структурная уязвимость Tier-2 альтов в криптозиму 2021–2023 гг. (и опасность завышенного `min_notional=$150` при сниженном эквити), тогда как на свежем 6M трендово-импульсном рынке 2026 г. Rank #20–#40 даёт мощную диверсифицирующую альфу поверх `Mario14`.
  - **A/B оптимизация риск-профиля Tier-2 (5Y + IS/OOS + 6M сырые `aggTrades`, [`run_tier2_ab.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/run_tier2_ab.py), отчёт [`tier2_ab_study.md`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/REPORTS/tier2_ab_study.md)):**
    - Проверены `8` риск-конфигураций без изменения паспорта `atr_grid_5x30_curpx_r3d.json`:
      - **`T2_18_RP12_c10` (`18` монет, `RP 1.2% eq`, `min=$60`, `c=10`):** **#1 по 5Y EndEq и Calmar** — `5Y $3,916.61` (`DD 53.6%`, `Calmar 5.45`, `PF 1.37`), `IS 3Y +1.4% / 43.6%`, `OOS 2Y +238.9% / 29.5%`, `6M aggTrades $2,161.04` (`+116.1%`, `DD 18.3%`, `Calmar 6.33`, `PF 3.31`).
      - **`T2_18_RP10_c10` (`RP 1.0% eq`, `min=$60`, `c=10`):** `5Y $3,765.48` (`DD 51.0%`, `Calmar 5.42`, `PF 1.41`), `IS +5.8%`, `OOS +217.6% / 27.6%`, `6M $1,885.40` (`+88.5%`, `DD 15.8%`, `PF 2.99`).
      - **`T2_18_fix15_c10` (`RP $15 fix`, `min=$60`, `cap=$700`, `c=10`):** лучшая защита IS (`+44.5% / 42.1%`), `5Y $3,600.92` (`DD 48.0%`, `Calmar 5.42`), `6M $2,168.21` (`+116.8%`, `DD 23.0%`).
      - **`T2_15F_RP10_c8` (без `ICP/QNT/JUP`, `15` монет, `RP 1.0% eq`, `c=8`):** минимальная просадка при сохранении PF — `5Y $3,137.95` (`DD 40.8%`, `PF 1.43`), `OOS +196.3% / 26.2%`, `6M $1,842.08` (`+84.2%`, `DD 13.8%`, `PF 3.84`).
    - Главный инсайт: фильтрация `-ICP/-QNT/-JUP` даёт лишь умеренный эффект (`5Y $3,823 / DD 62.6%` vs `$3,704 / DD 66.2%` при `1.5%`), а главным рычагом без подгонки под историю стало снижение риска до **`1.2%` (`min=$60`)** и **`1.0%` (`min=$60`)**.
    - В [`MarioGridBot/CFG/app.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CFG/app.json) (`markov_grid_tier2`) и [`MarioGridPaper/CFG/app_paper.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridPaper/CFG/app_paper.json) (`markov_grid_paper_tier2`) добавлен второй готовый слот под тем же паспортом `atr_grid_5x30_curpx_r3d.json` (`enabled: false`, `RP 1.2% eq`, `min=$60`, `c=10`, `18` монет, `0` пересечений с `Mario14`).
- **ADR-016 (Сравнение пулов `T1_14 | T2_18 | ALL_32`, каузальный Walk-Forward и инверсия факторов BTC-корреляции относительно классического `Mario`, [`run_grid_pools_wf_btc_study.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/run_grid_pools_wf_btc_study.py), [`grid_pools_wf_btc_study.md`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/REPORTS/grid_pools_wf_btc_study.md)):**
  - На единой сетке `atr_grid_5x30_curpx_r3d.json` проведено полное сравнение пулов (`2021-11-01 .. 2026-12-08` 1m-4pt + `IS 3Y` / `OOS 2Y` + `6M raw aggTrades` 2026-06-08..12-08 по 1.095B тиков), 32 соло-прогона и 8 строго каузальных 90-дневных Walk-Forward правил (`0 look-ahead`):
    - **Пул `T1_14` — безусловный лидер 5Y:** при `RP 1.5% eq (min=$60, cap=$1k, c=10)` даёт **`$13,016.35 (DD 38.4%, ROI/DD 31.28, GeomC 1.70, PF 1.51, IS +321.6%, OOS +158.5%)`**, без cap (`$1M`) **`$29,223.54 (DD 43.5%, GeomC 2.16)`**, на боевом `LIVE 2.5%` **`$14,776.29 (DD 53.7%, 6M +163.6%)`**, против **`ALL_32_RP15_c10` (`$9,013.44 / DD 53.8%`)** и **`T2_18_RP15_c10` (`$3,715.19 / DD 66.2%`)**.
    - **Эффект смешивания `T1+T2` (`ALL_32`):** при `c=10` сигналы `Tier-2` вытесняют более качественный `Tier-1` в 2021–2023 гг. (снижая IS до `+55.8%..+66.8%` и 5Y до `$8.5k–$9.0k`). Увеличение слотов `ALL_32_RP12_c15` (`5Y $11,799.68, DD 57.2%`) и `ALL_32_RP15_c15` (`6M aggTrades $3,463.10 / +246.3% / PF 3.80`, `OOS +410.4%`) раскрывает альфу на трендовом 2025–2026 рынке ценой роста 5Y DD до `57%–77%`.
    - **Каузальный Walk-Forward (`0 look-ahead`):** ни один динамический отбор из 32 монет не превзошёл статичный `T1_14` по `GeomC` (`WF_PAST_PF_180D_TOP19_RP15_c12`: `$14,546.91 / DD 49.3% / GeomC 1.40 / 6M +162.9%` при 12 слотах; на 10 слотах `WF_PAST_PF_180D_TOP14 = $10,899.38`, `WF_HIGH_CORR_TOP14 = $10,687.52`, `WF_MARIO_TOP14 = $8,037.22`).
    - **Ключевая инверсия факторов (`MarioGrid` vs классический `Mario`):** для трендового `Alpha14` главным драйвером был `avg_er` (`+0.4241`), а `corr_btc_5y` был отрицательным (`-0.1001`); для пинг-понг сетки `MarioGrid` всё наоборот — прибыль двигают ликвидность **`avg_qvol_m` (`Spearman PF +0.3988`, `Net +0.4333`)** и высокая связь с BTC (**`corr_btc_6m +0.3336`, `corr_btc_5y +0.3112 / Pearson Net +0.4754`**), тогда как `avg_er` упал до `+0.0678` (все `14/14` монет `T1` в плюсе, топ `1000SHIB $+1,068`, `DOGE $+1,013`, `ETH $+950`, `SOL $+716`, против пильных `ICP $-96`, `TAO $-75`, `JUP $-52`).
  - **Архитектурное решение:** не объединять `T1+T2` в общий `c=10` пул; держать `Tier-1 14` (основной слот `RP 1.5–2.5%`) и при необходимости включать `Tier-2 18` только **изолированным вторым слотом** (`markov_grid_tier2`, `RP 1.2%`, `min=$60` — `5Y $3,917.27`, `6M +116.1% / PF 3.31`, почти в `2×` лучше классического `Mario Alpha14` на `T2_18` `$1,984.31`).
- **ADR-017 (Финальный выбор: `Tier-1 14` для обоих ботов на разных аккаунтах + сервис очистки кэша `clean_cache.py`):**
  - Принята финальная схема запуска: **и классический `Mario` (`Alpha14`), и сеточник `MarioGrid` (`atr_grid_5x30_curpx_r3d`) работают на пуле `Tier-1 (14 монет)` на отдельных аккаунтах Binance Futures** (слоты `markov_grid_main` в [`MarioGridBot/CFG/app.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CFG/app.json) и `markov_grid_paper` в [`MarioGridPaper/CFG/app_paper.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridPaper/CFG/app_paper.json); `markov_grid_tier2` остаётся готовым резервом с `enabled: false`).
  - Сводное сравнение в лоб на едином риске (`Tier-1 14`, `RP 2.5% eq`, `min=$150 / max=$1,000`, `10` слотов, `$1,000` старт):
    - **Классик `Mario` (`Alpha14`, `PR=0.125` — `Mario/ADR-031`):** `5Y $18,809.42 (+1,780.9%, MaxDD 42.26%, MinEq $845.97, GeomC 1.84, PF 1.86, WR 42.6%, 935 сд., Fund $-777.70)` | `IS +523.5% / 42.3%` | `OOS +622.7% / 45.2%` | `6M $1,821.84 (+82.2%, DD 23.5%, PF 2.44, WR 58.1%, 74 сд.)`.
    - **Сеточник `MarioGrid` (`atr_grid_5x30_curpx_r3d`):** `5Y $14,776.29 (+1,377.6%, CAGR +69.5%, MaxDD 53.68%, MinEq $621.52, ROI/DD 25.66, GeomC 1.29, PF 1.50, WR 43.1%, 844 цик., Avg $+16.32, Fund $-668.77)` | `IS +460.3% / 53.6%` | `OOS +125.9% / 24.7%` | `6M aggTrades $2,636.33 (+163.6%, DD 23.3%, PF 2.72, WR 51.3%, 76 цик.)` *(мягкий `RP 1.5%, min=$60`: `5Y $13,016.35, MaxDD 38.42%, GeomC 1.70, PF 1.51`)*.
  - Внедрён и покрыт тестами сервис безопасной очистки логов, рантайма, брокерского состояния и аналитики по образцу `NVDA` ([`clean_cache.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/clean_cache.py), [`clear_cache.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/clear_cache.py), [`test_clean_cache.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/tests/test_clean_cache.py); парный сервис закоммичен в `Mario/master` в `4d1fe9e`).
- **ADR-018 (Перевод боевого и бумажного `MarioGrid` на 5Y `#1` режим `T1_14_RP15_nocap_c10`):**
  - По тому же критерию выбора максимума 5Y-роста при лучшем риск-профиле, что и в `Mario` (`Alpha14 PR=0.125`: `$18,809.42` vs `$12,830.90`), основные слоты `markov_grid_main` ([`MarioGridBot/CFG/app.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CFG/app.json)) и `markov_grid_paper` ([`MarioGridPaper/CFG/app_paper.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridPaper/CFG/app_paper.json)) переведены с `LIVE25_c10` (`2.5% eq, $150–$1,000` → `$14,776.29, DD 53.68%, MinEq $621.52, GeomC 1.29`) на доказанный №1 отчёта `grid_pools_wf_btc_study.md`: **`RP 1.5% eq`, `risk_per_trade_usd = 15.0`, `min_notional_usd = $60.0`, `max_notional_usd = $1,000,000.0`** (`T1_14_RP15_nocap_c10`: **`5Y $29,223.54 (+2,822.35%, CAGR +93.74%, MaxDD 43.46%, MinEq $773.44, ROI/DD 64.94, GeomC 2.16, PF 1.68, WR 43.17%, 834 цик., Avg $+33.84, Fund $-733.09)`** | `IS +301.62% / 36.33%` | `OOS +367.64% / 39.36%` | `6M aggTrades $1,910.42 (+91.04%, DD 18.08%, MinEq $842.03, PF 2.42, WR 49.40%, 83 цик.)`).
- **ADR-019 (Живой учёт Ping-Pong PnL в эквити/аналитике, скользящее окно лимиток `<= 5` на сторону и пошаговый билд с микро-инкрементом + 20ms retry):**
  - В [`MarioGridBot/CORE/models.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/models.py) (`realized_grid_net_pnl_usd`, `unrealized_pnl_usd`) и [`MarioGridBot/CORE/FSM/lifecycle_fsm.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/FSM/lifecycle_fsm.py) (`get_equity_usd`, `calc_open_realized_net_pnl_usd`) устранён разрыв учёта: накопленный пинг-понгом реализованный нетто-PnL (USDT) теперь сразу входит в живое `equity` и карточки [`MarioGridBot/ANALYTICS/formatters.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/ANALYTICS/formatters.py) / [`MarioGridBot/TG/alert_formatter.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/TG/alert_formatter.py) / [`MarioGridBot/ANALYTICS/plotter.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/ANALYTICS/plotter.py) с бесшовным переносом в `realized_balance_usd` при закрытии цикла.
  - В [`atr_grid_5x30_curpx_r3d.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CFG/strategies/atr_grid_5x30_curpx_r3d.json) задано `max_active_limit_orders_per_side: 5` без пересчёта размера уровня; [`GridTopologyHealer`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/GRID/topology_healer.py) поддерживает строгое скользящее окно (отменяя ушедшие за окно >5 ордера) и сортирует постановку от ползунка к краям, а [`GridOrderExecutor`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/FSM/grid_order_executor.py) в PROD и Paper исполняет пошаговый билд с микро-инкрементом (`order_placement`: `batch_chunk_size=1`, `0.12s + 0.04s/шаг`, потолок `0.40s`) и 20мс ретраем rate-limit ошибок.
  - Контрольный A/B бэктест (`null` полная сетка vs `5` лимиток на сторону, с живым equity, отчёт [`ab_window5_vs_full_5y.md`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBacktest/REPORTS/ab_window5_vs_full_5y.md)):
    - **5Y 1m (`2021-11-01..2026-11-18`):** `FULL (null)` = `$32,657.63 (+3,165.8%, DD 46.7%, Calmar 67.85, PF 1.61)` vs **`WINDOW 5` = `$32,919.49 (+3,191.9%, DD 45.8%, Calmar 69.66, PF 1.60, 827 цик.)`**.
    - **6M `aggTrades` (`2026-06-08..2026-12-08`, `597.95M` тиков):** `FULL (null)` = `$1,968.84 (+96.88%, DD 19.61%, PF 2.48, 81 цик., 1824 fills)` vs **`WINDOW 5` = `$1,975.50 (+97.55%, DD 19.58%, PF 2.48, 81 цик., 1836 fills)`**.
- **ADR-020 (Сторожевой таймер `MarioGridWatchdog` и тихий Telegram Heartbeat «собачье сердцебиение»):**
  - В [`MarioGridBot/CORE/watchdog.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/watchdog.py) реализован чистый доменный [`MarioGridWatchdog`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/watchdog.py) (с конфигурацией [`WatchdogConfig`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/config_loader.py) без `.get()` в [`app.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CFG/app.json) и [`app_paper.json`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridPaper/CFG/app_paper.json)): мониторинг сердцебиения 0.1s `_game_loop` (`loop_timeout_sec=60.0`), тишины котировок `Price WS` (`ws_silence_timeout_sec=60.0`), генерация [`WatchdogAlertEvent`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/events.py) (`LOOP_FROZEN`/`LOOP_RECOVERED`/`WS_SILENT`/`WS_RECOVERED`), запуск строго после `warmup_and_reconcile()` (без ложных алертов при прогреве 220д) и защита от срабатывания в бэктесте (`MARIOGRID_BACKTEST=1`).
  - В [`MarioGridBot/TG/tg_adapter.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/TG/tg_adapter.py) и [`MarioGridBot/TG/alert_formatter.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/TG/alert_formatter.py) добавлен тихий авто-редактируемый Telegram Heartbeat (`send_or_update_heartbeat`: `disable_notification=True`, in-place `editMessageText` раз в `heartbeat_interval_sec=300.0`, `deleteMessage` + свежее сообщение раз в `heartbeat_autodelete_sec=600.0`) и телеметрия `🐶 Watchdog: 🟢 ON (loop ...s | ws ...s)` в панели управления. Подключено в [`MarioGridBot/runtime.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/runtime.py) и [`MarioGridPaper/runtime.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridPaper/runtime.py), покрыто тестами [`test_watchdog.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/tests/test_watchdog.py).
- **ADR-021 (Пер-позиционный счётчик Ping-Pong пиллинга `peels_count` в ядре и аналитике):**
  - В [`GridPositionState`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/models.py) (`peels_count`, `record_level_fill`), [`CycleRecord`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/models.py) и [`ActiveGridBrief`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/events.py) отделены **разгрузочные фиксации сетки («пиллинг»)** (`not is_open_fill`: SELL в LONG / BUY в SHORT) от доборов (`ACCUMULATE`), с безопасным чтением старых runtime/analytics JSON без `KeyError`.
  - В [`GridAnalyticsManager`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/ANALYTICS/grid_analytics.py), [`formatters.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/ANALYTICS/formatters.py), [`plotter.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/ANALYTICS/plotter.py) и [`alert_formatter.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/TG/alert_formatter.py) пиллинг отображается **по каждой открытой позиции**, в дашборде `📊 Analytics`, карточке `🕸 Активные сетки`, `ℹ Status`, алерте `🏁 GRID CLOSED`, итогах по монетам и на PNG-графике; покрыто в [`test_sliding_window_and_analytics.py`](file:///C:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/tests/test_sliding_window_and_analytics.py).
- **ADR-022 (Закрытие 5 боевых пробелов, единый 8h Funding в PAPER и управляемые переключатели в `app.json`):**
  - **Живой 8h Funding + Paper паритет ([`rest_client.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/API/BINANCE/rest_client.py), [`runtime_sync.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/API/BINANCE/runtime_sync.py), [`paper_broker.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridPaper/BROKER/paper_broker.py)):** опрос `/fapi/v1/premiumIndex` каждые `funding_poll_interval_sec=300.0` сек обновляет `PortfolioRiskGuard.update_funding_rate` (оживив `funding_guard_enabled: true`) и начисляет/списывает реальный 8h фандинг на открытых HEDGE-позициях в `PaperGridBroker`.
  - **UDS & Async Stream ([`user_data_stream.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/API/BINANCE/user_data_stream.py), [`ws_price_stream.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/API/BINANCE/ws_price_stream.py)):** принудительный реконнект `UserDataStream` при `PUT listenKey` `!= 200` / `-1125` / 2 сбоях без 25-минутного простоя; вынос `on_closed_candle` в фоновую `asyncio.Queue` (и `on_reconnected` в task), чтобы открытия/ребилды в `00:00 UTC` не задерживали `0.1s` `@trade` тики.
  - **`PERCENT_PRICE` + `app.json` управление ([`spec_manager.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/spec_manager.py), [`topology_healer.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CORE/GRID/topology_healer.py), [`app.json`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/CFG/app.json), [`app_paper.json`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridPaper/CFG/app_paper.json)):** фильтр `PERCENT_PRICE` предотвращает реджекты `-4131` по дальним уровням; в `binance_futures` вынесены строгие ключи `verify_hedge_mode_on_start` (`true` в PROD), `funding_poll_interval_sec` (`300.0`), `time_sync_enabled` (**`false` по умолчанию**), `time_sync_interval_sec` (`300.0`); покрыто в [`test_prod_gaps_closure.py`](file:///c:/Users/user/Desktop/My_Pro/HP_EliteBook_735_old/MY/MarioGrid/MarioGridBot/tests/test_prod_gaps_closure.py).
- **Техдолг / R&D на следующие этапы:**
  - `[RD-LIVE-1]` Понаблюдать 2–4 недели бумажный бот `MarioGridPaper` на живом потоке Binance с `atr_grid_5x30_curpx_r3d.json` (проверить фактические проскальзывания и 3-дневные ребилды на живом стакане перед переключением на реальные ключи).





==============


Механика сетки при исполнении уровня: классический Ping-Pong -- да, и в основе проекта саксГрид заложена эта реализация.

Пропорция зоны разгрузки / закупки -- markov_strength | vpvr_profile | hybrid (Марков + PVVR/экстремумы) -- все 4 варианта опционально на выбор, разкидаешь по отдельным паспортам, будем потом тестировать на бэктесте.

Роль Маркова после входа и каденс -- строго для открытия и направления сетки. Каденс оставляем как в Марио.

Остаток >= 1 уровня на краю разгрузки: если крайний разгрузочный ордер исполнился, но по какой-то причине остался объём >= 1 уровня (рассинхрон/ручной долив) и ордеров за краем больше нет — ликвидируем всё по MARKET + алерт или оставляем позицию и шлём CRITICAL-алерт? --- ликвидируем всё по MARKET.

Капитал, плечо и hedge_mode=true: -- плечо тебя пусть неволнует оно на моей совести, работаем с сайзами. буджет -- 3 варианта как у маркова (фиксированный, реинвест и по границе рисков).

max_open_grids при hedge_mode=true считает стороны (сетки) или монеты? -- конечно стороны, что за глупый вопрос.

Единицы шага в JSON-паспорте: пишем строго в долях (step_ratio: 0.010, offset_ratio: 0.0262) по п. 5–6 протокола и стандарту Mario, или в процентах (step_pct: 1.0)? -- идем по протоколу мы в люом случае. но единицу задавай в процентах -- мне как оператору так проще.

Orphan-позиции при рестарте (на бирже поза есть, на диске IDLE): игнорировать + алерт и блокировка стороны (adopt_orphan_positions: false, рекомендую) или автоматически подхватывать в новую сетку? -- никаких усыновлений. Работаем сугубо с нашим списком монет. Если поза есть но сетки по ней нет то это диструкция, лечится: отменяются отсатки позиции и сетка пересоздается со своей точки. В этот момент под капотом в рантайме (на хард диске) должны будут четко прописаны ценовые уровни каждого уровня сетки, сетку нужно будет не бутстрапить  а именно восстанавливать по тем точкам где должны быть лимитки но их нету. На практике это как может быть: отключился бот, бот закупился но на месте где должны были выставиться пинпонг сетки на разгрузку образовалась пустота. Значит нужна механика которая будет определять текущий индекс сетки (индек последней отработки) и следить за тем чтобы ниже и выше были ордера соответсвующих назначений (закупочные и разгрузочные). Это актуально: в моменты срабатывания лимиток (тригерить стримом (смотри в проекте хрон как сделано -- и оттестишь) а также после перезагрузок. Индекс текущего положения сетки должен храниться тоже в стате (ползунок) но после рестартов перепроверяться на предмет близости к ближайшему уровню и наличия-отсутствия тех или иных лимитных ордеров (которые должны стоять строго в одном ценовом месте -- классические проблемы пинг-понг сеток).

 Режимы запуска и TG-график: достаточно PROD с dry_run: true | false или сразу закладываем отдельный PAPER-брокер с симуляцией лимиток на живых тиках? Нужен ли matplotlib-график эквити в TG или оставляем минимальное табло с кнопкой 🔄 Обновить + активные сетки + .csv? -- dry_run -- отдельно не нужен. Закладывай отдельную папку под бумажного бота а позже и под бэктест (пока заглушки). Нужен ли matplotlib-график -- да, график движения еквити будет нужен.

Согласование нулей (Раздел 4 плана) и Git: подтверждаешь явные дефолты 0/0.0 только для счётчиков и финансовых аккумуляторов (при None для всех цен/индексов/опций) и git init на локальной ветке main (без git push)? -- если можно обойтись без нулей то лучше null (None), если сразу проще и при этом безопасно поставить нули то ставь нули но всегда думай о последствиях.
