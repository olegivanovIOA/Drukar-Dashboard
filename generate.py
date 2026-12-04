"""
generate.py — читает Google Sheets → генерирует index.html
Поддерживает данные за любой месяц с Ноябрь 2025 по Декабрь 2026.
Таблицы должны быть публичными (Поділитися → Всі з посиланням → Переглядач).

BUILD: 2026-12-04 b — 1) рядки P&L шукаються за НАЗВОЮ (pnl_label_row), а не за будь-якою клітинкою: «Прибуток»
       (FIN_PROFIT, KPI «Огляду», finance.json) брав рядок «ПДВ _Easy» (у його примітці є «Чистий прибуток»).
       2) «Собівартість 1 кг» = ПОВНА з бази калькулятора (cost_kg_from_base; KPI — лише закриті міс.), матеріали —
       пунктиром, 1С (cost_1c.json) — точками для звірки, без підміни місяців.
BUILD: 2026-12-04 — калькулятор собівартості 1 кг: load_cost_base() читає прихований лист _Cost_Base з P&L
       (його пише ПнЛ-скрипт щоночі) → COST_BASE (лише index.html/ТОП, у middle — []) і finance.json → cost_calc.
BUILD: 2026-11-30 16:00 — Локація 4 (лінії 14–16): LINES_SHEET_ID4 у JOURNAL_SOURCES і НОРМЫ.
BUILD: 2026-11-27 15:50 — Фінанси 2026 (дохід/витрати/чистий прибуток) з P&L; FIN_PROFIT більше не захардкоджений у шаблоні.
BUILD: 2026-11-27 15:30 — mask_client_names(): назви клієнтів на сторінці → «Клієнт 1/2»; у звірці Easy → «Юрособа 3»; мобільна верстка.
BUILD: 2026-11-27 14:20 — звірка Журнал відвантажень ↔ P&L по місяцях (build_recon → RECON_DATA, лише ТОП): Клієнт 2↔Юрособа 3, Клієнт 1+Роздріб↔ТОВ+ФОП, Разом↔Доходи, поріг 2%.
BUILD: 2026-11-27 14:10 — собівартість 1 кг з калькуляції 1С (cost_1c.json → apply_cost_1c, COST_NOTES): вересень 2026 = 199,23 / 247,71; жовт./лист. — не перераховано.
BUILD: 2026-11-27 13:50 — (1) detect_month_columns: голі «Листопад/Грудень» правіше «Січня» = 2026
(P&L 2026: листопад потрапляв у «Лис 25» — собівартість зсувалась, Календар управлінця без листопада);
(2) Журнал відвантажень читається через export по gid (SHIP_GID), gviz — запасний; _ship_num() для
чисел «3 615,00» (у листопаді 2026 на дашборді не було жодного відвантаження Стрім/SRC2).

BUILD: 2026-10-12 19:40 — нова вкладка HR (лист «Плинність кадрів» HR-файлу → HR_DATA, лише числа,
без коментарів з ПІБ); «Склад» прихований у ТОП (middle_config.json: inventory.top=false).

BUILD: 2026-09-30 20:10 — heatmap Лінія×Місяць спочатку з журналів (line_daily), _AllData_Product — лише запасний.

BUILD: 2026-09-27 11:15 — Ресурси: name_by_mode / desc_by_mode / icon_by_mode (інша назва групи для ТОП чи Мідл).

BUILD: 2026-09-27 10:20 — Ресурси: видимість "modes" (top/mid) для груп і посилань, фільтрація під час генерації.

BUILD: 2026-09-26 15:30 — (1) журнали: захист від дат-описок (2029/лютий посеред грудня),
нормалізація назв Видів (PETG 3,0 White → PETG 3кг WHITE), денні дані PROD_DAILY для
вкладки "Товар" (фільтр тиждень/місяць/рік); (2) продажі: денні SALES_DAILY з позначкою
"кг оцінено з грн"; (3) нові вкладки "Корисні ресурси" (resources.json) і "Проєкти"
(файл проєктів, листи Проекти_Карта/Задачі/Дельта_Шарів/Ресурси_Зведення);
(4) load_config домерджує нові табки з DEFAULT_CONFIG, якщо їх немає в middle_config.json.

BUILD: 2026-08-14 14:20 — fix: добавлен fallback '{{FC_FACT}}'/'{{FC_LAST_M}}'
в else-ветку (когда sales не загрузился). Без него неудачный fetch_csv листа
"Відвантаження" оставлял сырые {{FC_FACT}}/{{FC_LAST_M}} в опубликованном
index.html → невалидный JS → падал весь <script>-блок дашборда целиком
(не только вкладка "Прогноз").
"""
import os, requests, io, csv, json, re
from datetime import datetime

SHEET_ID      = os.environ.get("SHEET_ID",      "1thXW13Min0-5qWpNUvi0Y5ZWNl1LxYsZyLA78zf0khA")
SHEET_ID2     = os.environ.get("SHEET_ID2",     "1NJkxtyha_oSpeaB7Jzmf440-kOF2gHBB0xsaMfKPRsI")
LINES_SHEET_ID  = os.environ.get("LINES_SHEET_ID",  "1SewXdbiFVIUPCESo5XDrRzvvG5rut4vuQTDyBDg3qp4")
LINES_SHEET_ID2 = os.environ.get("LINES_SHEET_ID2", "1NJkxtyha_oSpeaB7Jzmf440-kOF2gHBB0xsaMfKPRsI")
LINES_SHEET_ID3 = os.environ.get("LINES_SHEET_ID3", "13rSHX4DHMTOZIgBP8U5NbOoD-zo7qu0TWRtYef1HwGo")  # 🆕 09.11.2026: Журнал Лок3 (лінії 11–13)
LINES_SHEET_ID4 = os.environ.get("LINES_SHEET_ID4", "12P0Ge7LpPIixIxtrAgpvVZoF4a8yP78B7f6JkDtZpFY")  # 🆕 30.11.2026: Журнал Лок4 (лінії 14–16)
CALC_SHEET_ID = os.environ.get("CALC_SHEET_ID", "1U8dZJ_2niv5eYp0VGHvUHThQP6Ts4WaxeR10SEKIBvM")
STRATEGY_SHEET_ID = os.environ.get("STRATEGY_SHEET_ID", "1ASrf0kKP_0uIBdLCB__hoYp6GPjW5bNyzauMIDcbSWk")
STRATEGY_FILE = "Друкар_стратегия_2026.xlsx"
RETAIL_SHEET_ID   = os.environ.get("RETAIL_SHEET_ID",   "1W4mHhbIy43xxTuTQA2nl1atYag8ynlkHpbY_Fx6JUdk")
RETAIL_GID        = os.environ.get("RETAIL_GID", "1793222686")   # лист «2026» Журналу роздрібних продажів
SHIP_GID          = os.environ.get("SHIP_GID",   "2082267454")   # 🆕 лист «Відвантаження» Журналу відвантажень (export by gid)
# Журнал Відвантажень — об'єднаний реєстр ТОВ(Стрім)+ФОП(Роздріб)+Easy(Изи), лист "Відвантаження".
# З 07.2026 вкладка "Продажі" рахується САМЕ з нього (замість _AllData_$), бо _AllData_$
# відстає від бухгалтера (той самий баг, що давав 0 доходу за минулі місяці в ПнЛ).
SHIP_SHEET_ID     = os.environ.get("SHIP_SHEET_ID",     "1oy23YacYq6O7MajCcBf_HIWnRyFSyRgdrI5_uPE9ZVk")
# 🆕 "9 слоёв" — тижневий Календар Грошей (лист "12_Календар_Грошей") для нового
# віджета на Огляді. ⚠️ ID нижче — найкраще припущення з пам'яті чатів, ПЕРЕВІР
# і за потреби виправ (або передай через env NINE_LAYERS_SHEET_ID) — якщо ID
# невірний, віджет просто покаже "немає даних" (safe fallback), нічого не зламає.
NINE_LAYERS_SHEET_ID = os.environ.get("NINE_LAYERS_SHEET_ID", "1sVlHuAq_Nyio-2no4nL1mYhbIiBwtfsCi5rCMbJJtvc")

# ── Middle dashboard config ─────────────────────────────────────────────────
DEFAULT_CONFIG = {
    "tabs": {
        "overview":   {"top": True, "mid": False},
        "production": {"top": True, "mid": True},
        "ito":        {"top": True, "mid": True},
        "quality":    {"top": True, "mid": True},
        "costs":      {"top": True, "mid": False},
        "operators":  {"top": True, "mid": True},
        "calculator": {"top": True, "mid": False},
        "lines":      {"top": True, "mid": True},
        "sales":      {"top": True, "mid": False},
        "forecast":   {"top": True, "mid": False},
        "okr":        {"top": True, "mid": True},
        "inventory":  {"top": False, "mid": True},
        "product":    {"top": True, "mid": False},
        "projects":   {"top": True, "mid": False},
        "resources":  {"top": True, "mid": True},
        "hr":         {"top": True, "mid": False},
    }
}

# 🆕 Файл проєктів (листи Проекти_Карта / Проекти_Задачі / Проекти_Дельта_Шарів /
# Проекти_Ресурси_Зведення). Має бути відкритий "Всі з посиланням → Переглядач",
# інакше вкладка "Проєкти" покаже підказку замість даних (нічого не падає).
PROJECTS_SHEET_ID = os.environ.get("PROJECTS_SHEET_ID", "1Dpmb9zNdL3-JoMY_K44ZtUbLd8whD8h3aNSX40C7bBU")
PROJECTS_SHEET_URL = f"https://docs.google.com/spreadsheets/d/{PROJECTS_SHEET_ID}/edit"
# 🆕 Бібліотека корисних посилань — редагується руками у resources.json в репо.
RESOURCES_FILE = "resources.json"
# 🆕 2026-10-12 HR-файл (Анна Лобова), лист «Плинність кадрів» — для вкладки HR.
# Читаємо через export?format=csv&gid= (а не gviz): у колонках змішані числа й текст,
# і gviz викидає «менш поширений» тип — числа чисельності могли б зникнути.
# Файл має бути відкритий «Всі з посиланням → Переглядач», інакше вкладка HR покаже підказку.
HR_SHEET_ID  = os.environ.get("HR_SHEET_ID",  "1lLvjDO-OzdrMKGpwlRUa9LiZDLsNxJ84Gf6JIEpkmyU")
HR_TURNOVER_GID = os.environ.get("HR_TURNOVER_GID", "827634834")   # лист «Плинність кадрів»
HR_TURNOVER_SHEET = "Плинність кадрів"

def load_config():
    try:
        with open("middle_config.json", "r", encoding="utf-8") as fh:
            cfg = json.load(fh)
        print("OK middle_config.json loaded")
        # Нові табки, яких ще немає у збереженому конфігу, беремо з DEFAULT_CONFIG —
        # інакше вони не з'являться навіть у ТОП-версії (active_tabs = тільки ключі з конфігу).
        tabs = cfg.setdefault("tabs", {})
        for _tid, _tv in DEFAULT_CONFIG["tabs"].items():
            if _tid not in tabs:
                tabs[_tid] = dict(_tv)
                print(f"  config: додано нову табку '{_tid}' з дефолтів {_tv}")
        return cfg
    except Exception as e:
        print(f"WARN middle_config.json not found ({e}), using defaults")
        import copy
        return copy.deepcopy(DEFAULT_CONFIG)

# 14 месяцев: Ноябрь 2025 — Декабрь 2026
# Позиция в массиве (0-based): Nov25=0, Dec25=1, Jan26=2 ... Dec26=13
MONTH_COUNT = 14
MONTH_ORDER = [
    '2025-11','2025-12',
    '2026-01','2026-02','2026-03','2026-04','2026-05','2026-06',
    '2026-07','2026-08','2026-09','2026-10','2026-11','2026-12'
]

def fetch_csv(sheet_id, sheet_name, retries=3, timeout=60):
    url = (f"https://docs.google.com/spreadsheets/d/{sheet_id}"
           f"/gviz/tq?tqx=out:csv&sheet={requests.utils.quote(sheet_name)}")
    print(f"Fetching: {sheet_name}")
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            return list(csv.reader(io.StringIO(r.text)))
        except Exception as e:
            last_err = e
            print(f"  Attempt {attempt}/{retries} failed: {e}")
            if attempt < retries:
                import time; time.sleep(5 * attempt)
    raise last_err

def fetch_xlsx(sheet_id, dest_path, retries=3, timeout=90):
    """Скачивает Google Sheets как .xlsx файл."""
    url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=xlsx"
    print(f"Fetching xlsx: {sheet_id}")
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            with open(dest_path, 'wb') as f:
                f.write(r.content)
            print(f"  Saved {len(r.content):,} bytes → {dest_path}")
            return
        except Exception as e:
            last_err = e
            print(f"  Attempt {attempt}/{retries} failed: {e}")
            if attempt < retries:
                import time; time.sleep(5 * attempt)
    raise last_err

def _mc9sl_parse_date(s):
    """Розпізнає дату з клітинки gviz-CSV максимально гнучко. Раніше пробували
    5 фіксованих форматів ('%d.%m.%Y' тощо) — це дало 0 розпізнаних тижнів на
    живому файлі: реальний текстовий формат дати з gviz-CSV виявився не в
    жодному з них (Google рендерить дату по-різному залежно від локалі/формату
    клітинки — вгадати конкретний рядок наперед ненадійно). Замість списку
    фіксованих форматів — витягуємо три числові групи регуляркою і самі
    визначаємо, яка з них рік (4-значна, або >31), а серед двох інших — день
    (>12, якщо є) і місяць. Це коректно розбирає більшість поширених варіантів
    ('06.07.2026', '2026-07-06', '7/6/2026', '06/07/26' тощо) без залежності
    від точного роздільника чи порядку."""
    s = (s or '').strip()
    if not s:
        return None

    # 🆕 Відомий "гвіз"-глюк: дата-клітинки БЕЗ явного текстового формату іноді
    # експортуються буквально як "Date(2026,6,6)" (синтаксис конструктора JS
    # Date, місяць 0-based) замість форматованого рядка — перевіряємо це ПЕРШИМ.
    md = re.match(r'^Date\((\d{4}),\s*(\d{1,2}),\s*(\d{1,2})', s)
    if md:
        try:
            return datetime(int(md.group(1)), int(md.group(2)) + 1, int(md.group(3))).date()
        except ValueError:
            return None

    m = re.match(r'^(\d{1,4})\D(\d{1,4})\D(\d{2,4})', s)
    if not m:
        return None
    g1, g2, g3 = m.group(1), m.group(2), m.group(3)
    a, b, c = int(g1), int(g2), int(g3)

    if len(g1) == 4 or a > 31:
        year, month, day = a, b, c
    else:
        # рік не на початку — за замовчуванням вважаємо його ОСТАННІМ (день.місяць.рік,
        # 2- чи 4-значний), бо це найпоширеніша форма і збігається з укр. локаллю книги.
        year = c
        day, month = a, b

    if year < 100:
        year += 2000
    try:
        return datetime(year, month, day).date()
    except ValueError:
        return None

def _mc9sl_num(v):
    """Парсить число з gviz-CSV. КРИТИЧНО: великі суми gviz віддає у US-стилі з
    комою як роздільником ТИСЯЧ ("3,124,477"), а не як укр. десятковий роздільник —
    попередня версія сліпо міняла кожну кому на крапку і перетворювала це на
    "3.124.477" (дві крапки) → float() падав → тихо повертало 0.0 для КОЖНОЇ суми
    (тоннаж без ком типу "25"/"1.3" через це парсився нормально, тому баг був
    непомітний, поки не подивились саме на грошові стовпці)."""
    s = str(v).strip().replace('\xa0', '').replace(' ', '')
    if not s:
        return 0.0
    try:
        if s.count(',') > 1:
            # кілька ком поспіль = напевно роздільники тисяч (US-стиль "3,124,477")
            s = s.replace(',', '')
        elif ',' in s and '.' not in s:
            # одна кома, без крапки: ≤2 цифри після — десятковий роздільник
            # (укр. "1,3" т); 3 цифри — роздільник тисяч (одна група, напр. "3,124")
            head, tail = s.rsplit(',', 1)
            s = (head + '.' + tail) if len(tail) <= 2 else (head + tail)
        elif ',' in s and '.' in s:
            # і кома, і крапка одночасно — стандартний US-формат: кома=тисячі
            s = s.replace(',', '')
        return float(s)
    except (ValueError, TypeError):
        return 0.0

def _mc9sl_norm(s):
    """Той самий norm_() патерн, що і в .gs-скриптах цього проєкту: Google Sheets
    іноді підставляє NBSP (\\xa0) замість звичайного пробілу — це ламає substring-
    порівняння один в один так само, як ламало === у .gs. Схлопуємо будь-які
    пробільні символи в один звичайний пробіл перед порівнянням."""
    return re.sub(r'\s+', ' ', str(s).replace('\xa0', ' ')).strip()

def _mc9sl_find_row(rows, keywords):
    """Шукає рядок за текстом у колонці A АБО B (як findRowInFile_ у .gs-скриптах) —
    приймає список варіантів ключового слова (перший, що знайдеться, вигравав).
    НЕ залежить від номера рядка — критично важливо, бо gviz-CSV експорт, як
    підтвердила діагностика (лог від 14.08), стискає/пропускає рядки і фіксовані
    індекси з .gs-скрипта (рядок 7, рядок 9 тощо) там більше не збігаються з
    реальною позицією в експортованому CSV."""
    if isinstance(keywords, str):
        keywords = [keywords]
    kws = [_mc9sl_norm(k).lower() for k in keywords]
    for row in rows:
        a = _mc9sl_norm(row[0]).lower() if len(row) > 0 else ''
        b = _mc9sl_norm(row[1]).lower() if len(row) > 1 else ''
        if any(kw in a or kw in b for kw in kws):
            return row
    return None

def _mc9sl_find_date_row(rows):
    """Рядок з датами тижнів = той, що має найбільше клітинок, розпізнаних як
    дата — не залежить від номера рядка (та сама причина, що й вище)."""
    best_row, best_count = None, 2  # поріг 2 — щоб випадкові збіги (напр. в сумах
                                     # з комами-роздільниками тисяч) не переплутались
                                     # з реальним рядком дат, де збігів завжди багато
    for row in rows:
        cnt = sum(1 for v in row if _mc9sl_parse_date(v))
        if cnt > best_count:
            best_count, best_row = cnt, row
    return best_row

def parse_money_calendar_9sl(cal_rows, dash_rows, sales_rows):
    """Парсить тижневий Календар Грошей з '9 слоёв' — той самий набір показників,
    що й getMoneyCalendarData_() з MoneyLayerAndCalendar.gs (Виручка/Залучені/
    РАЗОМ ПРИХОДИ, Сировина/CAPEX/ОПЕКСи/Фонд/РАЗОМ ВИТРАТИ, Баланс тижня,
    Наростаючий залишок) + тоннаж з '10_Свод_Дашборд' (10.15) і '04_Продажи'
    (4.2) — але шукає кожен рядок ЗА ТЕКСТОМ підпису, а не за номером рядка."""
    def cell(row, c):
        if not row:
            return ''
        try:
            return row[c]
        except IndexError:
            return ''

    date_row = _mc9sl_find_date_row(cal_rows) or []
    week_cols = []
    for c, v in enumerate(date_row):
        d = _mc9sl_parse_date(v)
        if d:
            week_cols.append((c, d))

    row_anchor    = _mc9sl_find_row(cal_rows, 'залишок каси на старт')
    row_profit    = _mc9sl_find_row(cal_rows, 'виручка')
    row_external  = _mc9sl_find_row(cal_rows, 'залучені кошти')
    row_in_total  = _mc9sl_find_row(cal_rows, 'разом приходи')
    row_rawmat    = _mc9sl_find_row(cal_rows, 'сировина')
    row_capex     = _mc9sl_find_row(cal_rows, 'capex')
    row_opex      = _mc9sl_find_row(cal_rows, 'опекси')
    row_reserve   = _mc9sl_find_row(cal_rows, 'фонд стабільності')
    row_out_total = _mc9sl_find_row(cal_rows, 'разом витрати')
    row_delta     = _mc9sl_find_row(cal_rows, 'баланс тижня')
    row_cum       = _mc9sl_find_row(cal_rows, 'наростаючий залишок')
    # "10.15"/"4.2" — числові коди можуть прийти з комою замість крапки (укр. локаль)
    row_shipments = _mc9sl_find_row(dash_rows, ['10.15', '10,15'])
    row_newsales  = _mc9sl_find_row(sales_rows, ['4.2', '4,2'])

    print(f"  Календар Грошей (9 слоёв): рядки знайдено — дата={date_row!=[]}, "
          f"виручка={row_profit is not None}, разом_приходи={row_in_total is not None}, "
          f"сировина={row_rawmat is not None}, разом_витрати={row_out_total is not None}, "
          f"баланс={row_delta is not None}, залишок={row_cum is not None}, "
          f"відвантаження_план={row_shipments is not None}, нові_продажі={row_newsales is not None}")

    anchor = round(_mc9sl_num(cell(row_anchor, 1))) if row_anchor else 0

    weeks = []
    for c, d in week_cols:
        weeks.append({
            'date':          d.isoformat(),
            'profit':        round(_mc9sl_num(cell(row_profit, c))),
            'external':      round(_mc9sl_num(cell(row_external, c))),
            'inTotal':       round(_mc9sl_num(cell(row_in_total, c))),
            'shipmentsTons': round(_mc9sl_num(cell(row_shipments, c)), 1),
            'newSalesTons':  round(_mc9sl_num(cell(row_newsales, c)), 1),
            'rawmat':        round(_mc9sl_num(cell(row_rawmat, c))),
            'capex':         round(_mc9sl_num(cell(row_capex, c))),
            'opex':          round(_mc9sl_num(cell(row_opex, c))),
            'reserve':       round(_mc9sl_num(cell(row_reserve, c))),
            'outTotal':      round(_mc9sl_num(cell(row_out_total, c))),
            'delta':         round(_mc9sl_num(cell(row_delta, c))),
            'cumulative':    round(_mc9sl_num(cell(row_cum, c))),
        })
    return {'weeks': weeks, 'anchor': anchor}

def f(v, default=None):
    try:
        s = str(v).strip().replace(',','.').replace(' ','').replace('\xa0','').replace('%','')
        return float(s) if s else default
    except:
        return default

def get_row(rows, keyword):
    kw = keyword.lower()
    for row in rows:
        if any(kw in str(c).lower() for c in row):
            return row
    return None

def get_row_any(rows, keywords):
    """Як get_row(), але пробує кілька варіантів формулювання по черзі — повертає
    (row, matched_keyword) першого, що знайшовся, або (None, None). Потрібно, бо
    підписи рядків у P&L періодично змінюються (напр. порядок слів EBITDA/EBIT),
    і жорсткий однин рядок-ключ мовчки перестає матчитись."""
    for kw in keywords:
        row = get_row(rows, kw)
        if row is not None:
            return row, kw
    return None, None

def pct(v):
    if v is None: return None
    return round(v*100, 2) if abs(v) <= 1.5 else round(v, 2)

def detect_month_columns(rows):
    """
    Определяет маппинг: MONTH_ORDER[i] → col_index в таблице.
    Ищет строку с заголовками месяцев (ноябрь/листопад, декабрь и т.д.)
    Возвращает dict {month_key: col_index} и col_start (первый столбец с данными).
    """
    # Порядок важливий: більш специфічні ключі — першими,
    # щоб 'ноябрь 2026' не матчився як 'ноябрь' (2025-11)
    month_keywords = [
        ('ноябрь 2026',   '2026-11'), ('листопад 2026', '2026-11'),
        ('декабрь 2026',  '2026-12'), ('грудень 2026',  '2026-12'),
        ('ноябрь',        '2025-11'), ('листопад',      '2025-11'),
        ('декабрь',       '2025-12'), ('грудень',       '2025-12'),
        ('январь',        '2026-01'), ('січень',        '2026-01'),
        ('февраль',       '2026-02'), ('лютий',         '2026-02'),
        ('март',          '2026-03'), ('березень',      '2026-03'),
        ('апрель',        '2026-04'), ('квітень',       '2026-04'),
        ('май',           '2026-05'), ('травень',       '2026-05'),
        ('июнь',          '2026-06'), ('червень',       '2026-06'),
        ('июль',          '2026-07'), ('липень',        '2026-07'),
        ('август',        '2026-08'), ('серпень',       '2026-08'),
        ('сентябрь',      '2026-09'), ('вересень',      '2026-09'),
        ('октябрь',       '2026-10'), ('жовтень',       '2026-10'),
    ]
    mapping = {}
    for row in rows[:10]:  # шукаємо в перших 10 рядках (на випадок merge cells)
        for ci, cell in enumerate(row):
            cell_l = str(cell).lower().strip()
            for kw, month_key in month_keywords:
                if kw in cell_l and month_key not in mapping:
                    mapping[month_key] = ci
                    break  # знайшли для цієї клітинки — далі не перевіряємо
    # 🆕 2026-11-27: голі «Листопад»/«Грудень» без року ПРАВІШЕ «Січня» — це 2026-й
    # (аркуш на рік Січ→Гру, напр. «P&L 2026»), а не 2025-й. Раніше листопад 2026
    # потрапляв у слот «Лис 25» (собівартість, Календар управлінця без листопада).
    jan = mapping.get('2026-01')
    if jan is not None:
        for old_key, new_key in (('2025-11', '2026-11'), ('2025-12', '2026-12')):
            ci = mapping.get(old_key)
            if ci is not None and ci > jan and new_key not in mapping:
                mapping[new_key] = mapping.pop(old_key)
    col_start = min(mapping.values()) if mapping else 2
    print(f"  Month columns detected: {mapping}")
    return mapping, col_start

def extract_row_by_month(row, col_map):
    """Извлекает значения по месяцам в порядке MONTH_ORDER (14 элементов)."""
    result = [None] * MONTH_COUNT
    for i, month_key in enumerate(MONTH_ORDER):
        ci = col_map.get(month_key)
        if ci is not None and ci < len(row):
            result[i] = f(row[ci])
    return result


# ═══════════════════════════════════════════════════════════════════════
# 🛡 ДЕТЕКЦІЯ СТРУКТУРИ ЛИСТІВ (_AllData_Product / Аналіз вкладів / Журнали)
# Колонки шукаються за заголовками І перевіряються за вмістом. Якщо дані
# під заголовками не відповідають очікуваному (напр. у колонці "Линия"
# лежить "Ніч"), лист вважається зламаним: повертається помилка, а не
# тихо неправильні цифри.
# ═══════════════════════════════════════════════════════════════════════
_RE_SHIFT = re.compile(r'^(день|денна|ніч|нічна|ночь|ночная|day|night)$', re.I)
_RE_LINE  = re.compile(r'^(лінія|линия|лін\.?|лин\.?|line)\s*\d+$', re.I)
_RE_VID   = re.compile(r'^(petg|pla|abs|asa|tpu|pc|pa|nylon)\b', re.I)

# Канонічний порядок колонок _AllData_Product, на який розраховані всі парсери
# (generate.py і template.html): індекс → ключ.
ALLDATA_CANON = ['date', 'shift', 'operator', 'contrib', 'line', 'vid',
                 'pcs', 'weight', 'nf', 'waste', 'packed', 'autokg',
                 'x_w', 'x_x', 'x_y', 'x_z', 'packer', 'senior', 'loc']


def _cell(v):
    return str(v if v is not None else '').strip()


def _num(v):
    s = _cell(v).replace('\xa0', '').replace(' ', '').replace('%', '').replace(',', '.')
    try:
        return float(s)
    except ValueError:
        return None


def _col_share(rows, ci, pred, start, limit=400):
    """Частка непорожніх значень колонки ci (у перших limit рядках даних),
    що задовольняють pred. Повертає (share, n_nonempty)."""
    hit = n = 0
    for row in rows[start:start + limit]:
        if not row or ci >= len(row):
            continue
        v = _cell(row[ci])
        if not v:
            continue
        n += 1
        if pred(v):
            hit += 1
    return (hit / n if n else 0.0), n


def _best_col(rows, pred, start, ncols, min_share=0.6, min_n=5):
    best, best_share = -1, 0.0
    for ci in range(ncols):
        share, n = _col_share(rows, ci, pred, start)
        if n >= min_n and share >= min_share and share > best_share:
            best, best_share = ci, share
    return best


def _is_contrib(v):
    x = _num(v)
    if x is None:
        return False
    return 0 < x <= 100 if '%' in v else 0 < x <= 1.0001


def _is_number(v):
    return _num(v) is not None


def normalize_alldata(rows, label='_AllData_Product'):
    """Приводить _AllData_Product / Аналіз вкладів до канонічного порядку
    колонок (ALLDATA_CANON). Повертає (rows_canon, error_str|None).
    rows_canon == [] якщо структура не розпізнана."""
    if not rows or len(rows) < 2:
        return [], f'{label}: лист порожній'

    # 1. Рядок заголовків (серед перших трьох)
    hi = -1
    for i in range(min(3, len(rows))):
        h = [_cell(c).lower() for c in rows[i]]
        if any(x.startswith('дата') for x in h) and any('вклад' in x for x in h):
            hi = i
            break
    if hi < 0:
        return [], f'{label}: не знайдено рядок заголовків (Дата / Вклад %)'
    hdr = [_cell(c).lower() for c in rows[hi]]
    start = hi + 1
    ncols = max(len(r) for r in rows[:start + 400] if r)

    def hfind(pred):
        for i, h in enumerate(hdr):
            if pred(h):
                return i
        return -1

    hcol = {
        'date':     hfind(lambda h: h.startswith('дата')),
        'shift':    hfind(lambda h: h in ('смена', 'зміна') or h.startswith('смена') or h.startswith('зміна')),
        'operator': hfind(lambda h: h.startswith('оператор')),
        'contrib':  hfind(lambda h: h.startswith('вклад')),
        'line':     hfind(lambda h: h in ('линия', 'лінія')),
        'vid':      hfind(lambda h: h == 'вид' or h.startswith('вид ')),
        'pcs':      hfind(lambda h: h.startswith('кол-во шт') or h.startswith('кількість')),
        'weight':   hfind(lambda h: h.startswith('вес кг') or h.startswith('вага кг') or h.startswith('вага,')),
        'nf':       hfind(lambda h: h.startswith('н/ф')),
        'waste':    hfind(lambda h: h.startswith('отход') or h.startswith('відхід')),
        'packed':   hfind(lambda h: h.startswith('запаковано')),
        'autokg':   hfind(lambda h: h.startswith('автоподсчет') or h.startswith('автопідрахунок')),
        'x_w':      hfind(lambda h: h.startswith('колонка w')),
        'x_x':      hfind(lambda h: h.startswith('колонка x')),
        'x_y':      hfind(lambda h: h.startswith('колонка y')),
        'x_z':      hfind(lambda h: h.startswith('колонка z')),
        'packer':   hfind(lambda h: h.startswith('упаковщик') or h.startswith('пакувальник')),
        'senior':   hfind(lambda h: h.startswith('старш')),
        'loc':      hfind(lambda h: h.startswith('локац')),
    }

    # 2. Перевірка вмістом ключових колонок
    ccol = {
        'shift': _best_col(rows, lambda v: bool(_RE_SHIFT.match(v)), start, ncols),
        'line':  _best_col(rows, lambda v: bool(_RE_LINE.match(v)), start, ncols),
        'vid':   _best_col(rows, lambda v: bool(_RE_VID.match(v)), start, ncols),
    }
    missing = [k for k in ('shift', 'line', 'vid') if ccol[k] < 0]
    if missing:
        names = {'shift': 'Зміна (День/Ніч)', 'line': 'Лінія (ЛІНІЯ N)', 'vid': 'Вид (PETG/PLA)'}
        seen_in = []
        for k in missing:
            if hcol.get(k, -1) >= 0:
                s = [_cell(r[hcol[k]]) for r in rows[start:start + 3] if r and hcol[k] < len(r)]
                seen_in.append(f'під заголовком «{rows[hi][hcol[k]]}» лежить {s}')
        return [], (f'{label}: структура змінилась — не знайдено колонку '
                    + ', '.join(names[k] for k in missing)
                    + ('. ' + '; '.join(seen_in) if seen_in else ''))

    # 3. Зсув: якщо ключові колонки стоять не там, де їх заголовки
    offsets = {k: ccol[k] - hcol[k] for k in ('line', 'vid') if hcol[k] >= 0}
    offs = set(offsets.values())
    if len(offs) > 1:
        return [], f'{label}: колонки Лінія/Вид зсунуті по-різному ({offsets}) — дані не довіряю'
    k = offs.pop() if offs else 0

    col = dict(hcol)
    col['shift'], col['line'], col['vid'] = ccol['shift'], ccol['line'], ccol['vid']
    # числовий блок і хвіст стоять після "Вид" → зсуваємо на той самий k
    for key in ALLDATA_CANON[6:]:
        if col.get(key, -1) >= 0:
            col[key] += k
    # Вклад % — за заголовком, інакше пошук за вмістом
    if col['contrib'] < 0 or _col_share(rows, col['contrib'], _is_contrib, start)[0] < 0.8:
        col['contrib'] = _best_col(rows, _is_contrib, start, ncols, min_share=0.8)
    if col['date'] < 0:
        col['date'] = 0
    if col['weight'] < 0 or _col_share(rows, col['weight'], _is_number, start)[0] < 0.6:
        return [], f'{label}: колонка «Вес кг» не знайдена або не числова'

    warn = None
    if k:
        warn = f'{label}: дані зсунуті на {k} кол. відносно заголовків — скориговано'

    canon = []
    canon.append([rows[hi][col[c]] if col.get(c, -1) >= 0 and col[c] < len(rows[hi]) else c
                  for c in ALLDATA_CANON])
    for row in rows[start:]:
        if not row:
            continue
        canon.append([row[col[c]] if col.get(c, -1) >= 0 and col[c] < len(row) else ''
                      for c in ALLDATA_CANON])
    print(f'  {label}: колонки {{{", ".join(f"{c}={col[c]}" for c in ALLDATA_CANON if col.get(c, -1) >= 0)}}}'
          + (f'  ⚠ {warn}' if warn else ''))
    return canon, None


def detect_journal_cols(rows, label='Журнал'):
    """Колонки основного листа журналу (2 рядки заголовків). Повертає
    (cols_dict, error_str|None). Дефолти = поточна структура журналу."""
    cols = {'date': 0, 'shift': 6, 'line': 7, 'vid': 8, 'pcs': 9,
            'kg': 10, 'nf': 11, 'waste': 12, 'start': 2}
    if not rows or len(rows) < 3:
        return cols, f'{label}: лист порожній'
    h0 = [_cell(c).lower() for c in rows[0]]
    h1 = [_cell(c).lower() for c in rows[1]] if len(rows) > 1 else []
    start = 2
    ncols = max(len(r) for r in rows[:start + 400] if r)

    li = next((i for i, h in enumerate(h1) if h in ('лінія', 'линия')), -1)
    vi = next((i for i, h in enumerate(h1) if h == 'вид' or h.startswith('вид ')), -1)
    if li >= 0:
        cols['line'] = li
    if vi >= 0:
        cols['vid'] = vi
        after = [(i, h) for i, h in enumerate(h1) if i > vi]
        pi = next((i for i, h in after if h.startswith('кількість')), -1)
        ki = next((i for i, h in after if h.startswith('вага')), -1)
        if pi >= 0: cols['pcs'] = pi
        if ki >= 0: cols['kg'] = ki
        ni = next((i for i, h in enumerate(h0) if i > vi and h.startswith('н/ф')), -1)
        wi = next((i for i, h in enumerate(h0) if i > vi and h.startswith('відхід')), -1)
        if ni >= 0: cols['nf'] = ni
        if wi >= 0: cols['waste'] = wi

    # Перевірка вмістом (дата у журналі заповнена лише в першому рядку зміни)
    checks = {'shift': _RE_SHIFT, 'line': _RE_LINE, 'vid': _RE_VID}
    for key, rx in checks.items():
        pred = (lambda r: lambda v: bool(r.match(v)))(rx)
        if _col_share(rows, cols[key], pred, start)[0] < 0.6:
            found = _best_col(rows, pred, start, ncols)
            if found < 0:
                return cols, f'{label}: не знайдено колонку «{key}» за вмістом'
            print(f'  {label}: колонка {key} {cols[key]} → {found} (за вмістом)')
            cols[key] = found
    if _col_share(rows, cols['kg'], _is_number, start)[0] < 0.6:
        return cols, f'{label}: колонка «Вага, кг» ({cols["kg"]}) не числова'
    print(f'  {label}: колонки {cols}')
    return cols, None


def parse_production_from_alldata(rows):
    """
    Читає _AllData_Product (агрегований лист з обох локацій).
    Структура: A=Дата, B=Смена, C=Оператор, D=Вклад%, E=Лінія,
               F=Вид, G=Кол-во шт(вклад), H=Вес кг(вклад),
               I=НФ Вес кг(вклад), J=Відхід кг(вклад), K=Запаковано шт,
               L=Автоподсчет вес кг, ..., Q=Упаковщик, R=Старший зміни, S=Локація
    
    Оскільки H вже помножено на Вклад%, реальний вес = H/D.
    Агрегуємо по місяцях і виду (PETG/PLA).
    """
    from collections import defaultdict
    import re as _re
    from datetime import datetime as _dt, date as _date, timedelta

    UA_SHORT = {
        '01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
        '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'
    }

    if not rows or len(rows) < 2:
        print("  WARNING: _AllData_Product — no data")
        return _empty_production()

    # Заголовок рядок 1 (індекс 0)
    # Дані з рядка 2 (індекс 1)

    # Агрегація: унікальні (дата, зміна, лінія) → беремо H/D = реальний вес лінії
    # key = (ym, вид) → {petg_kg, pla_kg, petg_nf, pla_nf, petg_waste, pla_waste}
    monthly = defaultdict(lambda: {
        'petg': 0.0, 'pla': 0.0,
        'petg_packed': 0.0, 'pla_packed': 0.0,
        'petg_nf': 0.0, 'pla_nf': 0.0,
        'petg_waste': 0.0, 'pla_waste': 0.0,
    })

    # Щоб не дублювати для H/D: зберігаємо унікальні (дата, зміна, лінія) вже оброблені
    seen_lines = set()

    for row in rows[1:]:
        if not row or len(row) < 8: continue

        # Парсимо дату
        date_val = row[0]
        ym = None
        date_str = None  # повна дата для ключа унікальності
        if hasattr(date_val, 'strftime'):
            ym = date_val.strftime('%Y-%m')
            date_str = date_val.strftime('%Y-%m-%d')
        elif isinstance(date_val, (int, float)) and 40000 < date_val < 60000:
            from datetime import date as _date, timedelta as _td
            dt = _date(1899, 12, 30) + _td(days=int(date_val))
            ym = dt.strftime('%Y-%m')
            date_str = dt.strftime('%Y-%m-%d')
        elif isinstance(date_val, str) and len(date_val) >= 7:
            try:
                ym = _dt.strptime(date_val[:10], '%Y-%m-%d').strftime('%Y-%m')
                date_str = date_val[:10]
            except:
                try:
                    ym = _dt.strptime(date_val[:10], '%d.%m.%Y').strftime('%Y-%m')
                    date_str = _dt.strptime(date_val[:10], '%d.%m.%Y').strftime('%Y-%m-%d')
                except: pass
        if not ym or ym < '2025-11': continue

        shift   = str(row[1]).strip() if row[1] else ''
        line    = str(row[4]).strip().upper() if len(row) > 4 and row[4] else ''  # E=Лінія
        vid     = str(row[5]).strip().upper() if len(row) > 5 and row[5] else ''  # F=Вид

        # Ключ унікальності: повна дата + зміна + лінія (не місяць!)
        line_key = (date_str, shift, line)
        if line_key in seen_lines: continue
        seen_lines.add(line_key)

        # Вклад % (колонка D, індекс 3)
        try:
            contrib = float(str(row[3]).replace('%','').replace(',','.').strip())
            if contrib > 1.5: contrib /= 100.0
            if contrib <= 0: contrib = 1.0
        except:
            contrib = 1.0

        # Вага кг (вклад) → реальний вес = H/D
        def safe_f(val):
            try:
                return float(str(val).replace(',','.').replace(' ','').strip()) if val else 0.0
            except: return 0.0

        weight = safe_f(row[7]) / contrib if contrib > 0 else 0.0  # H=Вес кг (вклад)
        nf     = safe_f(row[8]) / contrib if len(row) > 8 else 0.0  # I=НФ кг (вклад)
        waste  = safe_f(row[9]) / contrib if len(row) > 9 else 0.0  # J=Відхід кг (вклад)
        packed = safe_f(row[11]) / contrib if len(row) > 11 and contrib > 0 else 0.0  # L=Автопідрахунок вес кг (вклад)

        is_petg = 'PETG' in vid
        is_pla  = 'PLA' in vid and 'PETG' not in vid

        if is_petg:
            monthly[ym]['petg']        += weight
            monthly[ym]['petg_packed'] += packed
            monthly[ym]['petg_nf']     += nf
            monthly[ym]['petg_waste']  += waste
        elif is_pla:
            monthly[ym]['pla']         += weight
            monthly[ym]['pla_packed']  += packed
            monthly[ym]['pla_nf']      += nf
            monthly[ym]['pla_waste']   += waste

    # Формуємо масиви по MONTH_ORDER
    petg_prod   = [round(monthly[m]['petg'],1)        if m in monthly else None for m in MONTH_ORDER]
    pla_prod    = [round(monthly[m]['pla'],1)         if m in monthly else None for m in MONTH_ORDER]
    petg_packed = [round(monthly[m]['petg_packed'],1) if m in monthly else None for m in MONTH_ORDER]
    pla_packed  = [round(monthly[m]['pla_packed'],1)  if m in monthly else None for m in MONTH_ORDER]
    petg_nf_kg  = [round(monthly[m]['petg_nf'],1)     if m in monthly else None for m in MONTH_ORDER]
    pla_nf_kg   = [round(monthly[m]['pla_nf'],1)      if m in monthly else None for m in MONTH_ORDER]
    petg_w_kg   = [round(monthly[m]['petg_waste'],1)  if m in monthly else None for m in MONTH_ORDER]
    pla_w_kg    = [round(monthly[m]['pla_waste'],1)   if m in monthly else None for m in MONTH_ORDER]

    # НФ % і Брак %
    nf_pct = []; waste_pct = []
    for i in range(MONTH_COUNT):
        pp = (petg_prod[i] or 0) + (pla_prod[i] or 0)
        nf_pct.append(round(((petg_nf_kg[i] or 0)+(pla_nf_kg[i] or 0))/pp*100,2) if pp else None)
        waste_pct.append(round(((petg_w_kg[i] or 0)+(pla_w_kg[i] or 0))/pp*100,2) if pp else None)

    petg_nf_r = [round((petg_nf_kg[i] or 0)/(petg_prod[i] or 1)*100,2) if petg_prod[i] else None for i in range(MONTH_COUNT)]
    pla_nf_r  = [round((pla_nf_kg[i]  or 0)/(pla_prod[i]  or 1)*100,2) if pla_prod[i]  else None for i in range(MONTH_COUNT)]
    petg_w_r  = [round((petg_w_kg[i]  or 0)/(petg_prod[i] or 1)*100,2) if petg_prod[i] else None for i in range(MONTH_COUNT)]
    pla_w_r   = [round((pla_w_kg[i]   or 0)/(pla_prod[i]  or 1)*100,2) if pla_prod[i]  else None for i in range(MONTH_COUNT)]

    total_prod = [
        round((petg_prod[i] or 0)+(pla_prod[i] or 0), 1)
        if petg_prod[i] is not None or pla_prod[i] is not None else None
        for i in range(MONTH_COUNT)
    ]

    data = {
        "updated":      datetime.utcnow().strftime('%d.%m.%Y %H:%M UTC'),
        "petg_prod":    petg_prod,
        "pla_prod":     pla_prod,
        "petg_packed":  petg_packed,
        "pla_packed":   pla_packed,
        "total_prod":   total_prod,
        "nf_pct":       nf_pct, "waste_pct": waste_pct,
        "petg_nf":      petg_nf_r,
        "pla_nf":       pla_nf_r,
        "petg_nf_kg":   petg_nf_kg,
        "pla_nf_kg":    pla_nf_kg,
        "petg_waste":   petg_w_r,
        "pla_waste":    pla_w_r,
        # Фінансові дані — залишаємо порожніми (беруться з _Drukar_Product)
        "income":       [None]*MONTH_COUNT,
        "expenses":     [None]*MONTH_COUNT,
        "profit":       [None]*MONTH_COUNT,
        "cost_petg_kg": [None]*MONTH_COUNT,
        "cost_pla_kg":  [None]*MONTH_COUNT,
    }

    print(f"\n  PETG prod (from _AllData_Product): {data['petg_prod']}")
    print(f"  PLA prod:  {data['pla_prod']}")
    return data


def parse_production_from_journals(rows_list):
    """
    Читає основні Журнали локацій (Журнал.Локація1, Журнал.Локація2, ...) напряму.
    Використовується для розрахунку ВИРОБНИЦТВО / НФ / БРАК для ПнЛ і собівартості.
    НЕ замінює _AllData_Product — вклади/мотивація операторів залишаються як є.

    Структура журналу (рядки з індексу 2, тобто пропускаємо 2 рядки заголовків):
      col 0  = Дата (datetime, ffill по блоках)
      col 6  = Зміна (День/Ніч)
      col 7  = Лінія
      col 8  = Вид (PETG 2.5 / PETG 3.0 / PLA 3.0 / ...)
      col 9  = Кількість шт (вироблено)
      col 10 = Вага кг (вироблено)
      col 11 = НФ кг
      col 12 = Відхід (Брак) кг

    rows_list: список списків рядків — по одному на кожен журнал локації.
    """
    from collections import defaultdict
    from datetime import datetime as _dt, date as _date, timedelta

    def _safe(val):
        try:
            v = str(val).replace(',', '.').replace(' ', '').replace('\xa0', '').strip()
            return float(v) if v else 0.0
        except:
            return 0.0

    def _parse_day(val):
        """Повертає date або None. Приймає datetime, Excel-serial, 'YYYY-MM-DD', 'DD.MM.YYYY',
        'Date(2026,6,6)' та інші варіанти gviz (через _mc9sl_parse_date)."""
        if hasattr(val, 'strftime'):
            try: return val.date() if hasattr(val, 'date') else val
            except Exception: return None
        if isinstance(val, (int, float)) and 40000 < val < 60000:
            return _date(1899, 12, 30) + timedelta(days=int(val))
        sv = str(val or '').strip()
        if not sv or sv.lower() in ('nan', 'none', 'nat'):
            return None
        try:
            fv = float(sv.replace(',', '.'))
            if 40000 < fv < 60000:
                return _date(1899, 12, 30) + timedelta(days=int(fv))
            return None   # просто число (напр. номер тижня "52" у заголовку)
        except ValueError:
            pass
        try:
            return _mc9sl_parse_date(sv)
        except Exception:
            return None

    # Маппінг назв Видів з журналу → назва SKU для дашборду (має збігатися з продажами)
    SKU_DISPLAY_MAP = {
        'PETG 2.5':     'PETG 2.5кг',
        'PETG 3.0':     'PETG 3кг',
        'PETG 3.0 RED': 'PETG 3кг RED',
        'PETG 1.0':     'PETG 1кг',
        'PETG 1.0 ':    'PETG 1кг',
        'PLA 2.5':      'PLA 2.5кг',
        'PLA 3.0':      'PLA 3кг',
    }
    import re as _re_sku
    def _sku_display(vid):
        v = vid.strip()
        if v in SKU_DISPLAY_MAP:
            return SKU_DISPLAY_MAP[v]
        # Варіанти типу "PETG 3,0 White" / "PETG 3,0 прозорий" / "PETG 2.4"
        m = _re_sku.match(r'^(PETG|PLA)\s*(\d+(?:[.,]\d+)?)\s*(.*)$', v, _re_sku.IGNORECASE)
        if not m:
            return v
        w = str(float(m.group(2).replace(',', '.'))).rstrip('0').rstrip('.')
        suffix = m.group(3).strip()
        return f"{m.group(1).upper()} {w}кг" + (f" {suffix.upper()}" if suffix else '')

    monthly = defaultdict(lambda: {
        'petg': 0.0, 'pla': 0.0,
        'petg_nf': 0.0, 'pla_nf': 0.0,
        'petg_waste': 0.0, 'pla_waste': 0.0,
        'petg_pcs': 0.0, 'pla_pcs': 0.0,
    })
    # per-SKU: sku_display → ym → kg
    from collections import defaultdict as _dd
    sku_monthly = _dd(lambda: _dd(float))
    # 🆕 per-day per-SKU (для вкладки "Товар" з фільтром тиждень/місяць/рік)
    sku_daily = _dd(float)   # (YYYY-MM-DD, sku) → kg
    date_typos = 0

    # 🆕 кг по (дата, лінія) з розбивкою День/Ніч — для heatmap / День vs Ніч /
    # тижневої завантаженості, коли _AllData_Product зламаний.
    line_daily = _dd(lambda: [0.0, 0.0, 0.0])   # (YYYY-MM-DD, 'ЛІНІЯ N', loc) → [day, night, зміна не розпізнана]
    journal_errors = []

    total_rows = 0
    today = _date.today()
    for loc_idx, rows in enumerate(rows_list, start=1):
        if not rows or len(rows) < 3:
            continue
        # 🆕 30.11.2026: журнал нової локації ще не заповнений (лише заготовки рядків без дат) —
        # це не «зміна структури», тож без помилки/банера, просто пропускаємо.
        if not any(re.match(r'^\s*(\d{1,2}[./]\d{1,2}[./]\d{4}|\d{4}-\d{2}-\d{2}|4\d{4}(?:[.,]\d+)?)\s*$', _cell(r[0]))
                   for r in rows[2:] if r):
            print(f"  Журнал Лок{loc_idx}: ще немає записів з датою — пропущено")
            continue
        jc, jerr = detect_journal_cols(rows, f'Журнал Лок{loc_idx}')
        if jerr:
            print(f"  WARNING {jerr}")
            journal_errors.append(jerr)
            continue
        c_date, c_shift, c_line, c_vid = jc['date'], jc['shift'], jc['line'], jc['vid']
        c_pcs, c_kg, c_nf, c_waste = jc['pcs'], jc['kg'], jc['nf'], jc['waste']
        min_len = max(c_vid, c_line, c_shift) + 1
        # Рядки даних починаються з індексу 2 (пропускаємо 2 рядки заголовків)
        cur_day = None
        cur_shift = ''   # зміна заповнена лише в першому рядку блоку → forward-fill
        for row in rows[jc['start']:]:
            if not row or len(row) < min_len:
                continue

            # col 0 = дата (може бути порожньо — тоді ffill).
            # Захист від описок (2029 замість 2026, лютий посеред грудня): нова дата
            # приймається, лише якщо вона в межах -3…+20 днів від попередньої
            # прийнятої (і не в майбутньому). Інакше — вважаємо опискою і
            # лишаємо попередню дату зміни.
            _sh_cell = str(row[c_shift]).strip().lower() if len(row) > c_shift else ''
            if _sh_cell:
                cur_shift = _sh_cell
            d = _parse_day(row[c_date])
            if d is not None:
                if cur_day is None:
                    if d <= today + timedelta(days=1):
                        cur_day = d
                    else:
                        date_typos += 1
                else:
                    delta = (d - cur_day).days
                    if -3 <= delta <= 20 and d <= today + timedelta(days=1):
                        cur_day = d
                    else:
                        date_typos += 1
            if cur_day is None:
                continue
            ym = cur_day.strftime('%Y-%m')
            if ym < '2025-11':
                continue

            # Вид продукту (колонка визначена detect_journal_cols)
            vid = str(row[c_vid]).strip() if len(row) > c_vid else ''
            if not vid or vid in ('nan', 'None', ''):
                continue
            is_petg = 'PETG' in vid.upper()
            is_pla  = 'PLA'  in vid.upper() and not is_petg
            if not is_petg and not is_pla:
                continue

            pcs   = _safe(row[c_pcs])   if len(row) > c_pcs   else 0.0  # Кількість шт
            kg    = _safe(row[c_kg])    if len(row) > c_kg    else 0.0  # Вага кг
            nf    = _safe(row[c_nf])    if len(row) > c_nf    else 0.0  # НФ кг
            waste = _safe(row[c_waste]) if len(row) > c_waste else 0.0  # Відхід кг

            # 🆕 лінія × день × зміна
            _ln = str(row[c_line]).strip().upper()
            _lm = re.search(r'(\d+)\s*$', _ln)
            _sh = cur_shift
            if _lm and kg > 0:
                _key = (cur_day.strftime('%Y-%m-%d'), f'ЛІНІЯ {int(_lm.group(1))}', loc_idx)
                if _sh.startswith('д') or _sh == 'day':
                    line_daily[_key][0] += kg
                elif _sh.startswith('н') or _sh == 'night':
                    line_daily[_key][1] += kg
                else:
                    line_daily[_key][2] += kg

            if is_petg:
                monthly[ym]['petg']       += kg
                monthly[ym]['petg_pcs']   += pcs
                monthly[ym]['petg_nf']    += nf
                monthly[ym]['petg_waste'] += waste
            else:
                monthly[ym]['pla']        += kg
                monthly[ym]['pla_pcs']    += pcs
                monthly[ym]['pla_nf']     += nf
                monthly[ym]['pla_waste']  += waste
            # per-SKU accumulation
            sku_disp = _sku_display(vid)
            sku_monthly[sku_disp][ym] += kg
            if kg > 0:
                sku_daily[(cur_day.strftime('%Y-%m-%d'), sku_disp)] += kg
            total_rows += 1

    if date_typos:
        print(f"  parse_production_from_journals: пропущено {date_typos} дат-описок (лишено дату попередньої зміни)")
    print(f"  parse_production_from_journals: {total_rows} data rows, {len(monthly)} months")

    petg_prod  = [round(monthly[m]['petg'],  1) if m in monthly else None for m in MONTH_ORDER]
    pla_prod   = [round(monthly[m]['pla'],   1) if m in monthly else None for m in MONTH_ORDER]
    petg_nf_kg = [round(monthly[m]['petg_nf'],   1) if m in monthly else None for m in MONTH_ORDER]
    pla_nf_kg  = [round(monthly[m]['pla_nf'],    1) if m in monthly else None for m in MONTH_ORDER]
    petg_w_kg  = [round(monthly[m]['petg_waste'], 1) if m in monthly else None for m in MONTH_ORDER]
    pla_w_kg   = [round(monthly[m]['pla_waste'],  1) if m in monthly else None for m in MONTH_ORDER]
    petg_pcs   = [round(monthly[m]['petg_pcs']) if m in monthly else None for m in MONTH_ORDER]
    pla_pcs    = [round(monthly[m]['pla_pcs'])  if m in monthly else None for m in MONTH_ORDER]

    total_prod = [
        round((petg_prod[i] or 0) + (pla_prod[i] or 0), 1)
        if petg_prod[i] is not None or pla_prod[i] is not None else None
        for i in range(MONTH_COUNT)
    ]

    nf_pct = []; waste_pct = []
    for i in range(MONTH_COUNT):
        pp = (petg_prod[i] or 0) + (pla_prod[i] or 0)
        nf_pct.append(   round(((petg_nf_kg[i] or 0) + (pla_nf_kg[i] or 0)) / pp * 100, 2) if pp else None)
        waste_pct.append(round(((petg_w_kg[i]  or 0) + (pla_w_kg[i]  or 0)) / pp * 100, 2) if pp else None)

    petg_nf_r = [round((petg_nf_kg[i] or 0) / (petg_prod[i] or 1) * 100, 2) if petg_prod[i] else None for i in range(MONTH_COUNT)]
    pla_nf_r  = [round((pla_nf_kg[i]  or 0) / (pla_prod[i]  or 1) * 100, 2) if pla_prod[i]  else None for i in range(MONTH_COUNT)]
    petg_w_r  = [round((petg_w_kg[i]  or 0) / (petg_prod[i] or 1) * 100, 2) if petg_prod[i] else None for i in range(MONTH_COUNT)]
    pla_w_r   = [round((pla_w_kg[i]   or 0) / (pla_prod[i]  or 1) * 100, 2) if pla_prod[i]  else None for i in range(MONTH_COUNT)]

    # Будуємо PROD_BY_SKU: {sku_display: [14 значень по MONTH_ORDER]}
    all_skus_sorted = sorted(sku_monthly.keys(), key=lambda s: (
        0 if s.startswith('PETG 2') else
        1 if s.startswith('PETG 3к') and 'RED' not in s else
        2 if 'RED' in s else
        3 if s.startswith('PETG 1') else
        4 if s.startswith('PLA 2') else
        5
    ))
    prod_by_sku = {
        sku: [round(sku_monthly[sku].get(m, 0.0), 1) if sku_monthly[sku].get(m, 0) > 0 else None
              for m in MONTH_ORDER]
        for sku in all_skus_sorted
    }

    result = {
        # кг вироблено (для дашборду і ПнЛ)
        'petg_prod':    petg_prod,
        'pla_prod':     pla_prod,
        'total_prod':   total_prod,
        # штуки вироблено (для якісної таблиці)
        'petg_pcs':     petg_pcs,
        'pla_pcs':      pla_pcs,
        # НФ
        'petg_nf_kg':   petg_nf_kg,
        'pla_nf_kg':    pla_nf_kg,
        'petg_nf':      petg_nf_r,
        'pla_nf':       pla_nf_r,
        'nf_pct':       nf_pct,
        # Брак (Відхід)
        'petg_waste_kg': petg_w_kg,
        'pla_waste_kg':  pla_w_kg,
        'petg_waste':   petg_w_r,
        'pla_waste':    pla_w_r,
        'waste_pct':    waste_pct,
        # per-SKU для таба "Товар"
        'prod_by_sku':    prod_by_sku,
        'prod_sku_list':  all_skus_sorted,
        # 🆕 денні дані: [[YYYY-MM-DD, sku, kg], ...]
        'prod_daily':     [[dk, sk, round(v, 2)] for (dk, sk), v in sorted(sku_daily.items())],
        # 🆕 [[YYYY-MM-DD, 'ЛІНІЯ N', loc, kg_день, kg_ніч, kg_зміна_невідома], ...]
        'line_daily':     [[dk, ln, lc, round(v[0], 1), round(v[1], 1), round(v[2], 1)]
                           for (dk, ln, lc), v in sorted(line_daily.items())],
        'journal_errors': journal_errors,
    }

    print(f"  PETG prod (journals): {petg_prod}")
    print(f"  PLA  prod (journals): {pla_prod}")
    print(f"  PETG НФ kg:           {petg_nf_kg}")
    print(f"  PLA  НФ kg:           {pla_nf_kg}")
    print(f"  PETG Брак kg:         {petg_w_kg}")
    print(f"  PLA  Брак kg:         {pla_w_kg}")
    return result


def _empty_production():
    return {
        "updated": datetime.utcnow().strftime('%d.%m.%Y %H:%M UTC'),
        "petg_prod": [None]*MONTH_COUNT, "pla_prod": [None]*MONTH_COUNT,
        "petg_packed": [None]*MONTH_COUNT, "pla_packed": [None]*MONTH_COUNT,
        "total_prod": [None]*MONTH_COUNT, "nf_pct": [None]*MONTH_COUNT,
        "waste_pct": [None]*MONTH_COUNT, "petg_nf": [None]*MONTH_COUNT,
        "pla_nf": [None]*MONTH_COUNT, "petg_nf_kg": [None]*MONTH_COUNT,
        "pla_nf_kg": [None]*MONTH_COUNT, "petg_waste": [None]*MONTH_COUNT,
        "pla_waste": [None]*MONTH_COUNT, "income": [None]*MONTH_COUNT,
        "expenses": [None]*MONTH_COUNT, "profit": [None]*MONTH_COUNT,
        "cost_petg_kg": [None]*MONTH_COUNT, "cost_pla_kg": [None]*MONTH_COUNT,
        "petg_waste_kg": [None]*MONTH_COUNT, "pla_waste_kg": [None]*MONTH_COUNT,
        "petg_pcs": [None]*MONTH_COUNT, "pla_pcs": [None]*MONTH_COUNT,
        "prod_by_sku": {}, "prod_sku_list": [],
    }

def parse_production(rows):
    col_map, _ = detect_month_columns(rows)

    def vals(kw):
        row = get_row(rows, kw)
        return extract_row_by_month(row, col_map) if row else [None]*MONTH_COUNT

    petg_prod  = vals('PETG, Продукции, кг')
    pla_prod   = vals('PLA, Продукции, кг')
    petg_nf_kg = vals('PETG, НФ, кг')
    pla_nf_kg  = vals('PLA, НФ, кг')
    petg_w_kg  = vals('PETG, Брак, кг')
    pla_w_kg   = vals('PLA, Брак, кг')
    expenses   = vals('Разом (всі витрати)')
    income     = vals('ДОХОД, грн')
    profit     = vals('Операційний')
    petg_nf_r  = vals('PETG, НФ, %')
    pla_nf_r   = vals('PLA, НФ, %')
    petg_w_r   = vals('PETG, Брак, %')
    pla_w_r    = vals('PLA, Брак, %')

    # Себестоимость/кг — строки после заголовка
    cpkg_petg = [None]*MONTH_COUNT
    cpkg_pla  = [None]*MONTH_COUNT
    found_sebest = False
    for i, row in enumerate(rows):
        row_str = ' '.join(str(c) for c in row).lower()
        if 'себестоимость 1 кг' in row_str or 'себестоимість 1 кг' in row_str:
            found_sebest = True
            print(f"  Себестоимость header found at row {i}: {row[:6]}")
            if i+1 < len(rows):
                cpkg_petg = extract_row_by_month(rows[i+1], col_map)
                print(f"  PETG raw row[{i+1}]: {rows[i+1][:20]}")
            if i+2 < len(rows):
                cpkg_pla  = extract_row_by_month(rows[i+2], col_map)
                print(f"  PLA  raw row[{i+2}]: {rows[i+2][:20]}")
            break
    if not found_sebest:
        print(f"  WARNING: 'Себестоимость 1 кг' row NOT FOUND in {len(rows)} rows!")
        print(f"  First 30 rows col A: {[str(r[0])[:30] if r else '' for r in rows[:30]]}")

    # Суммарный НФ% и Брак%
    nf_pct=[]; waste_pct=[]
    for i in range(MONTH_COUNT):
        pp = (petg_prod[i] or 0) + (pla_prod[i] or 0)
        nf_pct.append(round(((petg_nf_kg[i] or 0)+(pla_nf_kg[i] or 0))/pp*100,2) if pp else None)
        waste_pct.append(round(((petg_w_kg[i] or 0)+(pla_w_kg[i] or 0))/pp*100,2) if pp else None)

    total_prod = [
        round((petg_prod[i] or 0)+(pla_prod[i] or 0), 1)
        if petg_prod[i] is not None or pla_prod[i] is not None else None
        for i in range(MONTH_COUNT)
    ]

    data = {
        "updated":      datetime.utcnow().strftime('%d.%m.%Y %H:%M UTC'),
        "petg_prod":    [round(v,1) if v else None for v in petg_prod],
        "pla_prod":     [round(v,1) if v else None for v in pla_prod],
        "total_prod":   total_prod,
        "nf_pct":       nf_pct, "waste_pct": waste_pct,
        "petg_nf":      [pct(v) for v in petg_nf_r],
        "pla_nf":       [pct(v) for v in pla_nf_r],
        "petg_waste":   [pct(v) for v in petg_w_r],
        "pla_waste":    [pct(v) for v in pla_w_r],
        "income":       [round(v) if v else None for v in income],
        "expenses":     [round(v) if v else None for v in expenses],
        "profit":       [round(v) if v else None for v in profit],
        "cost_petg_kg": [round(v,2) if v else None for v in cpkg_petg],
        "cost_pla_kg":  [round(v,2) if v else None for v in cpkg_pla],
    }

    # Print summary
    print(f"\n  PETG prod: {data['petg_prod']}")
    print(f"  Cost PETG: {data['cost_petg_kg']}")
    print(f"  Cost PLA:  {data['cost_pla_kg']}")
    print(f"  PLA prod:  {data['pla_prod']}")
    print(f"  Income:    {data['income']}")
    return data

def parse_calculator(rows):
    result = {"petg_price": 146.4, "pla_price": 175.5, "waste_pct": 5.0}
    try:
        r1 = get_row(rows, 'цена сырья PETG')
        if r1:
            v = f(r1[1])
            if v: result["petg_price"] = v
        r2 = get_row(rows, 'цена сырья PLA')
        if r2:
            v = f(r2[1])
            if v: result["pla_price"] = v
        r3 = get_row(rows, 'Брака и НФ')
        if r3:
            v = f(r3[1])
            if v: result["waste_pct"] = round(v*100 if v<1 else v, 1)
        print(f"  Calc: PETG={result['petg_price']}, PLA={result['pla_price']}, waste={result['waste_pct']}%")
    except Exception as e:
        print(f"  Calc error: {e}")
    return result

def parse_calc_extended(rows):
    result = {"granule": 112.2}
    try:
        r = get_row(rows, 'гранул')
        if r:
            v = f(r[1])
            if v: result["granule"] = v
        print(f"  Extended calc: granule={result['granule']}")
    except Exception as e:
        print(f"  Extended calc error: {e}")
    return result



def parse_lines_heatmap_from_alldata(rows):
    """
    Агрегує кг готової продукції по лінії × місяць з _AllData_Product.
    Структура: A=Дата(0), B=Зміна(1), C=Оператор(2), D=Вклад%(3),
               E=Лінія(4), F=Вид(5), H=Вес кг(вклад)(7)
    Локація визначається по LINES_SHEET_ID/LINES_SHEET_ID2 порівнянням.
    """
    import re as _re
    from collections import defaultdict
    from datetime import date as _date, timedelta, datetime as _dt

    UA_SHORT = {
        '01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
        '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'
    }

    if not rows or len(rows) < 2:
        print("  HM: _AllData_Product empty")
        return [], {}

    monthly = defaultdict(lambda: defaultdict(float))
    seen = set()

    for row in rows[1:]:
        if not row or len(row) < 8: continue

        # Дата
        date_val = row[0]
        dt = None; date_str = None
        if hasattr(date_val, 'strftime'):
            dt = date_val; date_str = dt.strftime('%Y-%m-%d')
        elif isinstance(date_val, (int, float)) and 40000 < date_val < 60000:
            dt = _date(1899, 12, 30) + timedelta(days=int(date_val))
            date_str = dt.strftime('%Y-%m-%d')
        elif isinstance(date_val, str):
            for fmt in ('%d.%m.%Y','%Y-%m-%d'):
                try:
                    dt = _dt.strptime(str(date_val)[:10], fmt).date()
                    date_str = dt.strftime('%Y-%m-%d'); break
                except: pass
        if not dt or not date_str: continue
        ym = date_str[:7]
        if ym < '2025-11': continue

        shift = str(row[1]).strip() if row[1] else ''
        line  = str(row[4]).strip().upper() if len(row) > 4 and row[4] else ''
        if not line: continue
        m = _re.match(r'.*?(\d+)$', line)
        if m: line = f'ЛІНІЯ {m.group(1)}'

        # Дедупликація (дата, зміна, лінія)
        key = (date_str, shift, line)
        if key in seen: continue
        seen.add(key)

        try:
            contrib = float(str(row[3]).replace('%','').replace(',','.').strip())
            if contrib > 1.5: contrib /= 100.0
            if contrib <= 0: contrib = 1.0
        except: contrib = 1.0

        try: weight = float(str(row[7]).replace(',','.').strip()) / contrib
        except: continue
        if weight <= 0: continue

        monthly[line][ym] += weight

    if not monthly:
        print("  HM from _AllData_Product: no data")
        return [], {}

    all_months = sorted(
        ym for ym in set(m for d in monthly.values() for m in d)
        if ym >= '2025-11'
    )

    hm_labels = [f"{UA_SHORT[ym.split('-')[1]]} {ym.split('-')[0][2:]}" for ym in all_months]

    def line_num(ln):
        m = _re.search(r'(\d+)', ln)
        return int(m.group(1)) if m else 999

    hm_data = {}
    for line in sorted(monthly.keys(), key=line_num):
        hm_data[line] = [round(monthly[line].get(ym, 0)) for ym in all_months]

    total_kg = sum(sum(v.values()) for v in monthly.values())
    print(f"  HM from _AllData_Product: {len(hm_data)} lines x {len(all_months)} months, total={round(total_kg):,} kg")
    return hm_labels, hm_data

def heatmap_from_line_daily(line_daily):
    """Лінія × місяць (кг) з line_daily журналів — запасне джерело heatmap."""
    from collections import defaultdict
    UA_SHORT = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
                '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
    monthly = defaultdict(lambda: defaultdict(float))
    for r in (line_daily or []):
        d, ln = r[0], r[1]
        ym = d[:7]
        if ym >= '2025-11':
            monthly[ln][ym] += sum((x or 0) for x in r[3:])
    if not monthly:
        return [], {}
    months = sorted({m for v in monthly.values() for m in v})
    labels = [f"{UA_SHORT[m[5:7]]} {m[2:4]}" for m in months]
    def _n(ln):
        m = re.search(r'(\d+)', ln); return int(m.group(1)) if m else 999
    data = {ln: [round(monthly[ln].get(m, 0)) for m in months] for ln in sorted(monthly, key=_n)}
    print(f"  HM from journals: {len(data)} lines x {len(months)} months")
    return labels, data


def parse_norms(rows):
    """
    Читає лист НОРМЫ з Журнал.Локация1.
    Структура: B=Дата(1), C=Лінія(2), D=Продукція(3), E=МАКСИМУМ(4), F=Норма готовой прод. кг(5)
    Повертає dict: {лінія: {вид: норма_кг_за_зміну}}
    Беремо найсвіжіші норми для кожної пари лінія+вид.
    """
    from collections import defaultdict
    import re as _re
    from datetime import datetime as _dt, date as _date, timedelta

    if not rows or len(rows) < 2:
        return {}

    norms = {}  # (line, vid) -> (date, norm_kg)

    for row in rows[1:]:
        if not row or len(row) < 6: continue
        # Дата (col B = index 1)
        date_val = row[1]
        dt = None
        if hasattr(date_val, 'strftime'):
            dt = date_val
        elif isinstance(date_val, (int, float)) and 40000 < date_val < 60000:
            dt = _date(1899, 12, 30) + timedelta(days=int(date_val))
        elif isinstance(date_val, str):
            for fmt in ('%d.%m.%Y', '%Y-%m-%d'):
                try: dt = _dt.strptime(str(date_val)[:10], fmt).date(); break
                except: pass
        if dt is None: continue

        line = str(row[2]).strip().upper() if row[2] else ''
        vid  = str(row[3]).strip() if row[3] else ''
        if not line or not vid: continue

        # Норма готовой прод. кг (col F = index 5)
        try:
            norm = float(str(row[5]).replace(',', '.').replace(' ', '').replace('\xa0', ''))
            if norm <= 0: continue
        except: continue

        # Беремо найсвіжіші норми
        key = (line, vid)
        if key not in norms or dt > norms[key][0]:
            norms[key] = (dt, norm)

    # Формуємо результат
    result = {}
    for (line, vid), (dt, norm) in norms.items():
        if line not in result: result[line] = {}
        result[line][vid] = norm

    print(f"  Norms parsed: {sum(len(v) for v in result.values())} entries for {len(result)} lines")
    return result


def parse_lines_heatmap(rows_list):
    """
    Агрегує кг готової продукції по лінії × місяць.
    Джерело: лист Журнал.Локация1 / Журнал.Локация2
    Структура: рядок зміни — дата вказана тільки в першому рядку блоку,
    далі None (forward-fill). Кожен рядок = одна лінія за зміну.
    col A=Дата(0), G=Лінія(6), J=Вага кг(9)
    """
    from collections import defaultdict
    import re as _re

    UA_SHORT = {
        '01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
        '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'
    }

    monthly = defaultdict(lambda: defaultdict(float))

    for rows in rows_list:
        if not rows: continue

        # Detect header rows (first 3) and find col indexes dynamically
        # Default known positions after inserting new column F:
        #   date=A(0), line=H(7), weight=K(10)
        ci_date = 0; ci_line = 7; ci_weight = 10
        data_start = 2  # data starts at row index 2 (0-based)

        # Auto-detect from headers — scan all header rows
        # Журнал has 2 header rows: row0=merged headers, row1=sub-headers with column names
        for hi in range(min(3, len(rows))):
            hdr = [str(c).lower().strip() if c else '' for c in rows[hi]]
            if any('лін' in h or 'лини' in h for h in hdr):
                for i, h in enumerate(hdr):
                    if 'дата' in h or h == 'date': ci_date = i
                    if 'лін' in h or 'лини' in h: ci_line = i
                    if 'вага' in h or ('вес' in h and 'кг' in h): ci_weight = i
                # data_start = рядок після останнього заголовку
                # Для журналу завжди 2 рядки заголовків → data_start=2
                data_start = max(hi + 1, 2)
                break

        # Detect if this is "Аналіз вкладів" (has contrib col) or "Журнал" (no contrib, forward-fill date)
        ci_contrib = -1
        for hi2 in range(min(3, len(rows))):
            hdr2 = [str(c).lower().strip() if c else '' for c in rows[hi2]]
            for i, h in enumerate(hdr2):
                if 'вклад %' in h or h == 'вклад%':
                    ci_contrib = i
                    break
            if ci_contrib >= 0:
                break
        is_analiz = ci_contrib >= 0
        print(f"  Lines HM: source={'Аналіз вкладів' if is_analiz else 'Журнал'}, cols: date={ci_date} line={ci_line} weight={ci_weight} contrib={ci_contrib}")

        current_date = None
        current_date_str = None
        seen_lines = set()  # dedup: (date_str, shift, line) — один запис на лінію-зміну-день
        for row in rows[data_start:]:
            if not row: continue
            # Forward-fill date
            d = row[ci_date] if ci_date < len(row) else None
            if d is not None and hasattr(d, 'strftime'):
                current_date = d
                current_date_str = d.strftime('%Y-%m-%d')
            elif d is not None and isinstance(d, (int, float)) and 40000 < d < 60000:
                from datetime import date as _date, timedelta
                current_date = _date(1899, 12, 30) + timedelta(days=int(d))
                current_date_str = current_date.strftime('%Y-%m-%d')
            elif d is not None and isinstance(d, str) and len(d) >= 7:
                try:
                    from datetime import datetime as _dt
                    current_date = _dt.strptime(d[:10], '%Y-%m-%d')
                    current_date_str = d[:10]
                except: pass
            if current_date is None:
                continue

            w = row[ci_weight] if ci_weight < len(row) else None
            if not isinstance(w, (int, float)) or w <= 0:
                continue

            line = str(row[ci_line] if ci_line < len(row) else '').upper().strip()
            if not line:
                continue
            m = _re.match(r'.*?(\d+)$', line)
            if m:
                line = f'ЛІНІЯ {m.group(1)}'

            # Дедупликація: (дата, зміна, лінія) — тільки перший оператор
            ci_shift_hm = 1 if is_analiz else 6
            shift_hm = str(row[ci_shift_hm]).strip() if ci_shift_hm < len(row) and row[ci_shift_hm] else ''
            line_key = (current_date_str, shift_hm, line)
            if line_key in seen_lines:
                continue
            seen_lines.add(line_key)

            # For "Аналіз вкладів": w = вага×вклад%, need w/contrib to get full line weight
            # For "Журнал": w = full line weight already
            if is_analiz and ci_contrib >= 0:
                contrib = row[ci_contrib] if ci_contrib < len(row) else None
                if isinstance(contrib, (int, float)) and contrib > 0:
                    if contrib > 1.5: contrib /= 100
                    w = w / contrib

            ym = current_date.strftime('%Y-%m') if hasattr(current_date, 'strftime') else str(current_date)[:7]
            monthly[line][ym] += w

    if not monthly:
        print("  Lines HM: no data")
        return [], {}

    # Filter out stray old months (keep only from 2025-11 onwards)
    all_months = sorted(
        ym for ym in set(m for d in monthly.values() for m in d)
        if ym >= '2025-11'
    )
    if not all_months:
        return [], {}

    hm_labels = [
        f"{UA_SHORT[ym.split('-')[1]]} {ym.split('-')[0][2:]}"
        for ym in all_months
    ]

    def line_num(ln):
        m = _re.search(r'(\d+)', ln)
        return int(m.group(1)) if m else 999

    hm_data = {}
    for line in sorted(monthly.keys(), key=line_num):
        hm_data[line] = [round(monthly[line].get(ym, 0)) for ym in all_months]

    total_kg = sum(sum(v.values()) for v in monthly.values())
    print(f"  Lines HM: {len(hm_data)} lines x {len(all_months)} months, total={round(total_kg):,} kg")
    return hm_labels, hm_data



def parse_retail(rows):
    """
    Читає лист "2026" з окремого Google Sheet роздрібних продажів.
    Структура: col0=№, col1=ПІБ, col2=Дата, col4=Сума грн, col5=Продукт, col7=Кількість кг.
    Повертає: {'sku_ret_kg': {sku: [14 values]}, 'sku_ret_grn': {sku: [14 values]},
               'ret_kg_by_month': {ym: total_kg}, 'ret_grn_by_month': {ym: total_grn}}
    """
    from collections import defaultdict
    from datetime import datetime as _dt

    SKU_DISPLAY = {
        'PETG 3.0': 'PETG 3кг', 'PETG 2.5': 'PETG 2.5кг',
        'PETG 1.0': 'PETG 1кг', 'PLA 3.0':  'PLA 3кг',
        'PLA 2.5':  'PLA 2.5кг',
    }

    if not rows or len(rows) < 2:
        print("  WARNING: parse_retail — no rows")
        return {}

    sku_kg  = defaultdict(lambda: [0.0] * MONTH_COUNT)
    sku_grn = defaultdict(lambda: [0.0] * MONTH_COUNT)
    ret_kg_by_month  = defaultdict(float)
    ret_grn_by_month = defaultdict(float)
    parsed = 0

    for row in rows[1:]:   # пропускаємо рядок заголовку
        if not row or len(row) < 8: continue
        # col2 = дата
        raw = row[2]
        d = None
        if hasattr(raw, 'strftime'):
            d = raw
        elif isinstance(raw, str):
            s = raw.strip()
            for fmt in ('%Y-%m-%d %H:%M:%S', '%Y-%m-%d', '%d.%m.%Y'):
                try: d = _dt.strptime(s[:10], fmt); break
                except: pass
        if d is None: continue
        if d.year < 2020: continue
        ym = d.strftime('%Y-%m')
        try:
            mi = MONTH_ORDER.index(ym)
        except ValueError:
            continue

        # col5 = Продукт
        prod = str(row[5]).strip() if len(row) > 5 else ''
        sku  = SKU_DISPLAY.get(prod, prod if prod else None)
        if not sku or sku in ('nan', 'None', ''): continue

        def _n(v):
            try: return float(str(v).replace(',','.').replace(' ','').replace('\xa0','').strip()) if v else 0.0
            except: return 0.0

        kg  = _n(row[7]) if len(row) > 7 else 0.0
        grn = _n(row[4]) if len(row) > 4 else 0.0
        if kg <= 0 and grn <= 0: continue

        sku_kg[sku][mi]  += kg
        sku_grn[sku][mi] += grn
        ret_kg_by_month[ym]  += kg
        ret_grn_by_month[ym] += grn
        parsed += 1

    print(f"  parse_retail: {parsed} rows, {len(sku_kg)} SKUs")
    for ym in sorted(ret_kg_by_month):
        print(f"    {ym}: {round(ret_kg_by_month[ym],1)} кг, {round(ret_grn_by_month[ym]):,} грн")

    return {
        'sku_ret_kg':       {sk: [round(v,1) if v>0 else None for v in sku_kg[sk]]  for sk in sku_kg},
        'sku_ret_grn':      {sk: [round(v,1) if v>0 else None for v in sku_grn[sk]] for sk in sku_grn},
        'ret_kg_by_month':  dict(ret_kg_by_month),
        'ret_grn_by_month': dict(ret_grn_by_month),
    }


def _pnl_num(v):
    """
    Надійний парсер чисел саме для gviz CSV-експорту P&L: клітинки з форматом
    '#,##0' (Доходи, EBITDA, Залишки — усі великі суми) приходять як ТЕКСТ з
    комою-розділювачем тисяч, напр. "7,643,149". Загальна функція f() робить
    replace(',', '.') розраховуючи на ДЕСЯТКОВУ кому (напр. "12,5" → 12.5) —
    і ламає "7,643,149" на "7.643.149" (кілька крапок → parse fail → None).
    Тут розрізняємо: кома-тисячі (групи РІВНО по 3 цифри) → прибираємо коми;
    інакше (напр. "12,5") → кома як десяткова, замінюємо на крапку.
    """
    import re
    s = str(v).strip().replace('\xa0', '').replace(' ', '')
    if not s: return None
    if re.match(r'^-?\d{1,3}(,\d{3})+(\.\d+)?$', s):
        s = s.replace(',', '')
    else:
        s = s.replace(',', '.')
    try:
        return float(s)
    except:
        return None

def _cal_extract_row_by_month(row, col_map):
    """Як extract_row_by_month(), але через _pnl_num() замість f() — для
    великих сум з P&L (Доходи/EBITDA/Залишки), де f() ламається на комах-тисячах."""
    result = [None] * MONTH_COUNT
    for i, month_key in enumerate(MONTH_ORDER):
        ci = col_map.get(month_key)
        if ci is not None and row and ci < len(row):
            result[i] = _pnl_num(row[ci])
    return result

def _ship_num(v):
    """🆕 2026-11-27: число з клітинки журналу в будь-якому форматі —
    «3 615,00» (пробіл/NBSP/вузький NBSP як роздільник тисяч, кома як десяткова),
    «3615.00», «1,670.00». export?format=csv віддає відформатовані значення."""
    import re as _rn
    t = _rn.sub(r'[\s\u00a0\u202f\u2009]', '', str(v or ''))
    if not t:
        return 0.0
    if ',' in t and '.' in t:
        t = t.replace(',', '')            # 1,670.00 → 1670.00
    elif ',' in t:
        t = t.replace(',', '.')           # 3615,00 → 3615.00
    t = _rn.sub(r'[^\d.\-]', '', t)
    try:
        return float(t)
    except ValueError:
        return 0.0


def parse_sales_from_journal(rows, retail_rows=None):
    """
    Парсить продажі з Журналу Відвантажень (SHIP_SHEET_ID, лист "Відвантаження") —
    об'єднаний реєстр ТОВ(Стрім)+ФОП(Роздріб)+Easy(Изи). Повертає ТОЧНО ТУ Ж
    структуру, що й parse_sales() (з _AllData_$) — щоб не чіпати нічого нижче
    за течією (template.html, main()).

    Чому перехід з _AllData_$ на Журнал: _AllData_$ відстає від бухгалтера і
    давав занижений/нульовий дохід за щойно завершені місяці (той самий баг,
    що ламав П&Л — Червень показував 0 замість факту). Журнал Відвантажень
    веде облік по факту відвантаження (дата+сума), без затримки бухобліку.

    Мапінг колонок реального листа (перевірено на живому файлі):
      'Дата відвантаження', 'Назва товару', 'Маса, кг', 'Сума, грн', 'Джерело'.
    Колонка "Джерело" містить коди:
      SRC1 = Роздріб (ФОП)      → канал "Розница"
      SRC2 = Опт (Стрім, ТОВ)   → канал "Опт", підканал opt1
      SRC3 = Опт2 (Изи, Easy)   → канал "Опт", підканал opt2
    (Це узгоджено з тим самим мапінгом, що вже використано в PnL_Generator.gs
    та Balance_Generator.gs для доходу ТОВ/ФОП/Easy.)
    """
    from collections import defaultdict
    import re

    if not rows or len(rows) < 2:
        print("  WARNING: журнал відвантажень порожній")
        return {}

    header = [str(c or '').strip().lower() for c in rows[0]]
    def find_col(*needles):
        for i, h in enumerate(header):
            if all(n in h for n in needles):
                return i
        return None

    col_date = find_col('дата', 'відвантаж')
    col_name = find_col('назва', 'товар')
    col_kg   = find_col('маса')
    col_sum  = find_col('сума')
    col_src  = find_col('джерело')

    if col_date is None or col_sum is None:
        print(f"  WARNING: не знайдено колонки Дата відвантаження/Сума у журналі. Заголовок: {header}")
        return {}

    data_rows = []
    for row in rows[1:]:
        if len(row) <= max(col_date, col_sum): continue
        date_raw = str(row[col_date]).strip()
        if not date_raw: continue
        try:
            from datetime import datetime as dt
            d = None
            for fmt in ('%Y-%m-%d %H:%M:%S', '%Y-%m-%d', '%d.%m.%Y', '%m/%d/%Y'):
                try: d = dt.strptime(date_raw[:10], fmt); break
                except: pass
            if d is None:
                parts = date_raw.split('/')
                if len(parts) == 3:
                    p0, p1, p2 = int(parts[0]), int(parts[1]), int(parts[2])
                    if p2 > 1000: d = dt(p2, p0, p1)
                    else: d = dt(p2, p1, p0)
            if d is None: continue
            if d.year < 2020: continue
        except: continue

        revenue = _ship_num(row[col_sum])
        kg = _ship_num(row[col_kg]) if col_kg is not None and len(row) > col_kg else 0.0
        if revenue <= 0 and kg <= 0: continue

        product = str(row[col_name]).strip() if col_name is not None and len(row) > col_name else ''
        src_code = str(row[col_src]).strip().upper() if col_src is not None and len(row) > col_src else ''

        if src_code == 'SRC1':
            channel, op_type = 'Розница', 'Роздріб'
        elif src_code == 'SRC2':
            channel, op_type = 'Опт', 'СТРИМТЕХНО'
        elif src_code == 'SRC3':
            channel, op_type = 'Опт', 'EASY'
        else:
            continue  # невизначене джерело — пропускаємо (не вигадуємо канал)

        plastic = 'PETG' if 'PETG' in product.upper() else ('PLA' if 'PLA' in product.upper() else '')
        ym = d.strftime('%Y-%m')
        data_rows.append({'ym': ym, 'channel': channel, 'product': product, 'plastic': plastic,
                           'revenue': revenue, 'kg': kg, 'op_type': op_type,
                           'date': d.strftime('%Y-%m-%d')})

    if not data_rows:
        print("  WARNING: no sales data parsed from journal")
        return {}

    # 🆕 Роздріб — з Журналу роздрібних продажів (повніший): у Журнал відвантажень потрапляють лише рядки
    # з «Датою відгрузки». Припущення (погоджено 23.11.2026): якщо дати відгрузки немає — вона = дата оплати.
    reg = _retail_register_rows(retail_rows) if retail_rows else []
    if reg:
        first_ym = min(r['ym'] for r in reg)
        before = len(data_rows)
        data_rows = [r for r in data_rows if not (r['channel'] == 'Розница' and r['ym'] >= first_ym)] + reg
        print(f"  Роздріб з реєстру: {len(reg)} рядків (з {first_ym}); замінено SRC1 журналу: {before - (len(data_rows) - len(reg))}")

    res = _sales_rows_to_result(data_rows)
    # 🆕 2026-11-27: суми журналу по каналах (для звірки з P&L): Стрім=SRC2, Изи=SRC3, Роздріб
    rj = {}
    for r in data_rows:
        k = {'СТРИМТЕХНО': 'strim', 'EASY': 'izi', 'Роздріб': 'ret'}.get(r.get('op_type'))
        if not k: continue
        d = rj.setdefault(r['ym'], {'strim': 0.0, 'izi': 0.0, 'ret': 0.0})
        d[k] += r['revenue']
    res['recon_journal'] = rj
    return res


def _retail_register_rows(rows):
    """Журнал роздрібних продажів (лист «2026») → рядки продажів у форматі parse_sales_from_journal.
    Дата = «Дата відгрузки», а якщо порожня — «Дата оплати» (припущення для роздробу)."""
    import re as _r
    from datetime import datetime as _dt
    if not rows or len(rows) < 2:
        return []
    hdr = [str(c or '').strip().lower() for c in rows[0]]
    def col(*n):
        for i, h in enumerate(hdr):
            if all(x in h for x in n):
                return i
        return None
    c_pay, c_ship, c_kg = col('дата', 'оплат'), col('дата', 'відгруз'), col('кількість', 'кг')
    c_sum, c_prod = col('сума'), col('продукт')
    if c_pay is None or c_kg is None:
        print(f"  WARNING retail register: не знайдено колонок. {hdr}")
        return []
    def num(x):
        raw = str(x or '')
        t = _r.sub(r'[^\d,]', '', raw).replace(',', '.') if ',' in raw else _r.sub(r'[^\d.]', '', raw).strip('.')
        try: return float(t)
        except ValueError: return 0.0
    def date(x):
        t = str(x or '').strip()
        m = _r.match(r'(\d{4})-(\d{2})-(\d{2})', t)
        if m:
            try: return _dt(int(m.group(1)), int(m.group(2)), int(m.group(3)))
            except ValueError: return None
        m = _r.match(r'(\d{1,2})[./](\d{1,2})[./](\d{4})', t)
        if not m: return None
        try: return _dt(int(m.group(3)), int(m.group(2)), int(m.group(1)))
        except ValueError: return None
    g = lambda r, i: r[i] if i is not None and i < len(r) else ''
    out = []
    for r in rows[1:]:
        kg = num(g(r, c_kg)); rev = num(g(r, c_sum))
        if kg <= 0 and rev <= 0: continue
        d = date(g(r, c_ship)) or date(g(r, c_pay))
        if d is None or d.year < 2020: continue
        prod = str(g(r, c_prod)).strip()
        m = _r.search(r'(PETG|PLA)\s*([\d.,]+)', prod, _r.I)
        product = f"{m.group(1).upper()} {m.group(2).replace(',', '.').rstrip('0').rstrip('.')} кг" if m else prod
        plastic = 'PETG' if 'PETG' in prod.upper() else ('PLA' if 'PLA' in prod.upper() else '')
        out.append({'ym': d.strftime('%Y-%m'), 'channel': 'Розница', 'product': product, 'plastic': plastic,
                    'revenue': rev, 'kg': kg, 'op_type': 'Роздріб', 'date': d.strftime('%Y-%m-%d')})
    return out


def _sales_rows_to_result(data_rows):
    """Спільна частина parse_sales/parse_sales_from_journal: перетворює вже
    розпарсені рядки {ym, channel, product, plastic, revenue, kg, op_type}
    на фінальний словник result — ІДЕНТИЧНИЙ формат для обох джерел."""
    from collections import defaultdict
    import re as _rsk

    months_sorted = sorted(set(r['ym'] for r in data_rows))

    monthly_opt = defaultdict(float)
    monthly_ret = defaultdict(float)
    monthly_opt1_kg = defaultdict(float)
    monthly_opt2_kg = defaultdict(float)
    monthly_ret_kg  = defaultdict(float)

    def get_kg_channel(op_type):
        t = str(op_type).strip()
        if 'СТРИМТЕХНО' in t or 'Стримтехно' in t: return 'opt1'
        if 'EASY' in t or 'Easy' in t:               return 'opt2'
        if 'Розниц' in t or 'розниц' in t:           return 'ret'
        if 'Роздріб' in t or 'роздріб' in t:         return 'ret'   # Журнал Відвантажень: op_type='Роздріб' (SRC1)
        return None

    for r in data_rows:
        if r['channel'] == 'Опт':     monthly_opt[r['ym']] += r['revenue']
        elif r['channel'] == 'Розница': monthly_ret[r['ym']] += r['revenue']
        ch = get_kg_channel(r.get('op_type', ''))
        if ch == 'opt1': monthly_opt1_kg[r['ym']] += r['kg']
        elif ch == 'opt2': monthly_opt2_kg[r['ym']] += r['kg']
        elif ch == 'ret':  monthly_ret_kg[r['ym']]  += r['kg']

    def mk_labels(months):
        UA_SHORT = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер','07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
        out = []
        for m in months:
            y, mo = m.split('-')
            out.append(f"{UA_SHORT[mo]} {y[2:]}")
        return out

    labels = mk_labels(months_sorted)
    sales_opt = [round(monthly_opt.get(m, 0)) for m in months_sorted]
    sales_ret = [round(monthly_ret.get(m, 0)) for m in months_sorted]

    prod_rev = defaultdict(float)
    for r in data_rows: prod_rev[r['product']] += r['revenue']
    top10 = sorted(prod_rev.items(), key=lambda x: -x[1])[:10]

    petg_rev = defaultdict(float); petg_kg = defaultdict(float)
    pla_rev  = defaultdict(float); pla_kg  = defaultdict(float)
    for r in data_rows:
        if r['plastic'] == 'PETG' and r['kg'] > 0:
            petg_rev[r['ym']] += r['revenue']; petg_kg[r['ym']] += r['kg']
        elif r['plastic'] == 'PLA' and r['kg'] > 0:
            pla_rev[r['ym']] += r['revenue']; pla_kg[r['ym']] += r['kg']

    petg_months = sorted(m for m in months_sorted if petg_kg.get(m, 0) > 0)
    pla_months  = sorted(m for m in months_sorted if pla_kg.get(m, 0) > 0)

    petg_price = [round(petg_rev[m]/petg_kg[m], 2) for m in petg_months]
    pla_price  = [round(pla_rev[m]/pla_kg[m], 2)  for m in pla_months]

    total_opt = sum(monthly_opt.values())
    total_ret = sum(monthly_ret.values())

    from datetime import datetime as _now_dt
    current_ym = _now_dt.utcnow().strftime('%Y-%m')
    closed_months = [m for m in months_sorted if m < current_ym]
    search_months = closed_months if closed_months else months_sorted
    best_ym  = max(search_months, key=lambda m: monthly_opt.get(m,0)+monthly_ret.get(m,0))
    best_tot = monthly_opt.get(best_ym,0) + monthly_ret.get(best_ym,0)
    best_o   = monthly_opt.get(best_ym,0)
    best_r   = monthly_ret.get(best_ym,0)
    UA_FULL  = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
                '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
    by, bm   = best_ym.split('-')
    best_label = f"{UA_FULL[bm]} {by}"

    donut_by_month = {}
    for m in months_sorted:
        donut_by_month[m] = [round(monthly_opt.get(m,0)), round(monthly_ret.get(m,0))]

    sales_opt1_kg = [round(monthly_opt1_kg.get(m, 0) / 1000, 3) for m in months_sorted]
    sales_opt2_kg = [round(monthly_opt2_kg.get(m, 0) / 1000, 3) for m in months_sorted]
    sales_ret_kg  = [round(monthly_ret_kg.get(m, 0)  / 1000, 3) for m in months_sorted]

    def _norm_sku(p):
        m = _rsk.search(r'(PETG|PLA)\s+(\d+[.,]?\d*)', str(p), _rsk.IGNORECASE)
        if not m: return None
        w = str(float(m.group(2).replace(',', '.'))).rstrip('0').rstrip('.')
        return f"{m.group(1).upper()} {w}кг"

    price_sum = {'PETG': 0.0, 'PLA': 0.0}
    price_cnt = {'PETG': 0,   'PLA': 0}
    for r in data_rows:
        if r['kg'] > 0 and r['revenue'] > 0:
            pl = 'PETG' if 'PETG' in r['plastic'].upper() else ('PLA' if 'PLA' in r['plastic'].upper() else None)
            if pl:
                price_sum[pl] += r['revenue'] / r['kg']
                price_cnt[pl] += 1
    avg_price = {pl: (price_sum[pl]/price_cnt[pl] if price_cnt[pl] else 330.0) for pl in price_sum}
    print(f"  Avg price PETG={avg_price['PETG']:.1f}, PLA={avg_price['PLA']:.1f} грн/кг")

    from collections import defaultdict as _dd2
    sku_opt = _dd2(lambda: [0.0] * MONTH_COUNT)
    sku_ret = _dd2(lambda: [0.0] * MONTH_COUNT)
    zero_kg_cnt = 0; zero_kg_rev = 0.0

    # 🆕 денні продажі по SKU/каналу: (date, sku, 'o'|'r') → [kg, kg_оцінено]
    sku_daily = _dd2(lambda: [0.0, 0.0])
    sku_unmatched = _dd2(lambda: {'o': 0.0, 'r': 0.0})   # 🆕 кг рядків без розпізнаного SKU (щоб суми сходились)
    for r in data_rows:
        sku = _norm_sku(r['product'])
        if not sku:
            if r['kg'] > 0:
                sku_unmatched[r['ym']]['o' if r['channel'] == 'Опт' else 'r'] += r['kg']
            continue
        try:
            mi = MONTH_ORDER.index(r['ym'])
        except ValueError:
            continue

        kg = r['kg']
        estimated = False
        if kg <= 0 and r['revenue'] > 0:
            pl = 'PETG' if sku.startswith('PETG') else 'PLA'
            kg = r['revenue'] / avg_price[pl]
            estimated = True
            zero_kg_cnt += 1
            zero_kg_rev += r['revenue']

        if kg <= 0: continue

        if r['channel'] == 'Опт':
            sku_opt[sku][mi] += kg
            ch = 'o'
        elif r['channel'] == 'Розница':
            sku_ret[sku][mi] += kg
            ch = 'r'
        else:
            continue
        if r.get('date'):
            rec = sku_daily[(r['date'], sku, ch)]
            rec[0] += kg
            if estimated:
                rec[1] += kg

    print(f"  Zero-kg rows fixed: {zero_kg_cnt}, revenue covered: {round(zero_kg_rev):,} грн")

    all_skus = sorted(
        set(list(sku_opt.keys()) + list(sku_ret.keys())),
        key=lambda s: (0 if s.startswith('PETG') else 1,
                       float(_rsk.search(r'(\d+\.?\d*)', s).group(1)) if _rsk.search(r'(\d+\.?\d*)', s) else 0)
    )
    print(f"  SKU sales keys: {all_skus}")

    for mk in ['2025-11','2026-04']:
        if mk in MONTH_ORDER:
            mi = MONTH_ORDER.index(mk)
            tot_o = sum(sku_opt[sk][mi] for sk in all_skus)
            tot_r = sum(sku_ret[sk][mi] for sk in all_skus)
            print(f"  {mk}: Опт={round(tot_o):,} кг, Роздр={round(tot_r):,} кг")

    sku_sales_opt = {sk: [round(v, 1) if v > 0 else None for v in sku_opt[sk]] for sk in all_skus}
    sku_sales_ret = {sk: [round(v, 1) if v > 0 else None for v in sku_ret[sk]] for sk in all_skus}

    result = {
        'sales_labels':      labels,
        'sales_months':      months_sorted,
        'sales_opt':         sales_opt,
        'sales_ret':         sales_ret,
        'sales_opt1_kg':     sales_opt1_kg,
        'sales_opt2_kg':     sales_opt2_kg,
        'sales_ret_kg':      sales_ret_kg,
        'top_labels':        [x[0] for x in top10],
        'top_data':          [round(x[1]) for x in top10],
        'petg_price_labels': mk_labels(petg_months),
        'petg_avg_price':    petg_price,
        'pla_price_labels':  mk_labels(pla_months),
        'pla_avg_price':     pla_price,
        'total_opt':         round(total_opt),
        'total_ret':         round(total_ret),
        'best_month_label':  best_label,
        'best_month_total':  round(best_tot/1e6, 1),
        'best_month_opt':    round(best_o/1e6, 1),
        'best_month_ret':    round(best_r/1e6, 1),
        'donut_by_month':    donut_by_month,
        'sku_sales_opt':     sku_sales_opt,
        'sku_sales_ret':     sku_sales_ret,
        'sku_list':          all_skus,
        # 🆕 [[YYYY-MM-DD, sku, 'o'|'r', kg, kg_оцінено_з_грн], ...]
        'sku_sales_daily':   [[k[0], k[1], k[2], round(v[0], 2), round(v[1], 2)]
                              for k, v in sorted(sku_daily.items())],
        'sku_unmatched_kg':  {ym: {k: round(x, 1) for k, x in v.items()} for ym, v in sorted(sku_unmatched.items())},
    }
    print(f"  Sales: {len(months_sorted)} months, opt={round(total_opt/1e6,1)}M, ret={round(total_ret/1e6,1)}M")
    return result


def parse_sales(rows):
    """
    Парсит продажи из листа _AllData_$ — выторг по каналам по месяцам,
    топ продуктов и средние цены PETG/PLA.

    ПРИМІТКА (07.2026): вкладка "Продажі" на дашборді тепер живиться з
    parse_sales_from_journal() (Журнал Відвантажень), а не звідси — _AllData_$
    відставав від бухгалтера і давав занижений дохід за останні місяці.
    Функція лишена як є (для довідки/можливого відкату), у main() більше
    не викликається для вкладки "Продажі".
    """
    from collections import defaultdict
    import re

    # Пропускаем строки-заголовки (первые 2)
    data_rows = []
    for row in rows[1:]:
        if len(row) < 10: continue
        date_raw = str(row[0]).strip()
        if not date_raw or date_raw in ('Дата', 'NaN', 'nan', ''): continue
        # Дата — підтримуємо всі формати включно з M/D/YYYY без нулів
        try:
            from datetime import datetime as dt
            d = None
            for fmt in ('%Y-%m-%d %H:%M:%S', '%Y-%m-%d', '%d.%m.%Y', '%m/%d/%Y'):
                try: d = dt.strptime(date_raw[:10], fmt); break
                except: pass
            if d is None:
                parts = date_raw.split('/')
                if len(parts) == 3:
                    p0, p1, p2 = int(parts[0]), int(parts[1]), int(parts[2])
                    if p2 > 1000: d = dt(p2, p0, p1)
                    else: d = dt(p2, p1, p0)
            if d is None: continue
            if d.year < 2020: continue  # відкидаємо 1899 та інші фіктивні дати
        except: continue
        channel = str(row[10]).strip() if len(row) > 10 else ''
        if channel not in ('Опт', 'Розница'): continue
        product = str(row[1]).strip()
        plastic  = str(row[9]).strip()
        try: revenue = float(str(row[5]).replace(',','.').replace(' ','').replace('\xa0','')) if row[5] else 0
        except: revenue = 0
        try: kg = float(str(row[4]).replace(',','.').replace(' ','').replace('\xa0','')) if row[4] else 0
        except: kg = 0
        if revenue <= 0 and kg <= 0: continue
        ym = d.strftime('%Y-%m')
        op_type = str(row[6]).strip() if len(row) > 6 else ''
        data_rows.append({'ym':ym, 'channel':channel, 'product':product, 'plastic':plastic, 'revenue':revenue, 'kg':kg, 'op_type':op_type})

    if not data_rows:
        print("  WARNING: no sales data parsed")
        return {}

    # Sort months
    months_sorted = sorted(set(r['ym'] for r in data_rows))

    # Monthly by channel — revenue and kg
    monthly_opt = defaultdict(float)
    monthly_ret = defaultdict(float)
    monthly_opt1_kg = defaultdict(float)  # Опт_СТРИМТЕХНО
    monthly_opt2_kg = defaultdict(float)  # Опт_EASY
    monthly_ret_kg  = defaultdict(float)  # Розниця

    # Маппінг типу операції → канал kg
    def get_kg_channel(op_type):
        t = str(op_type).strip()
        if 'СТРИМТЕХНО' in t or 'Стримтехно' in t: return 'opt1'
        if 'EASY' in t or 'Easy' in t:               return 'opt2'
        if 'Розниц' in t or 'розниц' in t:           return 'ret'
        if 'Роздріб' in t or 'роздріб' in t:         return 'ret'   # Журнал Відвантажень: op_type='Роздріб' (SRC1)
        return None

    for r in data_rows:
        if r['channel'] == 'Опт':     monthly_opt[r['ym']] += r['revenue']
        elif r['channel'] == 'Розница': monthly_ret[r['ym']] += r['revenue']
        ch = get_kg_channel(r.get('op_type', ''))
        if ch == 'opt1': monthly_opt1_kg[r['ym']] += r['kg']
        elif ch == 'opt2': monthly_opt2_kg[r['ym']] += r['kg']
        elif ch == 'ret':  monthly_ret_kg[r['ym']]  += r['kg']

    def mk_labels(months):
        UA_SHORT = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер','07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
        out = []
        for m in months:
            y, mo = m.split('-')
            out.append(f"{UA_SHORT[mo]} {y[2:]}")
        return out

    labels = mk_labels(months_sorted)
    sales_opt = [round(monthly_opt.get(m, 0)) for m in months_sorted]
    sales_ret = [round(monthly_ret.get(m, 0)) for m in months_sorted]

    # Top-10 products
    prod_rev = defaultdict(float)
    for r in data_rows: prod_rev[r['product']] += r['revenue']
    top10 = sorted(prod_rev.items(), key=lambda x: -x[1])[:10]

    # Avg price per kg per plastic per month
    petg_rev = defaultdict(float); petg_kg = defaultdict(float)
    pla_rev  = defaultdict(float); pla_kg  = defaultdict(float)
    for r in data_rows:
        if r['plastic'] == 'PETG' and r['kg'] > 0:
            petg_rev[r['ym']] += r['revenue']; petg_kg[r['ym']] += r['kg']
        elif r['plastic'] == 'PLA' and r['kg'] > 0:
            pla_rev[r['ym']] += r['revenue']; pla_kg[r['ym']] += r['kg']

    petg_months = sorted(m for m in months_sorted if petg_kg.get(m, 0) > 0)
    pla_months  = sorted(m for m in months_sorted if pla_kg.get(m, 0) > 0)

    petg_price = [round(petg_rev[m]/petg_kg[m], 2) for m in petg_months]
    pla_price  = [round(pla_rev[m]/pla_kg[m], 2)  for m in pla_months]

    total_opt = sum(monthly_opt.values())
    total_ret = sum(monthly_ret.values())

    # Best month — динамічно шукаємо максимум по сумі opt+ret
    # Виключаємо поточний місяць (неповний), якщо він останній
    from datetime import datetime as _now_dt
    current_ym = _now_dt.utcnow().strftime('%Y-%m')
    closed_months = [m for m in months_sorted if m < current_ym]
    search_months = closed_months if closed_months else months_sorted
    best_ym  = max(search_months, key=lambda m: monthly_opt.get(m,0)+monthly_ret.get(m,0))
    best_tot = monthly_opt.get(best_ym,0) + monthly_ret.get(best_ym,0)
    best_o   = monthly_opt.get(best_ym,0)
    best_r   = monthly_ret.get(best_ym,0)
    UA_FULL  = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
                '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
    by, bm   = best_ym.split('-')
    best_label = f"{UA_FULL[bm]} {by}"

    # Donut по місяцях: {ym: [opt, ret]} для JS перемикача
    donut_by_month = {}
    for m in months_sorted:
        donut_by_month[m] = [round(monthly_opt.get(m,0)), round(monthly_ret.get(m,0))]

    sales_opt1_kg = [round(monthly_opt1_kg.get(m, 0) / 1000, 3) for m in months_sorted]
    sales_opt2_kg = [round(monthly_opt2_kg.get(m, 0) / 1000, 3) for m in months_sorted]
    sales_ret_kg  = [round(monthly_ret_kg.get(m, 0)  / 1000, 3) for m in months_sorted]

    # ── SKU-продажі для вкладки Товар ──
    # Нормалізуємо назву: "PETG 2.5 кг (чорний)" → "PETG 2.5кг"
    import re as _rsk
    def _norm_sku(p):
        m = _rsk.search(r'(PETG|PLA)\s+(\d+[.,]?\d*)', str(p), _rsk.IGNORECASE)
        if not m: return None
        w = str(float(m.group(2).replace(',', '.'))).rstrip('0').rstrip('.')
        return f"{m.group(1).upper()} {w}кг"

    # Рахуємо середню ціну по пластику (для fallback де kg=0)
    price_sum = {'PETG': 0.0, 'PLA': 0.0}
    price_cnt = {'PETG': 0,   'PLA': 0}
    for r in data_rows:
        if r['kg'] > 0 and r['revenue'] > 0:
            pl = 'PETG' if 'PETG' in r['plastic'].upper() else ('PLA' if 'PLA' in r['plastic'].upper() else None)
            if pl:
                price_sum[pl] += r['revenue'] / r['kg']
                price_cnt[pl] += 1
    avg_price = {pl: (price_sum[pl]/price_cnt[pl] if price_cnt[pl] else 330.0) for pl in price_sum}
    print(f"  Avg price PETG={avg_price['PETG']:.1f}, PLA={avg_price['PLA']:.1f} грн/кг")

    from collections import defaultdict as _dd2
    sku_opt = _dd2(lambda: [0.0] * MONTH_COUNT)
    sku_ret = _dd2(lambda: [0.0] * MONTH_COUNT)
    # Діагностика
    zero_kg_cnt = 0; zero_kg_rev = 0.0

    for r in data_rows:
        sku = _norm_sku(r['product'])
        if not sku: continue
        try:
            mi = MONTH_ORDER.index(r['ym'])
        except ValueError:
            continue

        kg = r['kg']
        # Fallback: якщо kg=0 але є виручка — обчислюємо з ціни
        if kg <= 0 and r['revenue'] > 0:
            pl = 'PETG' if sku.startswith('PETG') else 'PLA'
            kg = r['revenue'] / avg_price[pl]
            zero_kg_cnt += 1
            zero_kg_rev += r['revenue']

        if kg <= 0: continue

        if r['channel'] == 'Опт':
            sku_opt[sku][mi] += kg
        elif r['channel'] == 'Розница':
            sku_ret[sku][mi] += kg

    print(f"  Zero-kg rows fixed: {zero_kg_cnt}, revenue covered: {round(zero_kg_rev):,} грн")

    all_skus = sorted(
        set(list(sku_opt.keys()) + list(sku_ret.keys())),
        key=lambda s: (0 if s.startswith('PETG') else 1,
                       float(_rsk.search(r'(\d+\.?\d*)', s).group(1)) if _rsk.search(r'(\d+\.?\d*)', s) else 0)
    )
    print(f"  SKU sales keys: {all_skus}")

    # Діагностика по місяцях
    for mk in ['2025-11','2026-04']:
        if mk in MONTH_ORDER:
            mi = MONTH_ORDER.index(mk)
            tot_o = sum(sku_opt[sk][mi] for sk in all_skus)
            tot_r = sum(sku_ret[sk][mi] for sk in all_skus)
            print(f"  {mk}: Опт={round(tot_o):,} кг, Роздр={round(tot_r):,} кг")

    sku_sales_opt = {sk: [round(v, 1) if v > 0 else None for v in sku_opt[sk]] for sk in all_skus}
    sku_sales_ret = {sk: [round(v, 1) if v > 0 else None for v in sku_ret[sk]] for sk in all_skus}
    # retail_data може бути переданий ззовні (з окремого Google Sheet)
    # merging відбувається в main() після виклику parse_sales + parse_retail

    result = {
        'sales_labels':      labels,
        'sales_months':      months_sorted,
        'sales_opt':         sales_opt,
        'sales_ret':         sales_ret,
        'sales_opt1_kg':     sales_opt1_kg,
        'sales_opt2_kg':     sales_opt2_kg,
        'sales_ret_kg':      sales_ret_kg,
        'top_labels':        [x[0] for x in top10],
        'top_data':          [round(x[1]) for x in top10],
        'petg_price_labels': mk_labels(petg_months),
        'petg_avg_price':    petg_price,
        'pla_price_labels':  mk_labels(pla_months),
        'pla_avg_price':     pla_price,
        'total_opt':         round(total_opt),
        'total_ret':         round(total_ret),
        'best_month_label':  best_label,
        'best_month_total':  round(best_tot/1e6, 1),
        'best_month_opt':    round(best_o/1e6, 1),
        'best_month_ret':    round(best_r/1e6, 1),
        'donut_by_month':    donut_by_month,
        'sku_sales_opt':     sku_sales_opt,
        'sku_sales_ret':     sku_sales_ret,
        'sku_list':          all_skus,
    }
    print(f"  Sales: {len(months_sorted)} months, opt={round(total_opt/1e6,1)}M, ret={round(total_ret/1e6,1)}M")
    return result


# ══════════════════════════════════════════════════════════════════
# 🆕 ПРОЄКТИ — файл проєктів (PROJECTS_SHEET_ID)
# ══════════════════════════════════════════════════════════════════
def _prj_date(v):
    """Дата з файлу проєктів → 'YYYY-MM-DD' або None.
    Файл у US-локалі: '11/1/2026' = 1 листопада (М/Д/Р). Крапка — Д.М.Р, ISO — як є."""
    s = str(v or '').strip()
    if not s or s.lower() in ('nan', 'none'):
        return None
    md = re.match(r'^Date\((\d{4}),\s*(\d{1,2}),\s*(\d{1,2})', s)
    try:
        if md:
            return datetime(int(md.group(1)), int(md.group(2)) + 1, int(md.group(3))).strftime('%Y-%m-%d')
        m = re.match(r'^(\d{4})-(\d{1,2})-(\d{1,2})', s)
        if m:
            return datetime(int(m.group(1)), int(m.group(2)), int(m.group(3))).strftime('%Y-%m-%d')
        m = re.match(r'^(\d{1,2})/(\d{1,2})/(\d{2,4})', s)
        if m:
            a, b, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
            if y < 100: y += 2000
            mon, day = (a, b) if a <= 12 else (b, a)
            return datetime(y, mon, day).strftime('%Y-%m-%d')
        m = re.match(r'^(\d{1,2})\.(\d{1,2})\.(\d{2,4})', s)
        if m:
            d, mon, y = int(m.group(1)), int(m.group(2)), int(m.group(3))
            if y < 100: y += 2000
            return datetime(y, mon, d).strftime('%Y-%m-%d')
    except ValueError:
        return None
    return None


def _prj_bool(v):
    return str(v or '').strip().upper() in ('TRUE', 'ИСТИНА', 'ІСТИНА', '1', 'ДА', 'ТАК', 'YES')


def _prj_find_header(rows, *needles):
    """Індекс першого рядка, у якому є ВСІ підрядки needles (без регістру)."""
    for i, row in enumerate(rows[:15]):
        low = [str(c or '').strip().lower() for c in row]
        if all(any(n in c for c in low) for n in needles):
            return i
    return None


def parse_projects(map_rows, task_rows=None, delta_rows=None, res_rows=None):
    """Повертає dict для вкладки "Проєкти":
      projects: [{id, name, client, status, prob, volume_t, start, prep_months, prep_start,
                  loc_type, loc_name, lines, capex, sales_link, notes, layers:[...],
                  fields:[[заголовок, значення], ...] (ВСІ колонки як є),
                  tasks:[...], deltas:[...], resources:{тип:[[місяць, значення],...]},
                  checks:[текст попередження, ...]}]
      general_notes: [рядки без ID внизу листа задач (РИЗИКИ тощо)]
    Нічого не вигадує: порожні клітинки лишаються порожніми."""
    out = {'projects': [], 'general_notes': [], 'layers_all': []}
    if not map_rows:
        return out
    hi = _prj_find_header(map_rows, 'id', 'назва')
    if hi is None:
        hi = 0
    hdr = [_mc9sl_norm(c) for c in map_rows[hi]]

    def col(*needles):
        for i, h in enumerate(hdr):
            hl = h.lower()
            if all(n in hl for n in needles):
                return i
        return None

    C = {
        'id': col('id'), 'name': col('назва'), 'client': col('клієнт'), 'status': col('статус'),
        'prob': col('ймовірн'), 'volume': col('обсяг'), 'start': col('дата старту'),
        'prep_months': col('тривалість'), 'prep_start': col('старт підготовки'),
        'loc_type': col('нова/існуюча'), 'loc_name': col('назва/номер'),
        'lines': col('к-сть ліній'), 'capex': col('capex'), 'sales_link': col('слон'),
        'notes': col('примітка'),
    }
    layer_cols = [(i, h) for i, h in enumerate(hdr) if re.match(r'^\d{2}_', h)]
    out['layers_all'] = [h for _, h in layer_cols]

    def cell(row, key):
        i = C.get(key)
        if i is None or i >= len(row):
            return ''
        return _mc9sl_norm(row[i])

    by_id = {}
    for row in map_rows[hi + 1:]:
        pid = cell(row, 'id')
        if not pid:
            continue
        fields = []
        for i, h in enumerate(hdr):
            if not h or any(i == li for li, _ in layer_cols):
                continue
            v = _mc9sl_norm(row[i]) if i < len(row) else ''
            fields.append([h, v])
        prj = {
            'id': pid,
            'name': cell(row, 'name'),
            'client': cell(row, 'client'),
            'status': cell(row, 'status'),
            'prob': _mc9sl_num(cell(row, 'prob')) if cell(row, 'prob') else None,
            'volume_t': _mc9sl_num(cell(row, 'volume')) if cell(row, 'volume') else None,
            'start': _prj_date(cell(row, 'start')),
            'prep_months': _mc9sl_num(cell(row, 'prep_months')) if cell(row, 'prep_months') else None,
            'prep_start': _prj_date(cell(row, 'prep_start')),
            'loc_type': cell(row, 'loc_type'),
            'loc_name': cell(row, 'loc_name'),
            'lines': _mc9sl_num(cell(row, 'lines')) if cell(row, 'lines') else None,
            'capex': _mc9sl_num(cell(row, 'capex')) if cell(row, 'capex') else None,
            'sales_link': cell(row, 'sales_link'),
            'notes': cell(row, 'notes'),
            'layers': [h for i, h in layer_cols if i < len(row) and _prj_bool(row[i])],
            'fields': fields,
            'tasks': [], 'deltas': [], 'resources': {}, 'checks': [],
        }
        out['projects'].append(prj)
        by_id[pid] = prj

    # ── Задачі ──
    if task_rows:
        th = _prj_find_header(task_rows, 'id задачі')
        if th is not None:
            thdr = [_mc9sl_norm(c).lower() for c in task_rows[th]]
            def tcol(*needles):
                for i, h in enumerate(thdr):
                    if all(n in h for n in needles):
                        return i
                return None
            T = {'tid': tcol('id задачі'), 'pid': tcol('id проекту'), 'name': tcol('назва'),
                 'layer': tcol('шар'), 'owner': tcol('виконавець'), 'start': tcol('дата початку'),
                 'end': tcol('дата закінчення'), 'days': tcol('тривалість'), 'status': tcol('статус'),
                 'pct': tcol('% готовності'), 'money': tcol('гроші'), 'people': tcol('люди'),
                 'equip': tcol('обладнання'), 'dep': tcol('залежність'), 'note': tcol('примітка')}
            def tc(row, k):
                i = T.get(k)
                return _mc9sl_norm(row[i]) if i is not None and i < len(row) else ''
            seen_tid = {}
            for row in task_rows[th + 1:]:
                pid, tid = tc(row, 'pid'), tc(row, 'tid')
                if not pid and not tid:
                    txt = ' · '.join(_mc9sl_norm(c) for c in row if _mc9sl_norm(c))
                    if txt:
                        out['general_notes'].append(txt)
                    continue
                prj = by_id.get(pid)
                if prj is None:
                    continue
                task = {
                    'id': tid, 'name': tc(row, 'name'), 'layer': tc(row, 'layer'),
                    'owner': tc(row, 'owner'), 'start': _prj_date(tc(row, 'start')),
                    'end': _prj_date(tc(row, 'end')), 'status': tc(row, 'status'),
                    'pct': _mc9sl_num(tc(row, 'pct')) if tc(row, 'pct') else None,
                    'money': _mc9sl_num(tc(row, 'money')) if tc(row, 'money') else 0.0,
                    'people_h': _mc9sl_num(tc(row, 'people')) if tc(row, 'people') else 0.0,
                    'equip_h': _mc9sl_num(tc(row, 'equip')) if tc(row, 'equip') else 0.0,
                    'dep': tc(row, 'dep'), 'note': tc(row, 'note'),
                }
                prj['tasks'].append(task)
                seen_tid[tid] = seen_tid.get(tid, 0) + 1
            for prj in out['projects']:
                dups = sorted({t['id'] for t in prj['tasks'] if seen_tid.get(t['id'], 0) > 1})
                if dups:
                    prj['checks'].append('Дубль ID задачі: ' + ', '.join(dups))
                empty = [t['id'] for t in prj['tasks'] if not t['name']]
                if empty:
                    prj['checks'].append('Задачі без назви: ' + ', '.join(empty))
                noowner = [t['id'] for t in prj['tasks'] if t['name'] and not t['owner']]
                if noowner:
                    prj['checks'].append('Задачі без виконавця: ' + ', '.join(noowner))
                bad_dates = [t['id'] for t in prj['tasks'] if t['start'] and t['end'] and t['end'] < t['start']]
                if bad_dates:
                    prj['checks'].append('Кінець раніше за початок: ' + ', '.join(bad_dates))

    # ── Дельти шарів ──
    if delta_rows:
        dh = _prj_find_header(delta_rows, 'id проекту', 'шар')
        if dh is not None:
            for row in delta_rows[dh + 1:]:
                r = [_mc9sl_norm(c) for c in row] + [''] * 8
                pid = r[0]
                prj = by_id.get(pid)
                if prj is None:
                    continue
                prj['deltas'].append({
                    'layer': r[1], 'what': r[2], 'from': _prj_date(r[3]), 'to': _prj_date(r[4]),
                    'value': _mc9sl_num(r[5]) if r[5] else None, 'unit': r[6],
                    'on': _prj_bool(r[7]) if r[7] else None,
                })
            for prj in out['projects']:
                capex_d = sum((d['value'] or 0) for d in prj['deltas']
                              if 'capex' in d['layer'].lower() and d['unit'].lower().startswith('грн'))
                if prj['capex'] and capex_d and abs(capex_d - prj['capex']) > 0.5:
                    prj['checks'].append(
                        f"CAPEX у Карті ({prj['capex']:,.0f} грн) ≠ сума CAPEX у Дельтах шарів ({capex_d:,.0f} грн)"
                        .replace(',', ' '))

    # ── Помісячне зведення ресурсів ──
    if res_rows:
        rh = None
        for i, row in enumerate(res_rows[:15]):
            if row and _mc9sl_norm(row[0]).lower() == 'проект':
                rh = i
                break
        if rh is not None:
            months = [_mc9sl_norm(c) for c in res_rows[rh][2:]]
            for row in res_rows[rh + 1:]:
                r = [_mc9sl_norm(c) for c in row]
                if not r or not r[0]:
                    continue
                prj = by_id.get(r[0])
                if prj is None or len(r) < 3:
                    continue
                vals = []
                for mi, m in enumerate(months):
                    if not m:
                        continue
                    v = _mc9sl_num(r[mi + 2]) if mi + 2 < len(r) and r[mi + 2] else 0.0
                    if v:
                        vals.append([m, v])
                if vals:
                    prj['resources'][r[1]] = vals

    print(f"  Проєкти: {len(out['projects'])} проєктів, "
          f"{sum(len(p['tasks']) for p in out['projects'])} задач, "
          f"{len(out['general_notes'])} загальних приміток")
    return out


# ── 🆕 2026-10-12 HR: лист «Плинність кадрів» ────────────────────────────────
def fetch_csv_gid(sheet_id, gid, retries=3, timeout=60):
    """CSV конкретного листа через export (точні значення, без вгадування типів gviz)."""
    url = f"https://docs.google.com/spreadsheets/d/{sheet_id}/export?format=csv&gid={gid}"
    print(f"Fetching gid={gid}")
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            r = requests.get(url, timeout=timeout)
            r.raise_for_status()
            r.encoding = 'utf-8'
            return list(csv.reader(io.StringIO(r.text)))
        except Exception as e:
            last_err = e
            print(f"  Attempt {attempt}/{retries} failed: {e}")
            if attempt < retries:
                import time; time.sleep(5 * attempt)
    raise last_err

_HR_UA_MONTHS = {'січень':1,'лютий':2,'березень':3,'квітень':4,'травень':5,'червень':6,
                 'липень':7,'серпень':8,'вересень':9,'жовтень':10,'листопад':11,'грудень':12,
                 'январь':1,'февраль':2,'март':3,'апрель':4,'май':5,'июнь':6,
                 'июль':7,'август':8,'сентябрь':9,'октябрь':10,'ноябрь':11,'декабрь':12}
_HR_UA_SHORT = ['','Січ','Лют','Бер','Кві','Тра','Чер','Лип','Сер','Вер','Жов','Лис','Гру']

def _hr_num(v):
    """Тільки «чисте» число в клітинці (коментарі ігноруємо)."""
    t = str(v or '').strip().replace('\xa0', '').replace(' ', '').replace(',', '.')
    if re.fullmatch(r'-?\d+(\.\d+)?', t):
        f = float(t)
        return int(f) if f == int(f) else f
    return None

def _hr_month(v):
    m = re.match(r'^\s*([А-Яа-яІіЇїЄєҐґ]+)\s+(\d{4})\s*$', str(v or ''))
    if not m: return None
    mo = _HR_UA_MONTHS.get(m.group(1).lower())
    return f"{m.group(2)}-{mo:02d}" if mo else None

def parse_hr_turnover(rows):
    """Лист «Плинність кадрів»: на кожен місяць 2 колонки (ліва — коментар/«на початок»,
    права — число/«на кінець»). Рядки: чисельність (під «Факт на початок/кінець»),
    «Кількість звільнених», «Кількість прийнятих».
    Повертає лише числа — коментарі з ПІБ і причинами НЕ публікуються (сторінка публічна)."""
    rows = rows or []
    head = ' '.join(str(c) for r in rows[:3] for c in r).lower()
    if '<html' in head or '<!doctype' in head:
        raise ValueError('отримано HTML замість CSV — файл не відкритий за посиланням')
    # 1) рядок з назвами місяців
    hdr_i, mcols = None, []
    for i, r in enumerate(rows[:10]):
        cols = [(c, _hr_month(v)) for c, v in enumerate(r)]
        cols = [(c, ym) for c, ym in cols if ym]
        if len(cols) >= 2:
            hdr_i, mcols = i, cols
            break
    if hdr_i is None:
        raise ValueError('не знайдено рядок з місяцями («Березень 2026» …)')
    def col0(r): return str(r[0] if r else '').strip().lower()
    def row_has(r, word): return any(word in str(v).lower() for v in r)
    # 2) рядок чисельності: перший після «Факт на початок», де є числа в колонках місяців
    hc_i = None
    fact_i = next((i for i, r in enumerate(rows) if i > hdr_i and row_has(r, 'на початок')), hdr_i)
    for i in range(fact_i + 1, min(fact_i + 4, len(rows))):
        r = rows[i]
        if any(_hr_num(r[c]) is not None for c, _ in mcols if c < len(r)):
            hc_i = i; break
    fired_i = next((i for i, r in enumerate(rows) if 'звільн' in col0(r)), None)
    hired_i = next((i for i, r in enumerate(rows) if 'прийнят' in col0(r) or 'найм' in col0(r)), None)
    if hc_i is None:
        raise ValueError('не знайдено рядок чисельності (під «Факт на початок/кінець періоду»)')

    def cell(ri, c):
        if ri is None or ri >= len(rows) or c >= len(rows[ri]): return None
        return rows[ri][c]
    def pair_val(ri, c):
        # число — у правій колонці пари; якщо там порожньо, а в лівій «чисте» число — беремо його
        v = _hr_num(cell(ri, c + 1))
        return v if v is not None else _hr_num(cell(ri, c))

    out = []
    for c, ym in mcols:
        start = _hr_num(cell(hc_i, c))
        end = _hr_num(cell(hc_i, c + 1))
        hired = pair_val(hired_i, c)
        fired = pair_val(fired_i, c)
        if all(v is None for v in (start, end, hired, fired)):
            continue
        y, m = ym.split('-')
        out.append({'ym': ym, 'label': f"{_HR_UA_SHORT[int(m)]} {y[2:]}",
                    'start': start, 'end': end, 'hired': hired, 'fired': fired,
                    'partial': end is None})
    out.sort(key=lambda x: x['ym'])
    print(f"  HR: {len(out)} міс. ({', '.join(x['ym'] for x in out)})")
    return out


COST_1C_FILE = "cost_1c.json"

def apply_cost_1c(data, markers_only=False):
    """🆕 2026-11-27: собівартість 1 кг з калькуляції 1С (cost_1c.json) поверх P&L 2026.
    null у файлі = прибрати значення місяця (не перераховано). Повертає список приміток.
    🆕 2026-12-04: markers_only=True (є база калькулятора) — 1С НЕ підміняє місяці, а йде окремими точками
    data['cost_1c_petg'/'cost_1c_pla'] для звірки (інша методика: без ЗП, з ЗВВ і амортизацією)."""
    notes = []
    try:
        with open(COST_1C_FILE, 'r', encoding='utf-8') as fh:
            months = (json.load(fh) or {}).get('months') or {}
    except FileNotFoundError:
        return notes
    except Exception as e:
        print(f"  WARNING {COST_1C_FILE}: {e}")
        return notes
    for ym in sorted(months):
        if ym not in MONTH_ORDER:
            continue
        i = MONTH_ORDER.index(ym); m = months[ym] or {}
        for key, arr in ((('petg', 'cost_1c_petg'), ('pla', 'cost_1c_pla')) if markers_only else
                         (('petg', 'cost_petg_kg'), ('pla', 'cost_pla_kg'))):
            if key in m:
                if not data.get(arr): data[arr] = [None] * MONTH_COUNT
                v = m[key]
                data[arr][i] = round(float(v), 2) if v is not None else None
        if m.get('note'):
            notes.append(str(m['note']))
    _kp, _kl = ('cost_1c_petg', 'cost_1c_pla') if markers_only else ('cost_petg_kg', 'cost_pla_kg')
    print(f"  Собівартість 1С{' (точки для звірки)' if markers_only else ''}: {sorted(months)} → PETG {data.get(_kp)} · PLA {data.get(_kl)}")
    return notes


COST_BASE_SHEET = "_Cost_Base"
# Ключі колонок _Cost_Base (у тому ж порядку, що пише ПнЛ-скрипт: COST_BASE_COLS) — заголовок → ключ.
COST_BASE_COLS = [
    ('idx', '№ міс.'), ('month', 'Місяць'), ('vat', 'ПДВ'), ('status', 'Статус міс.'),
    ('kgP', 'PETG вироблено, кг'), ('kgL', 'PLA вироблено, кг'),
    ('nfP', 'НФ PETG, кг'), ('nfL', 'НФ PLA, кг'), ('wP', 'Брак PETG, кг'), ('wL', 'Брак PLA, кг'),
    ('pGranP', 'Гранула PETG, грн/кг'), ('pGranL', 'Гранула PLA, грн/кг'), ('pDye', 'Барвник, грн/кг'),
    ('pSpool', 'Котушка, грн/шт'), ('pBox', 'Коробка, грн/шт'), ('pBag', 'Пакет, грн/шт'),
    ('pGel', 'Силікагель, грн/шт'), ('pLabel', 'Наліпка, грн/шт'),
    ('normGranP', 'Норма гранули PETG, кг/кг'), ('normDyeP', 'Норма барвника PETG, кг/кг'),
    ('normGranL', 'Норма гранули PLA, кг/кг'), ('normDyeL', 'Норма барвника PLA, кг/кг'),
    ('zpVyr', 'ЗП+податки виробництво (ТОВ+ФОП), грн'), ('elektro', 'Електроенергія, грн'),
    ('komun', 'Комунальні\\Охорона, грн'), ('orenda', 'Оренда приміщення+обладнання, грн'),
    ('zvv', 'Загальновиробничі (ЗВВ), грн'), ('amort', 'Амортизація ТОВ (1С) + кап. витрати ФОП, грн'),
    ('adm', 'Адмін/управлінські: ЗП адмін, адмін. витрати, РКО, інші, грн'),
    ('zbut', 'Збут: ЗП маркетинг, маркетинг, логістика ГП, грн'), ('logSyr', 'Логістика сировини, грн'),
]


def _cb_num(v):
    """Число з _Cost_Base. ПнЛ-скрипт пише суми цілими без розділювачів ('0'), а ціни/норми — рівно
    4 знаки ('0.0000'), тож кома тут — лише десяткова (uk-локаль) або тисячі разом із крапкою."""
    s = str(v if v is not None else '').strip().replace('\xa0', '').replace(' ', '')
    if not s:
        return 0.0
    if ',' in s and '.' in s:
        s = s.replace(',', '')
    else:
        s = s.replace(',', '.')
    try:
        return float(s)
    except ValueError:
        return 0.0


def load_cost_base():
    """🆕 2026-12-04: база «Калькулятора собівартості» з файлу P&L (прихований лист _Cost_Base, оновлює
    ПнЛ-скрипт щоночі): по рядку на місяць × ПДВ, абсолютні суми й кг. Повертає список dict або []."""
    pnl_id = os.environ.get('PNL_SHEET_ID', '1kIwx30hqxuT7HDq0fq7shxyxvwv2zO3V2aP_ey0NtFw')
    try:
        rows = fetch_csv(pnl_id, COST_BASE_SHEET)
    except Exception as e:
        print(f"  WARNING {COST_BASE_SHEET}: {e}")
        return []
    if not rows or len(rows) < 2:
        print(f"  {COST_BASE_SHEET}: порожньо (ПнЛ-скрипт ще не створив базу?)")
        return []
    hdr = [str(h).strip() for h in rows[0]]
    by_label = {lab: key for key, lab in COST_BASE_COLS}
    colkey = [by_label.get(h) for h in hdr]
    if sum(1 for k in colkey if k) < len(COST_BASE_COLS) - 2:
        if len(hdr) >= len(COST_BASE_COLS):           # заголовки змінились — пробуємо за позицією
            colkey = [k for k, _ in COST_BASE_COLS] + [None] * (len(hdr) - len(COST_BASE_COLS))
            print(f"  ⚠ {COST_BASE_SHEET}: заголовки не впізнано — читаю за позицією")
        else:
            print(f"  WARNING {COST_BASE_SHEET}: невідомий формат ({len(hdr)} колонок)")
            return []
    text_keys = {'month', 'vat', 'status'}
    out = []
    for r in rows[1:]:
        rec = {}
        for ci, k in enumerate(colkey):
            if not k:
                continue
            v = r[ci] if ci < len(r) else ''
            rec[k] = str(v).strip() if k in text_keys else _cb_num(v)
        if not rec.get('idx') or rec.get('vat') not in ('з ПДВ', 'без ПДВ'):
            continue
        rec['idx'] = int(rec['idx'])
        out.append(rec)
    out.sort(key=lambda x: (x['vat'], x['idx']))
    print(f"  {COST_BASE_SHEET}: {len(out)} рядків ({sorted({r['idx'] for r in out})})")
    return out


COST_PACK = (('pSpool', 1.0), ('pBox', 1 / 3), ('pBag', 1.0), ('pGel', 1.0), ('pLabel', 1.0))


def cost_kg_from_base(base, idx, plastic, full=True, vat='без ПДВ', spool_kg=3.0):
    """Собівартість 1 кг за місяць idx: full=True — повна (усі статті), False — лише матеріали
    (гранула + барвник + упаковка на котушку 3 кг, як «ЦІНА ВИРОБЛЕНО» у P&L). None — якщо пластик не вироблявся."""
    rows = [r for r in base if r.get('vat') == vat and int(r.get('idx') or 0) == idx]
    if not rows:
        return None
    S = lambda k: sum(float(r.get(k) or 0) for r in rows)
    def avg(k):
        v = [float(r.get(k) or 0) for r in rows if float(r.get(k) or 0) > 0]
        return sum(v) / len(v) if v else 0.0
    is_p = plastic == 'PETG'
    kgk = 'kgP' if is_p else 'kgL'
    kpl, ktot = S(kgk), S('kgP') + S('kgL')
    if kpl <= 0:
        return None
    price = sum(float(r.get('pGranP' if is_p else 'pGranL') or 0) * float(r.get(kgk) or 0) for r in rows) / kpl
    gran = avg('normGranP' if is_p else 'normGranL') * price
    dye = avg('normDyeP' if is_p else 'normDyeL') * avg('pDye')
    pack = sum(q * avg(k) for k, q in COST_PACK) / spool_kg
    if not full:
        return round(gran + dye + pack, 2)
    losses = (S('wP' if is_p else 'wL') + S('nfP' if is_p else 'nfL')) / kpl * (gran + dye)
    over = sum(S(k) for k in ('logSyr', 'zpVyr', 'elektro', 'komun', 'orenda', 'zvv', 'amort', 'adm', 'zbut')) / ktot
    return round(gran + dye + pack + losses + over, 2)


def apply_cost_from_base(data):
    """🆕 2026-12-04: «Собівартість 1 кг» з бази калькулятора замість «ЦІНИ ВИРОБЛЕНО» P&L (лише матеріали) з підміною 1С.
    cost_petg_kg / cost_pla_kg (KPI «Огляду», finance.json) — ПОВНА собівартість, лише ЗАКРИТІ місяці (status done);
    cost_chart — для графіка на «Фінансах»: повна (і незакриті місяці — блідо), матеріали, точки 1С."""
    base = data.get('cost_base') or []
    if not base:
        return False
    st = {int(r['idx']): r.get('status') for r in base if r.get('vat') == 'без ПДВ'}
    ch = {k: [None] * MONTH_COUNT for k in ('full_petg', 'full_pla', 'mat_petg', 'mat_pla')}
    ch['partial'] = [False] * MONTH_COUNT
    data['cost_petg_kg'] = [None] * MONTH_COUNT
    data['cost_pla_kg'] = [None] * MONTH_COUNT
    for i, ym in enumerate(MONTH_ORDER):
        if not ym.startswith('2026-'):
            continue
        idx = int(ym[5:7])
        if idx not in st:
            continue
        ch['partial'][i] = st[idx] != 'done'
        for pl, key in (('PETG', 'petg'), ('PLA', 'pla')):
            f = cost_kg_from_base(base, idx, pl, True)
            ch['full_' + key][i] = f
            ch['mat_' + key][i] = cost_kg_from_base(base, idx, pl, False)
            if st[idx] == 'done':
                data['cost_%s_kg' % key][i] = f
    data['cost_chart'] = ch
    print(f"  Собівартість з бази калькулятора (повна, закриті міс.): PETG {data['cost_petg_kg']} · PLA {data['cost_pla_kg']}")
    return True


def pnl_label_row(rows, prefixes, exact=False):
    """🆕 2026-12-04: рядок P&L за НАЗВОЮ (колонка B; якщо порожня — A), а не за будь-якою клітинкою:
    get_row() ловив примітки («не впливає на Чистий прибуток» у рядку ПДВ_Easy → «прибуток» = ПДВ_Easy)."""
    for row in rows:
        if not row:
            continue
        lab = str(row[1] if len(row) > 1 and str(row[1]).strip() else row[0]).strip().lower()
        lab = re.sub(r'\s+', ' ', lab)
        for p in prefixes:
            if (lab == p) if exact else lab.startswith(p):
                return row
    return None


def build_recon(pnl, jr):
    """Рядки звірки по місяцях 2026: журнал (Клієнт 1, Роздріб, Клієнт 2) ↔ P&L (ТОВ, ФОП, Easy, Доходи).
    Пари: Клієнт 2↔Юрособа 3, Клієнт 1+Роздріб↔ТОВ+ФОП, Разом↔Доходи. Δ% = (журнал − P&L) / P&L."""
    from datetime import datetime as _d
    cur = _d.utcnow().strftime('%Y-%m')
    rows = []
    for ym in [m for m in MONTH_ORDER if m.startswith('2026-') and m <= cur]:
        p = pnl.get(ym) or {}; j = jr.get(ym) or {}
        if not p and not j: continue
        n = lambda v: round(v) if v is not None else None
        if not j:   # місяця немає в журналі — не рахуємо −100%, показуємо «—»
            rows.append({'ym': ym, 'partial': ym == cur, 'j_strim': None, 'j_ret': None, 'j_izi': None, 'j_total': None,
                         'p_tov': p.get('tov'), 'p_fop': p.get('fop'), 'p_easy': p.get('easy'), 'p_total': p.get('total'),
                         'd_easy': None, 'd_tovfop': None, 'd_total': None})
            continue
        js, jrt, ji = j.get('strim', 0), j.get('ret', 0), j.get('izi', 0)
        pt, pf, pe = p.get('tov'), p.get('fop'), p.get('easy')
        ptot = p.get('total')
        if ptot is None and any(v is not None for v in (pt, pf, pe)):
            ptot = (pt or 0) + (pf or 0) + (pe or 0)
        def pct(a, b):
            return round((a - b) / b * 100, 1) if b else None
        tf = (pt or 0) + (pf or 0) if (pt is not None or pf is not None) else None
        rows.append({'ym': ym, 'partial': ym == cur,
                     'j_strim': n(js), 'j_ret': n(jrt), 'j_izi': n(ji), 'j_total': n(js + jrt + ji),
                     'p_tov': n(pt), 'p_fop': n(pf), 'p_easy': n(pe), 'p_total': n(ptot),
                     'd_easy': pct(ji, pe), 'd_tovfop': pct(js + jrt, tf), 'd_total': pct(js + jrt + ji, ptot)})
    print(f"  Звірка журнал↔P&L: {len(rows)} міс.; >2%: "
          f"{[r['ym'] for r in rows if any(abs(r[k] or 0) > 2 for k in ('d_easy','d_tovfop','d_total'))]}")
    return rows


# 🆕 2026-11-27: знеособлення назв клієнтів на публічній сторінці (Pages публічний).
# Застосовується до ВСЬОГО згенерованого HTML (дані проєктів, продажів тощо).
_CLIENT_MASKS = [
    (r'(?:ТОВ\s*)?[«"]?\s*Стр[иі]м[\s\-]*Техно\s*[»"]?', 'Клієнт 1'),
    (r'(?<![А-Яа-яІіЇїЄєҐґA-Za-z])Стр[иі]м(?:техно|ові|ом|у|а|і|е)?(?![А-Яа-яІіЇїЄєҐґ])', 'Клієнт 1'),
    (r'(?<![А-Яа-яІіЇїЄєҐґA-Za-z])СТР[ИІ]М(?:ТЕХНО)?(?![А-ЯІЇЄҐ])', 'КЛІЄНТ 1'),
    (r'(?<![А-Яа-яІіЇїЄєҐґA-Za-z])Изи(?![А-Яа-яІіЇїЄєҐґ])', 'Клієнт 2'),
]

def mask_client_names(html):
    import re as _rm
    n = 0
    for pat, rep in _CLIENT_MASKS:
        html, k = _rm.subn(pat, rep, html)
        n += k
    if n: print(f"  Знеособлено назв клієнтів: {n}")
    return html


def load_resources():
    """resources.json → {'groups': [{'name','icon','links':[{'title','url','desc'}]}]}.
    Якщо файлу немає або він битий — порожній список (вкладка покаже підказку)."""
    try:
        with open(RESOURCES_FILE, 'r', encoding='utf-8') as fh:
            data = json.load(fh)
        groups = data.get('groups', []) if isinstance(data, dict) else []
        clean = []
        for g in groups:
            links = [l for l in (g.get('links') or [])
                     if isinstance(l, dict) and str(l.get('url', '')).startswith(('http://', 'https://'))]
            clean.append({'name': str(g.get('name', 'Інше')), 'icon': str(g.get('icon', '')),
                          'desc': str(g.get('desc', '')), 'links': links,
                          'modes': g.get('modes'),
                          'name_by_mode': g.get('name_by_mode') or {},
                          'desc_by_mode': g.get('desc_by_mode') or {},
                          'icon_by_mode': g.get('icon_by_mode') or {}})
        print(f"  Ресурси: {len(clean)} груп, {sum(len(g['links']) for g in clean)} посилань")
        return {'groups': clean, 'updated': str(data.get('updated', '')) if isinstance(data, dict) else ''}
    except Exception as e:
        print(f"  WARNING resources.json: {e}")
        return {'groups': [], 'updated': ''}


def resources_for_mode(res, mode):
    """🆕 Фільтр ресурсів під версію дашборда ('top' / 'mid').
    "modes": ["top"] у групі або посиланні = показувати лише в цих версіях; без поля — у всіх.
    Фільтрується ще під час генерації, тож прибрані посилання не потрапляють навіть у код middle.html.
    Група, яка стала порожньою ЧЕРЕЗ фільтр, прибирається; група, порожня від початку
    (заготовка, напр. «Маркетинг»), лишається компактною заглушкою."""
    def visible(obj):
        m = obj.get('modes')
        return not m or mode in m
    out = []
    for g in (res or {}).get('groups', []):
        if not visible(g):
            continue
        links = [{k: v for k, v in l.items() if k != 'modes'} for l in g.get('links', []) if visible(l)]
        if g.get('links') and not links:
            continue
        out.append({'name': (g.get('name_by_mode') or {}).get(mode) or g['name'],
                    'icon': (g.get('icon_by_mode') or {}).get(mode) or g.get('icon', ''),
                    'desc': (g.get('desc_by_mode') or {}).get(mode) or g.get('desc', ''),
                    'links': links})
    return {'groups': out, 'updated': (res or {}).get('updated', '')}


def jv(v):
    if v is None: return 'null'
    if isinstance(v, bool): return 'true' if v else 'false'
    if isinstance(v, list): return '['+','.join(jv(x) for x in v)+']'
    if isinstance(v, dict):
        inner = ','.join('"'+str(k)+'"'+':'+jv(val) for k, val in v.items())
        return '{' + inner + '}'
    if isinstance(v, str): return '"'+v.replace('\\', '\\\\').replace('"', '\\"')+'"'
    return str(v)






def generate_quality_table_rows(data):
    """
    Генерує рядки зведеної таблиці якості для всіх місяців з даними.
    Повертає HTML рядки для <tbody>.
    """
    from datetime import datetime as _dt
    UA_FULL = {
        '2025-11':'Листопад 2025','2025-12':'Грудень 2025',
        '2026-01':'Січень 2026','2026-02':'Лютий 2026','2026-03':'Березень 2026',
        '2026-04':'Квітень 2026','2026-05':'Травень 2026','2026-06':'Червень 2026',
        '2026-07':'Липень 2026','2026-08':'Серпень 2026','2026-09':'Вересень 2026',
        '2026-10':'Жовтень 2026','2026-11':'Листопад 2026','2026-12':'Грудень 2026',
    }
    cur_ym = _dt.utcnow().strftime('%Y-%m')
    rows_html = ''

    for i, ym in enumerate(MONTH_ORDER):
        petg_nf   = data['petg_nf'][i]
        petg_w    = data['petg_waste'][i]
        pla_nf    = data['pla_nf'][i]
        pla_w     = data['pla_waste'][i]
        total_nf  = data['nf_pct'][i]
        total_w   = data['waste_pct'][i]

        # Пропускаємо місяці без жодних даних
        if all(v is None for v in [petg_nf, petg_w, pla_nf, pla_w, total_nf, total_w]):
            continue

        label = UA_FULL.get(ym, ym)
        is_current = ym == cur_ym
        is_closed  = ym < cur_ym

        # Зірочка для поточного місяця
        if is_current:
            label += '*'

        def cell(v, warn_thr=10.0, good_thr=5.0):
            if v is None: return '<td>—</td>'
            color = 'var(--bad)' if v > warn_thr else ('var(--warn)' if v > good_thr else 'var(--good)')
            return f'<td style="color:{color}">{v:.2f}%</td>'

        # Статус
        if not is_closed:
            badge = '<span class="badge badge-yellow">МІСЯЦЬ НЕ ЗАКРИТ</span>'
        elif total_nf is not None and total_nf > 10:
            badge = '<span class="badge badge-red">КРИТИЧНО!</span>'
        elif any(v is None for v in [petg_nf, petg_w, pla_nf, pla_w]):
            badge = '<span class="badge badge-yellow">ДАНІ НЕПОВНІ</span>'
        elif total_nf is not None and total_nf < 4 and (total_w or 0) < 3:
            badge = '<span class="badge badge-green">ДОБРЕ</span>'
        else:
            badge = '<span class="badge badge-green">НОРМА</span>'

        petg_nf_cell  = cell(petg_nf,  warn_thr=10.0, good_thr=5.0)
        petg_w_cell   = cell(petg_w,   warn_thr=5.0,  good_thr=2.0)
        pla_nf_cell   = cell(pla_nf,   warn_thr=10.0, good_thr=5.0)
        pla_w_cell    = cell(pla_w,    warn_thr=5.0,  good_thr=2.0)
        tot_nf_cell   = cell(total_nf, warn_thr=10.0, good_thr=5.0)
        tot_w_cell    = cell(total_w,  warn_thr=5.0,  good_thr=2.0)

        rows_html += f'<tr><td>{label}</td>{petg_nf_cell}{petg_w_cell}{pla_nf_cell}{pla_w_cell}{tot_nf_cell}{tot_w_cell}<td>{badge}</td></tr>\n'

    return rows_html or '<tr><td colspan="8" style="text-align:center;color:var(--muted)">Немає даних</td></tr>'

def generate(data, calc, calc_ext, sales=None, okr=None, hm_labels=None, hm_data=None, line_norms=None, mode="top", config=None, data_errors=None):
    if line_norms is None: line_norms = {}
    if config is None: config = DEFAULT_CONFIG
    tabs_cfg = config.get('tabs', DEFAULT_CONFIG['tabs'])
    active_tabs = [k for k, v in tabs_cfg.items() if v.get(mode, False)]
    _mode_str          = json.dumps(mode)
    _middle_config_str = json.dumps(tabs_cfg, ensure_ascii=False)
    _active_tabs_str   = json.dumps(active_tabs, ensure_ascii=False)
    _data_errors_str   = json.dumps(data_errors or {}, ensure_ascii=False)

    with open('template.html', 'r', encoding='utf-8') as f:
        html = f.read()
    # KPI — останній закритий місяць
    from datetime import datetime as _dt_kpi
    _cur_ym = _dt_kpi.utcnow().strftime('%Y-%m')
    _closed = [(i,m) for i,m in enumerate(MONTH_ORDER) if m < _cur_ym and data['total_prod'][i] is not None]
    if _closed:
        _ki, _km = _closed[-1]
        _prev = _closed[-2] if len(_closed)>1 else None
        _UA = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
               '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
        _by, _bm = _km.split('-')
        _kpi_label = f"{_UA[_bm]} '{_by[2:]}"
        _tot = data['total_prod'][_ki] or 0
        _petg = data['petg_prod'][_ki] or 0
        _pla = data['pla_prod'][_ki] or 0
        def _fmt(v): return f"{round(v):,}".replace(',', ' ')
        if _prev:
            _pi, _pm = _prev
            _prev_tot = data['total_prod'][_pi] or 0
            _prev_petg = data['petg_prod'][_pi] or 0
            _UA2 = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
                    '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
            _py, _pm2 = _pm.split('-')
            _prev_label = f"{_UA2[_pm2]} '{_py[2:]}"
            if _prev_tot > 0:
                _pct = round((_tot - _prev_tot) / _prev_tot * 100, 1)
                _arrow = '▲' if _pct >= 0 else '▼'
                _cls = 'delta-up' if _pct >= 0 else 'delta-down'
                _delta_tot = f"{_arrow} {'+' if _pct>=0 else ''}{_pct}% vs {_prev_label} ({_fmt(_prev_tot)} кг)"
                _pct_p = round((_petg - _prev_petg) / _prev_petg * 100, 1) if _prev_petg > 0 else 0
                _arr_p = '▲' if _pct_p >= 0 else '▼'
                _cls_p = 'delta-up' if _pct_p >= 0 else 'delta-down'
                _delta_petg = f"{_arr_p} {'+' if _pct_p>=0 else ''}{_pct_p}% vs {_prev_label}"
            else:
                _delta_tot = '—'; _cls = 'delta-up'; _delta_petg = '—'; _cls_p = 'delta-up'
        else:
            _delta_tot = '—'; _cls = 'delta-up'; _delta_petg = '—'; _cls_p = 'delta-up'
    else:
        _kpi_label = '—'; _fmt = lambda v: '—'
        _tot=_petg=_pla=0; _delta_tot='—'; _cls='delta-up'; _delta_petg='—'; _cls_p='delta-up'
        _fmt = lambda v: str(round(v))

    subs = {
        '{{UPDATED}}':         data['updated'],
        '{{QUALITY_TABLE_ROWS}}': generate_quality_table_rows(data),
        '{{KPI_MONTH_LABEL}}':  _kpi_label,
        '{{KPI_TOTAL_KG}}':      _fmt(_tot),
        '{{KPI_PETG_KG}}':       _fmt(_petg),
        '{{KPI_PLA_KG}}':        _fmt(_pla),
        '{{KPI_TOTAL_DELTA}}':   _delta_tot,
        '{{KPI_TOTAL_DELTA_CLASS}}': _cls,
        '{{KPI_PETG_DELTA}}':    _delta_petg,
        '{{KPI_PETG_DELTA_CLASS}}':  _cls_p,
        '{{PETG_PROD}}':       jv(data['petg_prod']),
        '{{PLA_PROD}}':        jv(data['pla_prod']),
        '{{TOTAL_PROD}}':      jv(data['total_prod']),
        '{{NF_PCT}}':          jv(data['nf_pct']),
        '{{PETG_NF}}':         jv(data['petg_nf']),
        '{{PLA_NF}}':          jv(data['pla_nf']),
        '{{PETG_NF_KG}}':      jv(data.get('petg_nf_kg', [None]*MONTH_COUNT)),
        '{{PLA_NF_KG}}':       jv(data.get('pla_nf_kg',  [None]*MONTH_COUNT)),
        '{{PETG_PACKED}}':     jv(data.get('petg_packed', [None]*MONTH_COUNT)),
        '{{PLA_PACKED}}':      jv(data.get('pla_packed',  [None]*MONTH_COUNT)),
        '{{PETG_WASTE}}':      jv(data['petg_waste']),
        '{{PLA_WASTE}}':       jv(data['pla_waste']),
        '{{PETG_WASTE_KG}}':   jv(data.get('petg_waste_kg', [None]*MONTH_COUNT)),
        '{{PLA_WASTE_KG}}':    jv(data.get('pla_waste_kg',  [None]*MONTH_COUNT)),
        '{{PETG_PCS}}':        jv(data.get('petg_pcs',      [None]*MONTH_COUNT)),
        '{{PLA_PCS}}':         jv(data.get('pla_pcs',       [None]*MONTH_COUNT)),
        '/*INCOME*/[null,null,null,null,null,null,null,null,null,null,null,null,null,null]': jv(data['income']),
        '/*EXPENSES*/[null,null,null,null,null,null,null,null,null,null,null,null,null,null]': jv(data['expenses']),
        '{{PROFIT}}':          jv(data['profit']),
        '{{COST_PETG_KG}}':    jv(data['cost_petg_kg']),
        '{{COST_PLA_KG}}':     jv(data['cost_pla_kg']),
        '{{CAL_LABELS}}':      jv(data.get('cal_labels', [])),
        '{{CAL_YM}}':          jv(data.get('cal_ym', [])),
        '{{CAL_BAL_START}}':   jv(data.get('cal_bal_start', [])),
        '{{CAL_BAL_END}}':     jv(data.get('cal_bal_end', [])),
        '{{CAL_INCOME}}':      jv(data.get('cal_income', [])),
        '{{CAL_OUT}}':         jv(data.get('cal_out', [])),
        '{{CALC_PETG_PRICE}}': str(calc['petg_price']),
        '{{CALC_PLA_PRICE}}':  str(calc['pla_price']),
        '{{CALC_WASTE_PCT}}':  str(calc['waste_pct']),
        '{{CALC_EX_GRANULE}}': str(calc_ext['granule']),
        '{{HM_LABELS}}':       jv(hm_labels or []),
        '{{HM_NORMS}}':        jv(line_norms or {}),
        '{{HM_DATA}}':         jv(hm_data or {}),
        '{{MC_DATA}}':         jv({'weeks': data.get('mc_weeks', []), 'anchor': data.get('mc_anchor', 0), 'retailPrice': 415}),
    }
    if sales:
        # FC_FACT: {місяць_номер: тонни} для прогнозу — ВИРОБНИЦТВО з журналів
        # Пріоритет: data['total_prod'] (кг з журналів) → більш точний показник ніж продажі
        # Fallback: сума продажів (opt1+opt2+ret) якщо журнальних даних немає
        fc_fact = {}
        fc_last_m = 0
        total_prod = data.get('total_prod', [])  # кг, індекси = MONTH_ORDER
        opt1 = sales.get('sales_opt1_kg', [])
        opt2 = sales.get('sales_opt2_kg', [])
        ret  = sales.get('sales_ret_kg',  [])
        from datetime import datetime as _now
        # Беремо тільки ЗАКІНЧЕНІ місяці — поточний місяць виключаємо
        _current_ym = _now.utcnow().strftime('%Y-%m')
        for i, ym in enumerate(MONTH_ORDER):
            if not ym.startswith('2026'): continue
            if ym >= _current_ym: continue  # поточний і майбутні — пропускаємо
            month_num = int(ym.split('-')[1])  # 01→1, 05→5 тощо
            # Спочатку беремо виробництво (кг → тонни)
            prod_kg = total_prod[i] if i < len(total_prod) and total_prod[i] else None
            if prod_kg and prod_kg > 0:
                total_t = round(prod_kg / 1000, 1)
            else:
                # Fallback до продажів
                sales_kg = 0
                if i < len(opt1) and opt1[i]: sales_kg += opt1[i]
                if i < len(opt2) and opt2[i]: sales_kg += opt2[i]
                if i < len(ret)  and ret[i]:  sales_kg += ret[i]
                total_t = round(sales_kg / 1000, 1) if sales_kg > 0 else 0
            if total_t > 0:
                fc_fact[month_num] = total_t
                fc_last_m = month_num
        print(f"  FC_FACT (closed months only, production-based): {fc_fact}, LAST_M: {fc_last_m}")
        subs.update({
            '{{FC_FACT}}':  jv(fc_fact) if fc_fact else '{1:25,2:31,3:45,4:50}',
            '{{FC_LAST_M}}': str(fc_last_m) if fc_last_m else '4',
        })
        subs.update({
            '{{SALES_LABELS}}':       jv(sales['sales_labels']),
            '{{SALES_OPT}}':          jv(sales['sales_opt']),
            '{{SALES_RET}}':          jv(sales['sales_ret']),
            '{{SALES_OPT1_KG}}':      jv(sales.get('sales_opt1_kg', [])),
            '{{SALES_OPT2_KG}}':      jv(sales.get('sales_opt2_kg', [])),
            '{{SALES_RET_KG}}':       jv(sales.get('sales_ret_kg', [])),
            '{{TOP_PRODUCTS_LABELS}}':jv(sales['top_labels']),
            '{{TOP_PRODUCTS_DATA}}':  jv(sales['top_data']),
            '{{PETG_PRICE_LABELS}}':  jv(sales['petg_price_labels']),
            '{{PETG_AVG_PRICE}}':     jv(sales['petg_avg_price']),
            '{{PLA_PRICE_LABELS}}':   jv(sales['pla_price_labels']),
            '{{PLA_AVG_PRICE}}':      jv(sales['pla_avg_price']),
            '{{SALES_MONTHS}}':       jv(sales.get('sales_months', [])),
            '{{BEST_MONTH_LABEL}}':   sales.get('best_month_label', '—'),
            '{{BEST_MONTH_TOTAL}}':   str(sales.get('best_month_total', 0)),
            '{{BEST_MONTH_OPT}}':     str(sales.get('best_month_opt', 0)),
            '{{BEST_MONTH_RET}}':     str(sales.get('best_month_ret', 0)),
            '{{DONUT_BY_MONTH}}':     jv(sales.get('donut_by_month', {})),
            '{{SKU_SALES_OPT}}':      jv(sales.get('sku_sales_opt', {})),
            '{{SKU_SALES_RET}}':      jv(sales.get('sku_sales_ret', {})),
            '{{SKU_LIST}}':           jv(sales.get('sku_list', [])),
            '{{PROD_BY_SKU}}':        jv(data.get('prod_by_sku', {})),
            '{{PROD_SKU_LIST}}':      jv(data.get('prod_sku_list', [])),
        })
    else:
        subs.update({
            # FC_FACT/FC_LAST_M fallback — БЕЗ цього, якщо sales не завантажився
            # (напр. впав fetch_csv листа "Відвантаження"), у фінальному HTML
            # лишаються сирі {{FC_FACT}}/{{FC_LAST_M}} → невалідний JS → падає
            # весь <script>-блок дашборда, а не тільки вкладка "Прогноз".
            '{{FC_FACT}}':            '{}',
            '{{FC_LAST_M}}':          '0',
            '{{SALES_LABELS}}':       '[]',
            '{{SALES_OPT}}':          '[]',
            '{{SALES_RET}}':          '[]',
            '{{SALES_OPT1_KG}}':      '[]',
            '{{SALES_OPT2_KG}}':      '[]',
            '{{SALES_RET_KG}}':       '[]',
            '{{TOP_PRODUCTS_LABELS}}':'[]',
            '{{TOP_PRODUCTS_DATA}}':  '[]',
            '{{PETG_PRICE_LABELS}}':  '[]',
            '{{PETG_AVG_PRICE}}':     '[]',
            '{{PLA_PRICE_LABELS}}':   '[]',
            '{{PLA_AVG_PRICE}}':      '[]',
            '{{SALES_MONTHS}}':       '[]',
            '{{BEST_MONTH_LABEL}}':   '—',
            '{{BEST_MONTH_TOTAL}}':   '0',
            '{{BEST_MONTH_OPT}}':     '0',
            '{{BEST_MONTH_RET}}':     '0',
            '{{DONUT_BY_MONTH}}':     '{}',
            '{{SKU_SALES_OPT}}':      '{}',
            '{{SKU_SALES_RET}}':      '{}',
            '{{SKU_LIST}}':           '[]',
            '{{PROD_BY_SKU}}':        jv(data.get('prod_by_sku', {})),
            '{{PROD_SKU_LIST}}':      jv(data.get('prod_sku_list', [])),
        })
    # 🆕 Денні дані для "Товар", Проєкти, Ресурси — ЗАВЖДИ замінюємо (безумовний fallback),
    # json.dumps + екранування '</' — щоб перенос рядка чи '</script>' у примітках не ламав JS.
    def _jd(v):
        return json.dumps(v, ensure_ascii=False).replace('</', '<\\/')
    subs.update({
        '{{PROD_DAILY}}':     _jd(data.get('prod_daily') or []),
        '{{LINE_DAILY}}':     _jd(data.get('line_daily') or []),
        '{{SALES_DAILY}}':    _jd((sales or {}).get('sku_sales_daily') or []),
        '{{PROJECTS_DATA}}':  _jd(data.get('projects') or {'projects': [], 'general_notes': [], 'layers_all': [],
                                                          'error': 'дані не завантажено'}),
        '{{HR_DATA}}':        _jd(data.get('hr') or {'months': [], 'error': 'дані не завантажено', 'source_url': ''}),
        '{{RECON_DATA}}': _jd(data.get('recon') or [] if mode == 'top' else []),
        '{{COST_NOTES}}': _jd(data.get('cost_notes') or []),
        '{{COST_BASE}}': _jd(data.get('cost_base') or [] if mode == 'top' else []),   # 🆕 калькулятор собівартості (лише ТОП)
        '{{COST_CHART}}': _jd({**(data.get('cost_chart') or {}), 'c1_petg': data.get('cost_1c_petg'),
                               'c1_pla': data.get('cost_1c_pla')} if mode == 'top' and data.get('cost_chart') else None),
        '{{RESOURCES_DATA}}': _jd(resources_for_mode(data.get('resources') or {'groups': [], 'updated': ''}, mode)),
    })
    # OKR placeholders — завжди замінюємо, навіть якщо okr=None (щоб не було JS syntax error)
    subs.update({
        '{{OKR_COMPANY_PCT}}':   str(round(okr['company_pct'] * 100, 1)) if okr else '0',
        '{{OKR_DATA}}':          okr['okr_data_json']  if okr else '[]',
        '{{OKR_PEOPLE}}':        okr['people_json']    if okr else '[]',
        '{{OKR_KR_DATA}}':       okr['kr_data_json']   if okr else '[]',
        '{{OKR_HISTORY}}':       okr['okr_history_json'] if okr and okr.get('okr_history_json') else 'null',
    })
    # ── Mode/config placeholders (for tab visibility + admin panel) ──
    subs.update({
        '{{DASHBOARD_MODE}}': _mode_str,
        '{{MIDDLE_CONFIG}}':  _middle_config_str,
        '{{ACTIVE_TABS}}':    _active_tabs_str,
        '{{DATA_ERRORS}}':    _data_errors_str,
    })

    for k, v in subs.items():
        html = html.replace(k, v)
    missing = [k for k in subs if k in html]
    if missing: print(f"WARNING unreplaced: {missing}")
    return mask_client_names(html)

if __name__ == '__main__':
    line_norms = {}

    # ── 1a. Виробництво (_AllData_Product) — для вкладів/операторів ──
    # Залишаємо як є — використовується для heatmap, операторів, мотивації.
    prod_rows = []
    data = None
    data_errors = {}
    try:
        prod_rows = fetch_csv(SHEET_ID, "_AllData_Product")
        prod_rows, _ad_err = normalize_alldata(prod_rows, '_AllData_Product')
        if _ad_err:
            print(f"  ⚠ {_ad_err}")
            data_errors['_alldata_layout'] = _ad_err
        data = parse_production_from_alldata(prod_rows)
    except Exception as e:
        print(f"WARNING _AllData_Product: {e}")
        import traceback; traceback.print_exc()
    if data is None:
        data = _empty_production()

    # ── 1b. Виробництво з Журналів локацій — для кг/НФ/Брак/ПнЛ ─────
    # LINES_SHEET_ID  = Журнал Локація 1 (1SewXdbiFVIUPCESo5XDrRzvvG5rut4vuQTDyBDg3qp4)
    # LINES_SHEET_ID2 = Журнал Локація 2 (1NJkxtyha_oSpeaB7Jzmf440-kOF2gHBB0xsaMfKPRsI)
    # Назви листів журналів. Щоб додати нову локацію — додайте (SHEET_ID, "Журнал.ЛокаціяN").
    JOURNAL_SOURCES = [
        (LINES_SHEET_ID,  "Журнал.Локация1"),
        (LINES_SHEET_ID2, "Журнал.Локация2"),
        (LINES_SHEET_ID3, "Журнал.Локация3"),   # 🆕 09.11.2026
        (LINES_SHEET_ID4, "Журнал.Локация4"),   # 🆕 30.11.2026 (лінії 14–16)
    ]
    journal_rows_list = []
    for _jid, _jsheet in JOURNAL_SOURCES:
        try:
            _rows = fetch_csv(_jid, _jsheet)
            print(f"  Journal '{_jsheet}': {len(_rows)} rows")
            journal_rows_list.append(_rows)
        except Exception as e:
            print(f"  WARNING journal '{_jsheet}': {e}")
            journal_rows_list.append([])   # 🆕 зберігаємо позицію: номер локації = індекс у JOURNAL_SOURCES

    if journal_rows_list:
        try:
            jdata = parse_production_from_journals(journal_rows_list)
            # Перезаписуємо поля виробництва/НФ/Брак з точних даних журналів.
            # Поля вкладів операторів (_AllData_Product) залишаються незмінними.
            for _key in ('petg_prod', 'pla_prod', 'total_prod',
                         'petg_nf', 'pla_nf', 'petg_nf_kg', 'pla_nf_kg', 'nf_pct',
                         'petg_waste', 'pla_waste', 'waste_pct'):
                data[_key] = jdata[_key]
            # Нові поля для ПнЛ (kg абсолютні значення НФ/Брак)
            data['petg_waste_kg'] = jdata['petg_waste_kg']
            data['pla_waste_kg']  = jdata['pla_waste_kg']
            data['petg_pcs']      = jdata['petg_pcs']
            data['pla_pcs']       = jdata['pla_pcs']
            data['prod_by_sku']   = jdata['prod_by_sku']
            data['prod_sku_list'] = jdata['prod_sku_list']
            data['prod_daily']    = jdata.get('prod_daily', [])
            data['line_daily']    = jdata.get('line_daily', [])
            if jdata.get('journal_errors'):
                data_errors['_journal_layout'] = '; '.join(jdata['journal_errors'])
            print("  Journal data merged into data[] OK")
            print(f"  prod_sku_list: {jdata['prod_sku_list']}")
        except Exception as e:
            print(f"  WARNING parse_production_from_journals: {e}")
            import traceback; traceback.print_exc()
    else:
        print("  WARNING: no journal rows fetched — using _AllData_Product for production")

    # ── 2. Фінансові дані (_AllData_Sebest) ────────────────────
    try:
        fin_rows = fetch_csv(SHEET_ID, "_AllData_Sebest")
        print(f"  _AllData_Sebest: {len(fin_rows)} rows")
        col_map_kg, _ = detect_month_columns(fin_rows)
        col_map_grn = {mk: ci + 1 for mk, ci in col_map_kg.items()}
        print(f"  col_map_kg:  {col_map_kg}")
        print(f"  col_map_grn: {col_map_grn}")
        print("  _AllData_Sebest row labels (col A):")
        for i, row in enumerate(fin_rows):
            v = str(row[0]).strip() if row else ''
            if v: print(f"    [{i}] '{v}'")

        def sebest_vals(keywords, cmap=col_map_grn):
            for kw in keywords:
                row = get_row(fin_rows, kw)
                if row is not None:
                    print(f"  sebest_vals matched '{kw}': {[row[cmap[mk]] if cmap.get(mk) and cmap[mk]<len(row) else None for mk in MONTH_ORDER]}")
                    return extract_row_by_month(row, cmap)
            print(f"  WARNING: none of {keywords} found")
            return [None] * MONTH_COUNT

        income   = sebest_vals(['ДОХОД'])
        expenses = sebest_vals(['Разом (всі витрати)', 'Разом (всі', 'Разом'])
        profit   = sebest_vals(['Операційний прибуток', 'Операційний'])
        data["income"]   = [round(v) if v else None for v in income]
        data["expenses"] = [round(v) if v else None for v in expenses]
        data["profit"]   = [round(v) if v else None for v in profit]
        print(f"  Income:   {data['income']}")
        print(f"  Expenses: {data['expenses']}")

        # ── Собівартість з P&L (аркуш 'P&L 2026', рядки з '═ ЦІНА PETG/PLA ВИРОБЛЕНО') ──
        cpkg_petg = [None] * MONTH_COUNT
        cpkg_pla  = [None] * MONTH_COUNT
        PNL_SHEET_ID = os.environ.get('PNL_SHEET_ID', '1kIwx30hqxuT7HDq0fq7shxyxvwv2zO3V2aP_ey0NtFw')
        try:
            pnl_rows = fetch_csv(PNL_SHEET_ID, 'P&L 2026')
            print(f"  P&L 2026: {len(pnl_rows)} rows")
            pnl_col_map, _ = detect_month_columns(pnl_rows)
            print(f"  P&L col_map: {pnl_col_map}")
            found_petg = found_pla = False
            # З ПДВ секція починається після рядка '📘 З ПДВ' (~R126)
            # Беремо ДРУГУ появу 'ціна petg вироблено' (перша — без ПДВ, друга — з ПДВ)
            in_vat_section = False
            for i, row in enumerate(pnl_rows):
                if not row: continue
                label = str(row[1] if len(row) > 1 else row[0]).strip()
                label_low = label.lower()
                # Детектуємо початок секції З ПДВ
                if 'з пдв' in label_low or 'з пдв' in ' '.join(str(c) for c in row).lower():
                    in_vat_section = True
                    print(f"  VAT section starts at row [{i}]")
                    continue
                if not in_vat_section:
                    continue
                # В секції З ПДВ шукаємо рядки собівартості
                if not found_petg and 'ціна petg вироблено' in label_low:
                    cpkg_petg = extract_row_by_month(row, pnl_col_map)
                    print(f"  PETG cost (з ПДВ) row [{i}]: {label} → {cpkg_petg}")
                    found_petg = True
                elif not found_pla and 'ціна pla вироблено' in label_low:
                    cpkg_pla = extract_row_by_month(row, pnl_col_map)
                    print(f"  PLA cost (з ПДВ) row [{i}]: {label} → {cpkg_pla}")
                    found_pla = True
                if found_petg and found_pla:
                    break
            if not found_petg:
                print(f"  WARNING: ЦІНА PETG ВИРОБЛЕНО not found in P&L — trying _AllData_Sebest fallback")
                for i, row in enumerate(fin_rows):
                    joined = ' '.join(str(c) for c in row).lower()
                    if 'себест' in joined and '1 кг' in joined:
                        if i + 1 < len(fin_rows):
                            cpkg_petg = extract_row_by_month(fin_rows[i+1], col_map_grn)
                        if i + 2 < len(fin_rows):
                            cpkg_pla = extract_row_by_month(fin_rows[i+2], col_map_grn)
                        break
        except Exception as epnl:
            print(f"  WARNING P&L cost fetch: {epnl}")
        print(f"  Cost PETG: {cpkg_petg}")
        print(f"  Cost PLA:  {cpkg_pla}")
        data["cost_petg_kg"] = [round(v, 2) if v else None for v in cpkg_petg]
        data["cost_pla_kg"]  = [round(v, 2) if v else None for v in cpkg_pla]
    except Exception as e:
        print(f"WARNING _AllData_Sebest: {e}")
        import traceback; traceback.print_exc()

    # ── 2b. Календар управлінця (Огляд, низ) — незалежний блок з власним
    #    фетчем P&L, щоб НЕ залежати від успіху блоку 2 вище (_AllData_Sebest/
    #    собівартість). Раніше цей блок був статичним плейсхолдером у
    #    template.html ("НЕЗАБАРОМ підключається CF") — тепер бере Дохід/
    #    Залишки прямо з рядків P&L; Витрати = Дохід − EBITDA (Собівартість +
    #    Операційні витрати разом, до податків). ──
    data['cal_labels'] = data['cal_bal_start'] = data['cal_bal_end'] = data['cal_income'] = data['cal_out'] = data['cal_ym'] = []
    try:
        _cal_pnl_id = os.environ.get('PNL_SHEET_ID', '1kIwx30hqxuT7HDq0fq7shxyxvwv2zO3V2aP_ey0NtFw')
        cal_pnl_rows = fetch_csv(_cal_pnl_id, 'P&L 2026')
        print(f"  Календар: P&L 2026 fetched, {len(cal_pnl_rows)} rows")
        cal_col_map, _ = detect_month_columns(cal_pnl_rows)
        print(f"  Календар: col_map = {cal_col_map}")

        row_income = pnl_label_row(cal_pnl_rows, ['доходи'], exact=True)
        # 🆕 2026-12-04: за назвою рядка — «Операційний прибуток (EBIT)» (раніше — «EBITDA …»)
        _ebit_kws = ['операційний прибуток', 'ebitda (операційний прибуток)']
        row_ebitda = pnl_label_row(cal_pnl_rows, _ebit_kws)
        ebitda_kw = _ebit_kws if row_ebitda is not None else None
        row_bal_s  = pnl_label_row(cal_pnl_rows, ['залишок на початок місяця'])
        row_bal_e  = pnl_label_row(cal_pnl_rows, ['залишок на кінець місяця'])
        print(f"  Календар: рядки знайдено — доходи={row_income is not None}, "
              f"ebitda={row_ebitda is not None} (matched keyword: {ebitda_kw!r}), "
              f"bal_start={row_bal_s is not None}, bal_end={row_bal_e is not None}")

        arr_income = _cal_extract_row_by_month(row_income, cal_col_map) if row_income else [None] * MONTH_COUNT
        arr_ebitda = _cal_extract_row_by_month(row_ebitda, cal_col_map) if row_ebitda else [None] * MONTH_COUNT
        arr_bal_s  = _cal_extract_row_by_month(row_bal_s,  cal_col_map) if row_bal_s  else [None] * MONTH_COUNT
        arr_bal_e  = _cal_extract_row_by_month(row_bal_e,  cal_col_map) if row_bal_e  else [None] * MONTH_COUNT
        print(f"  Календар: arr_income = {arr_income}")

        # 🆕 2026-11-27: Фінанси (FIN_INCOME / FIN_EXPENSES / FIN_PROFIT) за 2026 — з управлінського P&L,
        # а не з _AllData_Sebest (там витрати порожні з грудня 2025, прибуток — випадкові значення).
        # Витрати = Дохід − EBITDA (як у Календарі управлінця); Прибуток = «Чистий прибуток».
        try:
            row_net = pnl_label_row(cal_pnl_rows, ['чистий прибуток'], exact=True)
            arr_net = _cal_extract_row_by_month(row_net, cal_col_map) if row_net else [None] * MONTH_COUNT
            for _k in ('income', 'expenses', 'profit'):
                if not isinstance(data.get(_k), list) or len(data[_k]) != MONTH_COUNT:
                    data[_k] = [None] * MONTH_COUNT
            for i, ym in enumerate(MONTH_ORDER):
                if not ym.startswith('2026-') or arr_income[i] is None:
                    continue
                data['income'][i]   = round(arr_income[i])
                data['expenses'][i] = round(arr_income[i] - arr_ebitda[i]) if arr_ebitda[i] is not None else None
                data['profit'][i]   = round(arr_net[i]) if arr_net[i] is not None else None
            print(f"  Фінанси з P&L: income={data['income']}\n    expenses={data['expenses']}\n    profit={data['profit']}")
        except Exception as _efin:
            print(f"  WARNING Фінанси з P&L: {_efin}")

        # 🆕 2026-11-27: дохід по юрособах з P&L — для звірки з Журналом відвантажень
        try:
            _rp = {}
            for key, kw in (('tov', 'дохід від продажу товарів тов'), ('fop', 'дохід від продажу товарів фоп'),
                            ('easy', 'дохід від продажу товарів easy')):
                rr = pnl_label_row(cal_pnl_rows, [kw])
                _rp[key] = _cal_extract_row_by_month(rr, cal_col_map) if rr else [None] * MONTH_COUNT
            _rp['total'] = arr_income
            data['recon_pnl'] = {ym: {k: _rp[k][i] for k in _rp} for i, ym in enumerate(MONTH_ORDER)
                                 if any(_rp[k][i] is not None for k in _rp)}
            print(f"  Звірка: P&L по юрособах — {sorted(data['recon_pnl'])}")
        except Exception as _erp:
            print(f"  WARNING звірка P&L: {_erp}")

        UA_CAL = {'01':'Січ','02':'Лют','03':'Бер','04':'Кві','05':'Тра','06':'Чер',
                  '07':'Лип','08':'Сер','09':'Вер','10':'Жов','11':'Лис','12':'Гру'}
        # Фіксований діапазон Січ-Гру 2026 (як у графіку виробництва вище) —
        # НЕ обрізаємо по наявності даних, щоб стовпці місяців збігались з
        # виробничим графіком і не "розтягувались" на всю ширину при 7 місяцях.
        cal_idx = [i for i, ym in enumerate(MONTH_ORDER) if ym.startswith('2026-')]
        data['cal_ym']        = [MONTH_ORDER[i] for i in cal_idx]
        data['cal_labels']    = [f"{UA_CAL[MONTH_ORDER[i][5:7]]} {MONTH_ORDER[i][2:4]}" for i in cal_idx]
        data['cal_bal_start'] = [round(arr_bal_s[i]) if arr_bal_s[i] is not None else None for i in cal_idx]
        data['cal_bal_end']   = [round(arr_bal_e[i]) if arr_bal_e[i] is not None else None for i in cal_idx]
        data['cal_income']    = [round(arr_income[i]) if arr_income[i] is not None else None for i in cal_idx]
        data['cal_out']       = [round(arr_income[i] - arr_ebitda[i]) if arr_ebitda[i] is not None else None for i in cal_idx]
        print(f"  Календар управлінця (з P&L): {data['cal_labels']}")
        print(f"    income={data['cal_income']}")
        print(f"    out={data['cal_out']}")
        print(f"    bal_start={data['cal_bal_start']}")
        print(f"    bal_end={data['cal_bal_end']}")
        if not cal_idx:
            print("  WARNING Календар: 0 місяців з даними — перевір, чи не змінились назви рядків "
                  "'Доходи'/'EBITDA (Операційний прибуток)'/'Залишок на початок/кінець місяця' у P&L, "
                  f"або чи не порожній col_map. Заголовок [1]: {cal_pnl_rows[1] if len(cal_pnl_rows)>1 else '—'}")
    except Exception as ecal:
        print(f"  WARNING Календар управлінця: {ecal}")
        import traceback; traceback.print_exc()

    # ── 2c. Тижневий Календар Грошей (з "9 слоёв", лист "12_Календар_Грошей") —
    #    незалежний блок за тим самим патерном, що й Календар управлінця вище:
    #    власний try/except, дефолтна заглушка [] / 0 — щоб збій НІКОЛИ не лишав
    #    сирий {{MC_DATA}} у фінальному HTML (та сама помилка, що зламала forecast). ──
    data['mc_weeks'] = []
    data['mc_anchor'] = 0
    try:
        cal_rows_9sl   = fetch_csv(NINE_LAYERS_SHEET_ID, '12_Календар_Грошей')
        dash_rows_9sl  = fetch_csv(NINE_LAYERS_SHEET_ID, '10_Свод_Дашборд')
        sales_rows_9sl = fetch_csv(NINE_LAYERS_SHEET_ID, '04_Продажи')
        mc = parse_money_calendar_9sl(cal_rows_9sl, dash_rows_9sl, sales_rows_9sl)
        data['mc_weeks']  = mc['weeks']
        data['mc_anchor'] = mc['anchor']
        print(f"  Календар Грошей (9 слоёв): {len(mc['weeks'])} тижнів, якір={mc['anchor']} грн")
        if not mc['weeks']:
            _sample_row7 = cal_rows_9sl[6] if len(cal_rows_9sl) > 6 else []
            _sample_cells = [c for c in _sample_row7 if str(c).strip()][:5]
            print("  WARNING Календар Грошей (9 слоёв): 0 тижнів розпізнано. "
                  f"Зразок непорожніх клітинок рядка 7 (мають бути дати): {_sample_cells!r}")
    except Exception as emc:
        print(f"  WARNING Календар Грошей (9 слоёв): {emc}")
        import traceback; traceback.print_exc()

    # ── 3. Калькулятор ─────────────────────────────────────────
    calc     = {"petg_price": 146.4, "pla_price": 175.5, "waste_pct": 5.0}
    calc_ext = {"granule": 112.2}
    try:
        calc = parse_calculator(fetch_csv(CALC_SHEET_ID, "Калькулятор"))
    except Exception as e:
        print(f"WARNING calc: {e}")
    try:
        calc_ext = parse_calc_extended(fetch_csv(CALC_SHEET_ID, "Расширенный"))
    except Exception as e:
        print(f"WARNING calc ext: {e}")

    # ── 4. Продажі (Журнал Відвантажень — з 07.2026, замість _AllData_$) ──────
    # Журнал вже об'єднує ТОВ(Стрім)+ФОП(Роздріб)+Easy(Изи) з датою відвантаження,
    # без затримки бухобліку (_AllData_$ давав занижений/0 дохід за останні місяці —
    # той самий баг, що ламав П&Л). Формат результату ідентичний parse_sales().
    sales = None
    try:
        try:
            _retail_reg = fetch_csv_gid(RETAIL_SHEET_ID, RETAIL_GID)  # 🆕 роздріб — з Журналу роздрібних продажів
        except Exception as _e:
            print(f"  WARNING retail register: {_e} — роздріб лишається з Журналу відвантажень")
            _retail_reg = None
        # 🆕 2026-11-27: export по gid (точні значення) — gviz вгадував типи колонок і
        # губив частину рядків (листопад 2026: не було жодного відвантаження Стрім/SRC2).
        try:
            _ship_rows = fetch_csv_gid(SHIP_SHEET_ID, SHIP_GID)
            if not _ship_rows or 'джерело' not in ' '.join(str(c).lower() for c in _ship_rows[0]):
                raise ValueError('export: не той лист або порожньо')
        except Exception as _e:
            print(f"  WARNING Журнал відвантажень export: {_e} — fallback gviz")
            _ship_rows = fetch_csv(SHIP_SHEET_ID, "Відвантаження")
        sales = parse_sales_from_journal(_ship_rows, _retail_reg)
        if sales and 'donut_by_month' in sales:
            for i, ym in enumerate(MONTH_ORDER):
                if data['income'][i] is None and ym in sales['donut_by_month']:
                    opt, ret = sales['donut_by_month'][ym]
                    data['income'][i] = round(opt + ret)
            print(f"  Income after sales backfill: {data['income']}")
    except Exception as e:
        print(f"WARNING sales: {e}")

    # 🆕 2026-11-27: звірка Журнал відвантажень ↔ управлінський P&L (лише ТОП)
    data['recon'] = build_recon(data.get('recon_pnl') or {}, (sales or {}).get('recon_journal') or {})

    # ── 4b. Роздрібні продажі (окремий Google Sheet) ──────────
    # ВИМКНЕНО з 07.2026: Журнал Відвантажень (крок 4 вище) вже містить роздріб
    # як джерело SRC1 — повторний мерж звідси задвоював би роздрібні кг/виручку.
    # Лишаю код на випадок відкату до _AllData_$ (parse_sales); просто не заходимо
    # в блок, якщо sales вже прийшли з журналу.
    _RETAIL_MERGE_ENABLED = False
    try:
        retail_rows = fetch_csv(RETAIL_SHEET_ID, "2026") if _RETAIL_MERGE_ENABLED else None
        retail = parse_retail(retail_rows) if retail_rows else None
        if retail and sales:
            from collections import defaultdict as _ddr
            # Мержимо роздрібні кг у sku_sales_ret (додаємо до існуючих wholesale retail)
            for sku, arr in retail['sku_ret_kg'].items():
                if sku not in sales['sku_sales_ret']:
                    sales['sku_sales_ret'][sku] = [None] * MONTH_COUNT
                    if sku not in sales['sku_list']:
                        sales['sku_list'].append(sku)
                for i, v in enumerate(arr):
                    if v:
                        old_v = sales['sku_sales_ret'][sku][i] or 0
                        sales['sku_sales_ret'][sku][i] = round(old_v + v, 1)
            # Додаємо роздрібну виручку до income якщо ще не враховано
            for ym, grn in retail['ret_grn_by_month'].items():
                try:
                    mi = MONTH_ORDER.index(ym)
                    # income вже включає опт — додаємо розд тільки якщо _AllData_$ не мав Розница
                    # (перевіряємо чи monthly_ret було 0 — але немає прямого доступу тут)
                    # Безпечніше: не дублюємо, просто логуємо
                except ValueError:
                    pass
            # Також оновлюємо sales_ret_kg (тонни по MONTH_ORDER) для FC_FACT
            cur_ret_kg = list(sales.get('sales_ret_kg', [None]*MONTH_COUNT))
            # Вирівнюємо до MONTH_COUNT
            while len(cur_ret_kg) < MONTH_COUNT:
                cur_ret_kg.append(None)
            for sku, arr in retail['sku_ret_kg'].items():
                for i, v in enumerate(arr):
                    if v and i < MONTH_COUNT:
                        cur_ret_kg[i] = round((cur_ret_kg[i] or 0) + v / 1000, 3)
            sales['sales_ret_kg'] = cur_ret_kg
            print(f"  Retail merged: {sorted(retail['sku_ret_kg'].keys())}")
            print(f"  sales_ret_kg updated: {[round(v,1) if v else None for v in cur_ret_kg]}")
        elif retail and not sales:
            # Якщо продажів з _AllData_$ взагалі немає — створюємо sales зі структури retail
            sales = {
                'sku_sales_opt': {},
                'sku_sales_ret': {sk: arr for sk, arr in retail['sku_ret_kg'].items()},
                'sku_list': list(retail['sku_ret_kg'].keys()),
                'sales_opt': [None]*MONTH_COUNT, 'sales_ret': [None]*MONTH_COUNT,
                'donut_by_month': {},
            }
            print(f"  Retail-only sales created")
    except Exception as e:
        print(f"  WARNING retail: {e}")
        import traceback; traceback.print_exc()

    # ── 5. OKR (стратегія xlsx) ────────────────────────────────
    okr = None
    try:
        fetch_xlsx(STRATEGY_SHEET_ID, STRATEGY_FILE)
        import importlib, os as _os
        _fsize = _os.path.getsize(STRATEGY_FILE)
        print(f"  Strategy file: {_fsize:,} bytes")
        if _fsize < 10000:
            raise ValueError(f"Strategy file too small ({_fsize} bytes)")
        import okr_tracker
        importlib.reload(okr_tracker)
        okr_result = okr_tracker.run(STRATEGY_FILE)
        okr = okr_tracker.to_dashboard_json(okr_result)
        print(f"  OKR: company={okr_result['company_pct']*100:.1f}%, okrs={len(okr_result['okr_results'])}, people={len(okr_result['person_contribs'])}")
    except Exception as e:
        print(f"WARNING okr: {e}")
        import traceback; traceback.print_exc()

    # ── 6. Lines heatmap + норми ───────────────────────────────
    hm_labels, hm_data = [], {}
    # 🆕 30.09.2026: heatmap — СПОЧАТКУ з журналів (line_daily), _AllData_Product лише як запасне джерело
    if data.get('line_daily'):
        try:
            hm_labels, hm_data = heatmap_from_line_daily(data['line_daily'])
            print(f"  Lines HM (журнали): {len(hm_labels)} months, {len(hm_data)} lines")
        except Exception as e:
            print(f"WARNING lines heatmap (journals): {e}")
    if not hm_data:
        try:
            hm_labels, hm_data = parse_lines_heatmap_from_alldata(prod_rows)
            print(f"  Lines HM (_AllData_Product): {len(hm_labels)} months, {len(hm_data)} lines")
        except Exception as e:
            print(f"WARNING lines heatmap: {e}")
    # Контроль: сума heatmap по місяцю має збігатися з виробництвом із журналів
    try:
        _UA = {'Січ':'01','Лют':'02','Бер':'03','Кві':'04','Тра':'05','Чер':'06',
               'Лип':'07','Сер':'08','Вер':'09','Жов':'10','Лис':'11','Гру':'12'}
        for _i, _lbl in enumerate(hm_labels):
            _mo, _yy = _lbl.split()
            _ym = f"20{_yy}-{_UA[_mo]}"
            if _ym not in MONTH_ORDER: continue
            _tot = (data.get('total_prod') or [None]*MONTH_COUNT)[MONTH_ORDER.index(_ym)]
            _hm = sum((v[_i] or 0) for v in hm_data.values())
            if _tot and abs(_hm - _tot) / _tot > 0.03:
                print(f"  ⚠ HM {_lbl}: сума по лініях {_hm:,.0f} кг ≠ виробництво {_tot:,.0f} кг")
    except Exception as _e:
        print(f"  HM check skipped: {_e}")
    # Норми з усіх журналів (НОРМЫ Лок1 — лінії 1–6, Лок2 — 7–10, Лок3 — 11–13, Лок4 — 14–16)
    line_norms = {}
    for _nsid, _nlbl in ((LINES_SHEET_ID, 'Лок1'), (LINES_SHEET_ID2, 'Лок2'), (LINES_SHEET_ID3, 'Лок3'), (LINES_SHEET_ID4, 'Лок4')):
        try:
            _n = parse_norms(fetch_csv(_nsid, 'НОРМЫ'))
            for _ln, _vids in _n.items():
                line_norms.setdefault(_ln, {}).update(_vids)
            print(f"  Норми {_nlbl}: {len(_n)} ліній")
        except Exception as e:
            print(f"WARNING norms {_nlbl}: {e}")

    # ── 7. 🆕 Проєкти (файл проєктів) ─────────────────────────
    data['projects'] = {'projects': [], 'general_notes': [], 'layers_all': [],
                        'source_url': PROJECTS_SHEET_URL, 'error': ''}
    try:
        _pm = fetch_csv(PROJECTS_SHEET_ID, 'Проекти_Карта')
        _head = ' '.join(str(c) for r in (_pm or [])[:3] for c in r).lower()
        if '<html' in _head or '<!doctype' in _head:
            raise ValueError('отримано HTML замість CSV — файл не відкритий за посиланням')
        _pt = _pd = _pr = None
        for _nm in ('Проекти_Задачі', 'Проекти_Дельта_Шарів', 'Проекти_Ресурси_Зведення'):
            try:
                _rows = fetch_csv(PROJECTS_SHEET_ID, _nm)
            except Exception as _e:
                print(f"  WARNING проєкти '{_nm}': {_e}")
                _rows = None
            if _nm == 'Проекти_Задачі': _pt = _rows
            elif _nm == 'Проекти_Дельта_Шарів': _pd = _rows
            else: _pr = _rows
        _pp = parse_projects(_pm, _pt, _pd, _pr)
        _pp['source_url'] = PROJECTS_SHEET_URL
        _pp['error'] = '' if _pp['projects'] else 'у листі Проекти_Карта не знайдено жодного рядка з ID'
        data['projects'] = _pp
    except Exception as e:
        print(f"WARNING projects: {e}")
        data['projects']['error'] = f"не вдалося прочитати файл проєктів ({e})"

    # ── 8. 🆕 Корисні ресурси (resources.json у репо) ─────────
    data['resources'] = load_resources()
    # 🆕 Собівартість з калькуляції 1С (cost_1c.json) — поверх P&L
    # 🆕 2026-12-04: база калькулятора собівартості (лист _Cost_Base у P&L) — лише ТОП-версія і finance.json.
    # Є база → «Собівартість 1 кг» і KPI = повна собівартість з бази, а 1С — точки для звірки (без підміни).
    data['cost_base'] = load_cost_base()
    _has_base = apply_cost_from_base(data)
    data['cost_notes'] = apply_cost_1c(data, markers_only=_has_base)

    # ── 9. 🆕 HR — лист «Плинність кадрів» (лише числа) ───────
    _hr_url = f"https://docs.google.com/spreadsheets/d/{HR_SHEET_ID}/edit#gid={HR_TURNOVER_GID}"
    data['hr'] = {'months': [], 'error': '', 'source_url': _hr_url}
    try:
        try:
            _hr_rows = fetch_csv_gid(HR_SHEET_ID, HR_TURNOVER_GID)
        except Exception as _e:
            print(f"  WARNING HR export: {_e} → пробую gviz")
            _hr_rows = fetch_csv(HR_SHEET_ID, HR_TURNOVER_SHEET)
        data['hr']['months'] = parse_hr_turnover(_hr_rows)
        if not data['hr']['months']:
            data['hr']['error'] = 'у листі «Плинність кадрів» немає числових даних'
    except Exception as e:
        print(f"WARNING HR: {e}")
        data['hr']['error'] = f"не вдалося прочитати HR-файл ({e})"

    config = load_config()

    # index.html — TOP (всі табки)
    html_top = generate(data, calc, calc_ext, sales, okr, hm_labels, hm_data, line_norms,
                        mode="top", config=config, data_errors=data_errors)
    with open('index.html', 'w', encoding='utf-8') as f:
        f.write(html_top)
    print(f"OK index.html ({len(html_top):,} bytes)")

    # middle.html — MID (тільки табки з mid:true)
    html_mid = generate(data, calc, calc_ext, sales, okr, hm_labels, hm_data, line_norms,
                        mode="mid", config=config, data_errors=data_errors)
    with open('middle.html', 'w', encoding='utf-8') as f:
        f.write(html_mid)
    print(f"OK middle.html ({len(html_mid):,} bytes)")
    print(f"\n✅ Done — index: {len(html_top):,} / middle: {len(html_mid):,} chars, updated {data['updated']}")
    # ── 10. 🆕 data/*.json для WhatsApp-офісу агентів (окремо від HTML; збій тут дашборд не ламає) ──
    try:
        import export_agent_data
        export_agent_data.export(data, sales, okr, hm_labels, hm_data, line_norms, calc, calc_ext, MONTH_ORDER)
    except Exception as e:
        print(f"WARNING agent data export: {e}")
