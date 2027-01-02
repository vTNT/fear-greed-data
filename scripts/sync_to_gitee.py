#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
数据源 → Gitee 同步脚本

每日直接从数据源拉取最新文件，通过 Gitee OpenAPI 推送至自己的 Gitee 仓库：
  1. fear-greed.csv  —— CNN API 直抓（2021-02-01 至今）+ 本地 pre-2021 静态归档合并
  2. vix_history.csv —— VIX 收盘价：Yahoo ^VIX（收盘后即时可得）为主，
                        CBOE 官方全量历史覆盖/兜底，Stooq 第三级，
                        统一输出 date,close（与聚宽端本地缓存同格式）

不再依赖上游 GitHub 仓库 whit3rabbit/fear-greed-data 的更新时机，
避免其 Actions 排队延迟导致的数据滞后。

前提：仓库需包含 datasets/archive/fear-greed-pre-2021.csv（fork 上游后自带）。
"""

import base64
import csv
import io
import json
import os
import re
import sys
import time
from datetime import datetime, timedelta, timezone

import requests

# ============ 配置（可用环境变量覆盖） ============
GITEE_TOKEN = os.environ['GITEE_TOKEN']                      # Gitee 私人令牌（仅需 projects 权限）
GITEE_REPO = os.environ.get('GITEE_REPO', 'vtnt0592/fear-greed-data')
GITEE_BRANCH = os.environ.get('GITEE_BRANCH', 'main')

GITEE_API = 'https://gitee.com/api/v5/repos/%s/contents/{path}' % GITEE_REPO
HEADERS = {'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) '
                         'AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36'}

# 增量同步：以仓库内已有 CSV 为基线，只抓最近窗口；SYNC_FULL=1 强制全量重建
FULL_SYNC = os.environ.get('SYNC_FULL', '0') == '1'
INCR_WINDOW_DAYS = 60

# CNN 恐惧贪婪指数 API（路径中的日期为起始日，支持只抓最近窗口）
CNN_FG_URL = 'https://production.dataviz.cnn.io/index/fearandgreed/graphdata/%s'
CNN_HEADERS = {
    'User-Agent': os.environ.get('CNN_FETCH_USER_AGENT') or HEADERS['User-Agent'],
    'Accept': 'application/json, text/plain, */*',
    'Origin': 'https://www.cnn.com',
    'Referer': 'https://www.cnn.com/',
}

# pre-2021 静态归档（fork 仓库自带，actions/checkout 后本地可读）
ARCHIVE_PATH = 'datasets/archive/fear-greed-pre-2021.csv'
ARCHIVE_CUTOFF = '2021-02-01'

# 美股收盘缓冲：常规收盘 16:00 ET = 20:00 UTC（夏令时）/ 21:00 UTC（冬令时）。
# 取 22:00 UTC 作统一缓冲，早于此时间抓取时，当天（UTC 日期）的数据点一律不入库，
# 避免把盘中半成品写进文件（对齐上游 whit3rabbit 只发布已收盘交易日的效果）。
US_CLOSE_BUFFER_UTC = (22, 0)

# CBOE VIX 全量历史（官方口径，但文件更新时点偏晚，且部分区域被 Cloudflare 拦）
CBOE_VIX_URL = 'https://cdn.cboe.com/api/global/us_indices/daily_prices/VIX_History.csv'
# Yahoo ^VIX 日线（美股收盘后几分钟即可拿到当日收盘，适合补 CBOE 的更新延迟）
YAHOO_VIX_HOSTS = ['query1.finance.yahoo.com', 'query2.finance.yahoo.com']
# Stooq VIX 日线 CSV（第三级兜底）
STOOQ_VIX_URL = 'https://stooq.com/q/d/l/?s=%5Evix&i=d'

# 黄金：Yahoo COMEX 黄金主连（境外 Actions 可达）+ 新浪 GC（境内兜底）
YAHOO_GOLD_HOSTS = ['query1.finance.yahoo.com', 'query2.finance.yahoo.com']
SINA_GOLD_URL = ('https://stock2.finance.sina.com.cn/futures/api/jsonp.php/var%20t=/'
                 'GlobalFuturesService.getGlobalFuturesDailyKLine?symbol=GC')
# FRED CSV（Actions 境外节点可达，cosd 指定起始日以支持增量）：DGS2=2年期美债, DFF=联邦基金有效利率
FRED_CSV_URL = 'https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s&cosd=%s'
# FRED 官方 API（可选：配置 GitHub Secret FRED_API_KEY 后作为 graph 超时的备用通道）
FRED_API_URL = 'https://api.stlouisfed.org/fred/series/observations'
FRED_API_KEY = os.environ.get('FRED_API_KEY', '').strip()
# 美国财政部每日国债收益率曲线（FRED 失败时兜底）
TREASURY_CSV_URL = ('https://home.treasury.gov/resource-center/data-chart-center/interest-rates/'
                    'daily-treasury-rates.csv/%d/all?type=daily_treasury_yield_curve'
                    '&field_tdr_date_value=%d&page&_format=csv')
# 纽约联储 EFFR（FRED 失败时兜底）
NYFED_EFFR_URL = ('https://markets.newyorkfed.org/api/rates/unsecured/effr/search.json'
                  '?startDate=%s&endDate=%s')


# ============ CNN 恐惧贪婪指数 ============
def fetch_cnn_fear_greed(since='2021-02-01'):
    """从 CNN API 抓取恐惧贪婪指数（2021-02-01 至今）。
    返回 list[tuple(date_str, score, rating)]，按日期升序（同一日期可能有多条，
    后者为当日更新的快照，写入时覆盖前者 = 上游 build_combined.py 的 keep='last'）。

    与上游 whit3rabbit 一致的取数语义：
      1. 每个日期取其最后一个点（美股收盘后运行时，实时点即当日收盘值）；
      2. 只发布已收盘的交易日——抓取时刻早于 US_CLOSE_BUFFER_UTC 时，
         当天（UTC 日期）的点一律丢弃，避免写入盘中半成品；
      3. 晚于当前 UTC 日期的未来点一律丢弃。"""
    resp = requests.get(CNN_FG_URL % since, headers=CNN_HEADERS, timeout=30)
    resp.raise_for_status()
    payload = resp.json()
    hist = payload.get('fear_and_greed_historical') or {}
    data = hist.get('data') or []
    if not data:
        raise RuntimeError('CNN 响应缺少 fear_and_greed_historical.data')

    now = datetime.now(timezone.utc)
    today = now.date().isoformat()
    market_closed = (now.hour, now.minute) >= US_CLOSE_BUFFER_UTC

    rows = []
    dropped = 0
    for entry in data:
        ts_ms = entry['x']
        t = datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
        d = t.date().isoformat()
        if d > today or (d == today and not market_closed):
            dropped += 1          # 未来点 / 当天尚未收盘
            continue
        rows.append((d, float(entry['y']), entry.get('rating', '')))
    if not rows:
        raise RuntimeError('CNN 无可用数据点（当天尚未收盘？）')
    # 稳定排序：仅按日期分组，同日保持 CNN 原始顺序（日线点在前、实时点在后）
    rows.sort(key=lambda r: r[0])
    merged = len(rows) - len(set(r[0] for r in rows))
    print('  CNN 直抓: %d 个日期 (%s ~ %s)，丢弃未收盘/未来点 %d 个，同日期多快照合并 %d 个'
          % (len(set(r[0] for r in rows)), rows[0][0], rows[-1][0], dropped, merged))
    return rows


def _rating_for(score):
    if score < 25:
        return 'extreme fear'
    if score < 45:
        return 'fear'
    if score < 55:
        return 'neutral'
    if score < 75:
        return 'greed'
    return 'extreme greed'


def load_pre2021_archive():
    """读取本地 pre-2021 静态归档（fork 仓库自带）。
    返回 list[tuple(date_str, score_float, rating_str)]。"""
    if not os.path.exists(ARCHIVE_PATH):
        raise FileNotFoundError('缺少归档文件: %s（需 fork whit3rabbit/fear-greed-data）' % ARCHIVE_PATH)
    rows = []
    with open(ARCHIVE_PATH, 'r', encoding='utf-8') as f:
        reader = csv.DictReader(f)
        for row in reader:
            d = row.get('Date', '')
            if d < ARCHIVE_CUTOFF:
                score = float(row['Fear Greed'])
                rating = row.get('Rating', '') or _rating_for(score)
                rows.append((d, score, rating))
    print('  pre-2021 归档: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def build_fear_greed_csv():
    """构建完整 fear-greed.csv。
    增量模式：仓库内已有文件为基线 + CNN 只抓最近窗口；
    无基线（或 SYNC_FULL=1）时回退全量：pre-2021 归档 + CNN 2021 至今。
    返回 bytes (CSV 内容)。"""
    base = {} if FULL_SYNC else _load_local_fear_greed('fear-greed.csv')
    combined = dict(base)
    if base:
        # 增量：CNN 只抓最近窗口，覆盖基线中重叠日期
        for d, score, rating in fetch_cnn_fear_greed(_since()):
            combined[d] = (score, rating)
    else:
        # 全量：本地归档打底 + CNN 全量
        for d, score, rating in load_pre2021_archive():
            combined[d] = (score, rating)
        for d, score, rating in fetch_cnn_fear_greed():
            combined[d] = (score, rating)

    sorted_dates = sorted(combined.keys())
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(['Date', 'Fear Greed', 'Rating'])
    for d in sorted_dates:
        score, rating = combined[d]
        w.writerow([d, score, rating])

    content = buf.getvalue().encode('utf-8')
    print('  合并完成: %d 行 (%s ~ %s)' % (len(sorted_dates), sorted_dates[0], sorted_dates[-1]))
    return content


# ============ 通用下载 ============
def download(url, min_size=1000, attempts=1, timeout=60):
    """下载上游文件，返回 bytes；超时/连接异常/5xx 按 attempts 重试（指数退避）。"""
    last_err = None
    for i in range(max(1, attempts)):
        try:
            r = requests.get(url, headers=HEADERS, timeout=timeout)
            if r.status_code >= 500:
                raise requests.HTTPError('HTTP %d: %s' % (r.status_code, url))
            r.raise_for_status()
            content = r.content
            if len(content) < min_size:
                raise ValueError('内容过短（%d bytes），疑似上游异常: %s'
                                 % (len(content), url))
            return content
        except Exception as e:
            last_err = e
            if i + 1 < attempts:
                time.sleep(3 * (i + 1))
    raise last_err


# ============ VIX（多源合并，解决官方文件更新偏晚） ============
def _norm_date(s):
    """统一日期格式为 YYYY-MM-DD（兼容 CBOE 的 MM/DD/YYYY 与 ISO 格式）"""
    s = str(s).strip()
    for fmt in ('%Y-%m-%d', '%m/%d/%Y', '%Y/%m/%d'):
        try:
            return datetime.strptime(s, fmt).date().isoformat()
        except ValueError:
            continue
    raise ValueError('无法识别的日期: %s' % s)


# ============ 增量基线（读取仓库内已有 CSV） ============
def _since(days=INCR_WINDOW_DAYS):
    """增量抓取窗口的起始日（UTC）。"""
    return (datetime.now(timezone.utc).date() - timedelta(days=days)).isoformat()


def _load_local_rows(path):
    """读取仓库内已有 CSV（date,value）→ dict{date: float}；文件不存在返回 {}。"""
    if not os.path.exists(path):
        return {}
    out = {}
    with open(path, 'r', encoding='utf-8-sig', newline='') as f:
        reader = csv.reader(f)
        next(reader, None)
        for row in reader:
            if len(row) < 2:
                continue
            try:
                out[_norm_date(row[0])] = float(row[1])
            except (ValueError, TypeError):
                continue
    if out:
        print('  本地基线 %s: %d 行 (%s ~ %s)' % (path, len(out), min(out), max(out)))
    return out


def _load_local_fear_greed(path):
    """读取仓库内已有 fear-greed.csv → dict{date: (score, rating)}；不存在返回 {}。"""
    if not os.path.exists(path):
        return {}
    out = {}
    with open(path, 'r', encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            d = (row.get('Date') or '').strip()
            if not d:
                continue
            try:
                out[_norm_date(d)] = (float(row['Fear Greed']), row.get('Rating', ''))
            except (ValueError, TypeError, KeyError):
                continue
    if out:
        print('  本地基线 %s: %d 行 (%s ~ %s)' % (path, len(out), min(out), max(out)))
    return out


def fetch_cboe_vix():
    """CBOE 官方 VIX_History.csv → list[(date, close)]。更新偏晚，作为官方口径兜底。"""
    text = download(CBOE_VIX_URL).decode('utf-8-sig')
    rows = []
    for row in csv.DictReader(io.StringIO(text)):
        d = row.get('DATE') or row.get('date')
        c = row.get('CLOSE') or row.get('close')
        if not d or not c:
            continue
        try:
            rows.append((_norm_date(d), float(c)))
        except (ValueError, TypeError):
            continue
    if not rows:
        raise RuntimeError('CBOE 文件解析为空')
    rows.sort()
    print('  CBOE VIX_History: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def fetch_yahoo_vix(rng='max'):
    """Yahoo ^VIX 日线 → list[(date, close)]。美股收盘后几分钟即可拿到当日收盘，
    是解决 CBOE 文件 T+1 更新延迟的主源。range='max' 返回 1990 年至今全量。"""
    last_err = None
    for host in YAHOO_VIX_HOSTS:
        for _ in range(2):
            try:
                url = ('https://' + host + '/v8/finance/chart/%5EVIX?interval=1d&range=' + rng)
                r = requests.get(url, headers=HEADERS, timeout=30)
                r.raise_for_status()
                result = (r.json().get('chart') or {}).get('result') or []
                if not result:
                    raise RuntimeError('Yahoo 响应缺少 chart.result')
                ts = result[0].get('timestamp') or []
                closes = ((result[0].get('indicators') or {}).get('quote') or [{}])[0].get('close') or []
                rows = []
                for t, c in zip(ts, closes):
                    if c is None:
                        continue
                    rows.append((datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat(),
                                 float(c)))
                if not rows:
                    raise RuntimeError('Yahoo 解析后为空')
                rows.sort()
                print('  Yahoo ^VIX(%s): %d 行 (%s ~ %s)'
                      % (host, len(rows), rows[0][0], rows[-1][0]))
                return rows
            except Exception as e:
                last_err = e
                time.sleep(2)
    raise RuntimeError('Yahoo 全部失败: %s' % last_err)


def fetch_stooq_vix():
    """Stooq VIX 日线 → list[(date, close)]，第三级兜底。"""
    text = download(STOOQ_VIX_URL).decode('utf-8-sig')
    rows = []
    for row in csv.DictReader(io.StringIO(text)):
        d, c = row.get('Date'), row.get('Close')
        if not d or not c:
            continue
        try:
            rows.append((_norm_date(d), float(c)))
        except (ValueError, TypeError):
            continue
    if not rows:
        raise RuntimeError('Stooq 解析为空')
    rows.sort()
    print('  Stooq VIX: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def build_vix_csv():
    """多源合并构建 vix_history.csv（date,close）。
    增量模式：仓库内已有文件为基线，Yahoo 只抓最近 3 个月；CBOE 全量仅在
    Yahoo 失败、无基线或每周一时执行（校准官方口径）；Stooq 仅在全空时兜底。
    优先级：Yahoo 最新 → CBOE 官方覆盖重叠日期 → Stooq 仅补空缺。
    任一源失败不影响其余，全部失败才抛异常。"""
    base = {} if FULL_SYNC else _load_local_rows('vix_history.csv')
    merged = dict(base)
    errors = []

    def _try(name, fn, overwrite):
        try:
            rows = fn()
        except Exception as e:
            errors.append('%s: %s' % (name, e))
            print('  [WARN] %s 获取失败: %s' % (name, e))
            return False
        for d, c in rows:
            if overwrite:
                merged[d] = c
            else:
                merged.setdefault(d, c)
        return True

    yahoo_ok = _try('Yahoo', lambda: fetch_yahoo_vix('max' if not base else '3mo'),
                    overwrite=True)
    # CBOE 是整文件全量，只在需要时拉取：无基线 / Yahoo 失败 / 每周一校准
    weekly = datetime.now(timezone.utc).weekday() == 0
    if FULL_SYNC or not base or not yahoo_ok or weekly:
        _try('CBOE', fetch_cboe_vix, overwrite=True)   # 官方口径覆盖重叠日
    else:
        print('  CBOE 全量跳过（Yahoo 已成功；每周一自动全量校准）')
    if not merged:
        _try('Stooq', fetch_stooq_vix, overwrite=False)  # 只补前两源缺失的日期

    if not merged:
        raise RuntimeError('全部 VIX 数据源失败 → %s' % '; '.join(errors))

    dates = sorted(merged.keys())
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(['date', 'close'])
    for d in dates:
        w.writerow([d, '%.2f' % merged[d]])
    content = buf.getvalue().encode('utf-8')
    print('  VIX 合并完成: %d 行 (%s ~ %s)' % (len(dates), dates[0], dates[-1]))
    return content


# ============ 黄金 / 2Y 美债 / 联邦基金利率（黄金趋势策略数据链） ============
def _rows_to_csv(rows, header, fmt):
    """rows=[(date, value)] → CSV bytes（按日期升序）。"""
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    for d, v in sorted(rows):
        w.writerow([d, fmt % v])
    return buf.getvalue().encode('utf-8')


def fetch_yahoo_gold(rng='max'):
    """Yahoo COMEX 黄金主连 GC=F 日线 → list[(date, close)]。"""
    last_err = None
    for host in YAHOO_GOLD_HOSTS:
        for _ in range(2):
            try:
                url = ('https://' + host + '/v8/finance/chart/GC%3DF?interval=1d&range=' + rng)
                r = requests.get(url, headers=HEADERS, timeout=30)
                r.raise_for_status()
                result = (r.json().get('chart') or {}).get('result') or []
                if not result:
                    raise RuntimeError('Yahoo 响应缺少 chart.result')
                ts = result[0].get('timestamp') or []
                closes = ((result[0].get('indicators') or {}).get('quote') or [{}])[0].get('close') or []
                rows = []
                for t, c in zip(ts, closes):
                    if c is None:
                        continue
                    rows.append((datetime.fromtimestamp(t, tz=timezone.utc).date().isoformat(),
                                 float(c)))
                if not rows:
                    raise RuntimeError('Yahoo 黄金解析后为空')
                rows.sort()
                print('  Yahoo GC=F(%s): %d 行 (%s ~ %s)'
                      % (host, len(rows), rows[0][0], rows[-1][0]))
                return rows
            except Exception as e:
                last_err = e
                time.sleep(2)
    raise RuntimeError('Yahoo 黄金全部失败: %s' % last_err)


def fetch_sina_gold():
    """新浪 COMEX 黄金主连日K → list[(date, close)]（境内可达）。"""
    r = requests.get(SINA_GOLD_URL, headers=HEADERS, timeout=30)
    r.raise_for_status()
    m = re.search(r'\[.*\]', r.text, re.S)
    if not m:
        raise RuntimeError('新浪黄金返回中未找到 JSON 数组')
    data = json.loads(m.group(0))
    rows = []
    for item in data:
        close = item.get('close')
        if close in (None, '', '0'):
            continue
        try:
            rows.append((_norm_date(item['date']), float(close)))
        except (ValueError, TypeError, KeyError):
            continue
    if not rows:
        raise RuntimeError('新浪黄金解析为空')
    rows.sort()
    print('  Sina GC: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def build_gold_csv():
    """Yahoo 全量历史打底，新浪最近数据覆盖重叠日期（更贴近境内看盘口径）。
    增量模式：仓库内已有文件为基线，新浪（境内稳定）为主，Yahoo 仅在无基线
    或新浪失败时兜底，避免 Actions 被 Yahoo 429 限流刷 WARN。"""
    base = {} if FULL_SYNC else _load_local_rows('gold_history.csv')
    merged = dict(base)
    errors = []
    sina_ok = False
    try:
        for d, v in fetch_sina_gold():
            merged[d] = v
        sina_ok = True
    except Exception as e:
        errors.append('Sina: %s' % e)
        print('  [WARN] 新浪黄金获取失败: %s' % e)
    if not sina_ok or not base:
        try:
            rng = 'max' if not base else '3mo'
            for d, v in fetch_yahoo_gold(rng):
                merged.setdefault(d, v)   # 新浪口径优先，Yahoo 只补缺口
        except Exception as e:
            errors.append('Yahoo: %s' % e)
            print('  [WARN] Yahoo 黄金获取失败: %s' % e)
    if not merged:
        raise RuntimeError('全部黄金数据源失败 → %s' % '; '.join(errors))
    content = _rows_to_csv(merged.items(), ['date', 'close'], '%.2f')
    print('  黄金合并完成: %d 行 (%s ~ %s)'
          % (len(merged), min(merged), max(merged)))
    return content


def fetch_fred_series(series_id, start=None):
    """FRED 单序列 CSV → list[(date, value)]；缺失值 '.' 自动跳过。
    start 指定起始日（增量），None 时从 2015-01-01 全量拉取。"""
    text = download(FRED_CSV_URL % (series_id, start or '2015-01-01'),
                    min_size=200, attempts=2, timeout=45).decode('utf-8-sig')
    rows = []
    for row in csv.DictReader(io.StringIO(text)):
        d = row.get('observation_date') or row.get('DATE') or row.get('date')
        v = row.get(series_id)
        if not d or v in (None, '', '.'):
            continue
        try:
            rows.append((_norm_date(d), float(v)))
        except (ValueError, TypeError):
            continue
    if not rows:
        raise RuntimeError('FRED %s 解析为空' % series_id)
    rows.sort()
    print('  FRED %s: %d 行 (%s ~ %s)' % (series_id, len(rows), rows[0][0], rows[-1][0]))
    return rows


def fetch_treasury_us2y(start_year=None):
    """美国财政部 2 年期收益率 → list[(date, value)]（FRED 兜底）。
    start_year 指定起始年份（增量取当年），None 时从 2015 起全量。"""
    end_year = datetime.now(timezone.utc).year
    rows = []
    for y in range(start_year or 2015, end_year + 1):
        try:
            text = download(TREASURY_CSV_URL % (y, y)).decode('utf-8-sig')
            reader = csv.DictReader(io.StringIO(text))
            for row in reader:
                d = row.get('Date') or row.get('DATE')
                v = row.get('2 Yr') or row.get('2 YR')
                if not d or not v:
                    continue
                try:
                    rows.append((_norm_date(d), float(v)))
                except (ValueError, TypeError):
                    continue
        except Exception as e:
            print('  [WARN] 财政部 %d 年抓取失败: %s' % (y, e))
    if not rows:
        raise RuntimeError('财政部 2Y 解析为空')
    rows.sort()
    print('  Treasury 2Y: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def fetch_nyfed_effr(start='2015-01-01'):
    """纽约联储 EFFR → list[(date, value)]。start 指定起始日（增量）。"""
    end = datetime.now(timezone.utc).date().isoformat()
    text = download(NYFED_EFFR_URL % (start, end)).decode('utf-8')
    payload = json.loads(text)
    rows = []
    for item in payload.get('refRates') or []:
        try:
            rows.append((_norm_date(item['effectiveDate']), float(item['percentRate'])))
        except (ValueError, TypeError, KeyError):
            continue
    if not rows:
        raise RuntimeError('纽约联储 EFFR 解析为空')
    rows.sort()
    print('  NY Fed EFFR: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def build_us2y_csv():
    """FRED DGS2 为主，美国财政部兜底。增量模式只抓最近窗口并合并本地基线。"""
    base = {} if FULL_SYNC else _load_local_rows('us2y_history.csv')
    start = None if not base else _since()
    try:
        rows = fetch_fred_series('DGS2', start)
    except Exception as e:
        print('  [WARN] FRED DGS2 失败: %s，回退财政部' % e)
        rows = fetch_treasury_us2y(None if not base else int(start[:4]))
    merged = dict(base)
    merged.update(dict(rows))
    return _rows_to_csv(merged.items(), ['date', 'us2y'], '%.3f')


def build_fedfunds_csv():
    """FRED DFF 为主，纽约联储 EFFR 兜底。增量模式只抓最近窗口并合并本地基线。"""
    base = {} if FULL_SYNC else _load_local_rows('fedfunds_history.csv')
    start = None if not base else _since()
    try:
        rows = fetch_fred_series('DFF', start)
    except Exception as e:
        print('  [WARN] FRED DFF 失败: %s，回退纽约联储' % e)
        rows = fetch_nyfed_effr(start or '2015-01-01')
    merged = dict(base)
    merged.update(dict(rows))
    return _rows_to_csv(merged.items(), ['date', 'effr'], '%.3f')


# ============ 信用利差（ICE BofA OAS，美股风险温度计数据链） ============
CREDIT_SERIES = [
    ('hy_oas', 'BAMLH0A0HYM2'),    # 高收益债 OAS（主指标）
    ('bb_oas', 'BAMLH0A1HYBB'),    # BB 级 OAS
    ('bbb_oas', 'BAMLC0A4CBBB'),   # BBB 级 OAS（注意是数字 0，不是字母 O）
    ('ccc_oas', 'BAMLH0A3HYC'),    # CCC 级 OAS
]
# 信用利差保留的起始年份（默认近 10 年）；FRED 自 2026-04 起只提供近 3 年，
# 更早历史用 ALFRED vintage（realtime_start/end）补齐一次
CREDIT_START_YEAR = int(os.environ.get('CREDIT_START_YEAR', '2017'))


def _parse_fred_wide(text, series_map):
    """FRED 宽表 CSV 文本 → dict{date: {col: float}}；缺失值 '.' 跳过。"""
    rows = {}
    for row in csv.DictReader(io.StringIO(text)):
        d = row.get('observation_date') or row.get('DATE') or row.get('date')
        if not d:
            continue
        try:
            d = _norm_date(d)
        except ValueError:
            continue
        rec = rows.setdefault(d, {})
        for name, sid in series_map:
            v = row.get(sid)
            if v in (None, '', '.'):
                continue
            try:
                rec[name] = float(v)
            except (ValueError, TypeError):
                continue
    return dict((d, r) for d, r in rows.items() if r)


def _fetch_fred_graph(series_map, start=None, timeout=45):
    """FRED graph 宽表（一次请求多序列，3 次重试）。"""
    ids = ','.join(sid for _n, sid in series_map)
    url = FRED_CSV_URL % (ids, start or '1996-01-01')
    text = download(url, min_size=500, attempts=3, timeout=timeout).decode('utf-8-sig')
    rows = _parse_fred_wide(text, series_map)
    if not rows:
        raise RuntimeError('graph 宽表解析为空')
    dates = sorted(rows)
    print('  FRED graph: %d 行 (%s ~ %s)' % (len(dates), dates[0], dates[-1]))
    return rows


def _fetch_fred_graph_chunked(series_map, years_back=4):
    """graph 按年分片：单次响应极小，规避全量读超时（FRED 现只提供近 3 年，故只跑最近几年）。"""
    ids = ','.join(sid for _n, sid in series_map)
    end_year = datetime.now(timezone.utc).year
    out = {}
    fails = 0
    for y in range(end_year - years_back, end_year + 1):
        url = (FRED_CSV_URL % (ids, '%d-01-01' % y)) + '&coed=%d-12-31' % y
        try:
            text = download(url, min_size=100, attempts=1, timeout=25).decode('utf-8-sig')
            for d, rec in _parse_fred_wide(text, series_map).items():
                out.setdefault(d, {}).update(rec)
            fails = 0
        except Exception as e:
            fails += 1
            print('  [WARN] FRED %d 年分片失败: %s' % (y, e))
            if fails >= 3:
                print('  [WARN] 连续 3 年分片失败，停止分片拉取')
                break
    if not out:
        raise RuntimeError('graph 分片全部失败')
    dates = sorted(out)
    print('  FRED graph 分片: %d 行 (%s ~ %s)' % (len(dates), dates[0], dates[-1]))
    return out


def _fetch_fred_api_wide(series_map, start=None):
    """FRED 官方 API（需 FRED_API_KEY）：逐序列请求后拼成宽表。"""
    if not FRED_API_KEY:
        raise RuntimeError('未配置 FRED_API_KEY')
    out = {}
    for name, sid in series_map:
        params = {'series_id': sid, 'api_key': FRED_API_KEY, 'file_type': 'json',
                  'observation_start': start or '1996-01-01', 'limit': 100000}
        try:
            r = requests.get(FRED_API_URL, headers=HEADERS, params=params, timeout=45)
            r.raise_for_status()
            obs = (r.json() or {}).get('observations') or []
        except Exception as e:
            # 单序列失败（如代码写错 400）不影响其它序列
            print('  [WARN] FRED API %s 失败（跳过该序列）: %s' % (sid, e))
            continue
        cnt = 0
        for ob in obs:
            v = ob.get('value')
            if v in (None, '', '.'):
                continue
            try:
                out.setdefault(_norm_date(ob['date']), {})[name] = float(v)
            except (ValueError, TypeError, KeyError):
                continue
            cnt += 1
        print('  FRED API %s: %d 行' % (sid, cnt))
    if not out:
        raise RuntimeError('API 返回为空')
    dates = sorted(out)
    print('  FRED API 合并: %d 行 (%s ~ %s)' % (len(dates), dates[0], dates[-1]))
    return out


def _fetch_fred_api_vintage(series_map, vintage_date, start):
    """取某个历史 vintage（ALFRED 机制）的序列，用于补齐 FRED 2026-04 截断前的长历史。"""
    out = {}
    for name, sid in series_map:
        params = {
            'series_id': sid, 'api_key': FRED_API_KEY, 'file_type': 'json',
            'realtime_start': vintage_date, 'realtime_end': vintage_date,
            'observation_start': start or '1996-01-01', 'limit': 100000,
        }
        try:
            r = requests.get(FRED_API_URL, headers=HEADERS, params=params, timeout=45)
            r.raise_for_status()
            obs = (r.json() or {}).get('observations') or []
        except Exception as e:
            print('  [WARN] FRED vintage %s @%s 失败: %s' % (sid, vintage_date, e))
            continue
        cnt = 0
        for ob in obs:
            v = ob.get('value')
            if v in (None, '', '.'):
                continue
            try:
                out.setdefault(_norm_date(ob['date']), {})[name] = float(v)
            except (ValueError, TypeError, KeyError):
                continue
            cnt += 1
        print('  FRED vintage %s @%s: %d 行' % (sid, vintage_date, cnt))
    return out


def fetch_fred_wide(series_map, start=None):
    """FRED 多序列宽表 → dict{date: {col: value}}。
    降级链：配了 FRED_API_KEY 优先走官方 API（Actions 节点上 graph 常读超时）→
    graph 一次请求（3 次重试）→ 首次建仓（无基线）按年分片。"""
    errors = []
    if FRED_API_KEY:
        try:
            return _fetch_fred_api_wide(series_map, start)
        except Exception as e:
            errors.append('api: %s' % e)
            print('  [WARN] FRED API 失败: %s，回退 graph' % e)
    try:
        return _fetch_fred_graph(series_map, start)
    except Exception as e:
        errors.append('graph: %s' % e)
        print('  [WARN] FRED graph 失败: %s' % e)
    if start is None:
        try:
            return _fetch_fred_graph_chunked(series_map)
        except Exception as e:
            errors.append('chunked: %s' % e)
            print('  [WARN] FRED 分片失败: %s' % e)
    raise RuntimeError('FRED 全部失败 → %s' % '；'.join(errors))


def _load_local_wide(path, cols):
    """读取仓库内已有宽表 CSV → dict{date: {col: float}}；文件不存在返回 {}。"""
    if not os.path.exists(path):
        return {}
    out = {}
    with open(path, 'r', encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            d = (row.get('date') or row.get('Date') or '').strip()
            if not d:
                continue
            rec = {}
            for c in cols:
                v = row.get(c)
                if v in (None, '', '.'):
                    continue
                try:
                    rec[c] = float(v)
                except (TypeError, ValueError):
                    continue
            if rec:
                out[_norm_date(d)] = rec
    if out:
        print('  本地基线 %s: %d 行 (%s ~ %s)' % (path, len(out), min(out), max(out)))
    return out


def _parse_fred_txt(text):
    """解析 FRED data/*.txt（表头 + 'YYYY-MM-DD   value' 行）→ dict{date: value}。"""
    out = {}
    for line in (text or '').splitlines():
        m = re.match(r'^\s*(\d{4}-\d{2}-\d{2})\s+(-?\d+(?:\.\d+)?)\s*$', line)
        if not m:
            continue
        out[m.group(1)] = float(m.group(2))
    return out


def _fetch_wayback_credit(series_map, start, cutoff):
    """从 Internet Archive 取 FRED 截断前的归档 CSV/TXT，用于补齐长历史（尽力而为）。"""
    out = {}
    for name, sid in series_map:
        got = {}
        for url in (
            'https://web.archive.org/web/20250901id_/https://fred.stlouisfed.org/data/%s.txt' % sid,
            'https://web.archive.org/web/20250901id_/https://fred.stlouisfed.org/graph/fredgraph.csv?id=%s' % sid,
        ):
            try:
                raw = download(url, min_size=500, attempts=1, timeout=30).decode('utf-8-sig', 'ignore')
            except Exception as e:
                print('  [WARN] Wayback %s 失败: %s' % (sid, e))
                continue
            rows = _parse_fred_txt(raw)
            if not rows:
                wide = _parse_fred_wide(raw, [(name, sid)])
                rows = dict((d, r.get(name)) for d, r in wide.items() if r.get(name) is not None)
            got = dict((d, v) for d, v in rows.items()
                       if v is not None and start <= d < cutoff)
            if got:
                print('  Wayback %s: %d 行（早于 %s，最早 %s）'
                      % (sid, len(got), cutoff, min(got)))
                for d, v in got.items():
                    out.setdefault(d, {})[name] = float(v)
                break
        if not got:
            print('  [WARN] Wayback %s 无可用归档' % sid)
    return out


def _merge_older(merged, src):
    """把 src 中比 merged 最早日期更早的行并进 merged，返回新增行数。"""
    if not src or not merged:
        return 0
    oldest = min(merged)
    added = 0
    for d, rec in src.items():
        if d < oldest:
            merged.setdefault(d, {}).update(rec)
            added += 1
    return added


def build_credit_spread_csv():
    """FRED 多序列 → credit_spread_history.csv（date,hy_oas,bb_oas,bbb_oas,ccc_oas）。
    增量模式只抓最近窗口并合并本地基线；FRED 失败则保留基线原样输出。"""
    cols = [n for n, _sid in CREDIT_SERIES]
    base = {} if FULL_SYNC else _load_local_wide('credit_spread_history.csv', cols)
    start = None if not base else _since()
    merged = dict(base)
    try:
        for d, rec in fetch_fred_wide(CREDIT_SERIES, start).items():
            merged.setdefault(d, {}).update(rec)
    except Exception as e:
        if not merged:
            raise
        print('  [WARN] FRED 信用利差失败: %s，沿用本地基线' % e)

    start_date = '%d-01-01' % CREDIT_START_YEAR
    # FRED 现在连 ALFRED vintage 都只剩近 3 年；先试 vintage，再试 Wayback 归档
    if merged and min(merged) > start_date:
        if FRED_API_KEY:
            added = _merge_older(merged, _fetch_fred_api_vintage(
                CREDIT_SERIES, '2025-12-31', start_date))
            if added:
                print('  历史补齐 @vintage 2025-12-31: +%d 行（最早 %s）'
                      % (added, min(merged)))
        if min(merged) > start_date:
            added = _merge_older(merged, _fetch_wayback_credit(
                CREDIT_SERIES, start_date, min(merged)))
            if added:
                print('  历史补齐 @Wayback: +%d 行（最早 %s）' % (added, min(merged)))
        if min(merged) > start_date:
            print('  [INFO] 未能补到 %s：FRED/ALFRED 已截断，Wayback 无可用归档；'
                  '当前最早 %s' % (start_date, min(merged)))
    if merged:
        merged = dict((d, r) for d, r in merged.items() if d >= start_date)
    if not merged:
        raise RuntimeError('无可用数据（起始年 %d）' % CREDIT_START_YEAR)

    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(['date'] + cols)
    for d in sorted(merged):
        rec = merged[d]
        w.writerow([d] + [('%.3f' % rec[n]) if n in rec else '' for n in cols])
    content = buf.getvalue().encode('utf-8')
    print('  信用利差合并完成: %d 行 (%s ~ %s)' % (len(merged), min(merged), max(merged)))
    return content


# ============ Gitee 推送 ============
def _gitee_request(method, url, attempts=4, **kwargs):
    """Gitee 请求重试：DNS/连接抖动与 5xx 按 attempts 退避重试（Actions 节点偶发解析失败）。
    5xx 多为整仓限流，退避步长取 8s（原 3s 扛不过限流窗口）。"""
    last_err = None
    for i in range(max(1, attempts)):
        try:
            r = requests.request(method, url, **kwargs)
            if r.status_code >= 500:
                raise requests.HTTPError('HTTP %d: %s' % (r.status_code, url))
            return r
        except Exception as e:
            last_err = e
            if i + 1 < attempts:
                time.sleep(8 * (i + 1))
    raise last_err


def gitee_get_sha(path):
    """读取 Gitee 上已有文件的 sha 和内容；文件不存在返回 (None, None)"""
    r = _gitee_request('GET', GITEE_API.format(path=path),
                       params={'ref': GITEE_BRANCH}, timeout=30)
    if r.status_code == 404:
        return None, None
    r.raise_for_status()
    data = r.json()
    # Gitee 对不存在的文件路径返回 200 + 空数组（而非 404），此时按“文件不存在”处理
    if not isinstance(data, dict):
        return None, None
    remote_b64 = (data.get('content') or '').replace('\n', '')
    return data.get('sha'), remote_b64


def gitee_push(path, content_bytes):
    """推送单个文件到 Gitee；内容未变化则跳过。返回状态字符串。
    每个文件前节流 2s：Gitee 对短时间密集的 contents 调用会整仓返回 5xx。"""
    time.sleep(2)
    sha, remote_b64 = gitee_get_sha(path)
    local_b64 = base64.b64encode(content_bytes).decode('ascii')

    if remote_b64 is not None and remote_b64 == local_b64:
        return 'UNCHANGED'

    payload = {
        'access_token': GITEE_TOKEN,
        'content': local_b64,
        'message': 'sync %s' % path,
        'branch': GITEE_BRANCH,
    }
    if sha:
        payload['sha'] = sha
        r = _gitee_request('PUT', GITEE_API.format(path=path), json=payload, timeout=60)
    else:
        r = _gitee_request('POST', GITEE_API.format(path=path), json=payload, timeout=60)
    r.raise_for_status()
    return 'UPDATED' if sha else 'CREATED'


def _sync_one(name, builder, label, failed, extra_hint=None):
    """构建 → 写本地基线 → 推送 Gitee；单个文件失败只记录，不中断后续文件。"""
    try:
        content = builder()
        with open(name, 'wb') as f:
            f.write(content)
        status = gitee_push(name, content)
        print('[%s] %s ← %s (%d bytes)' % (status, name, label, len(content)))
        return True
    except Exception as e:
        failed.append((name, e))
        print('[FAILED] %s: %s' % (name, e))
        if extra_hint:
            print('         %s' % extra_hint)
        return False


# ---------------------------------------------------------------- 宏观长历史
# FRED 自 2026-04 起对 ICE BofA OAS 做了追溯性截断（连 ALFRED vintage 也只剩近 3 年），
# 因此 credit_spread_history.csv 无法回溯到 2008。BAA10Y 不属于 ICE OAS 序列，
# 有 1986 年至今完整历史，用它可以绕开该限制，是信用因子的长期替代口径。
MACRO_START = os.environ.get('MACRO_START_DATE', '1986-01-01')
VALUATION_START = os.environ.get('VALUATION_START_DATE', '1971-01-29')
MULTPL_CAPE_URL = 'https://www.multpl.com/shiller-pe/table/by-month'
# 耶鲁 Shiller 官方 ie_data.xls（shillerdata.com 的 CDN 直链，Actions 可达）
YALE_XLS_URL = ('https://img1.wsimg.com/blobby/go/'
                'e5e77e0b-59d1-44d9-ab25-4763ac982e53/downloads/ie_data.xls')


def _fetch_macro_series(series_id, start):
    """仅本扩展模块使用：API 优先、graph 兜底的单序列取数。
    刻意不复用 fetch_fred_series，避免改动既有序列（us2y / fedfunds）的取数路径。"""
    if FRED_API_KEY:
        try:
            wide = _fetch_fred_api_wide([('v', series_id)], start)
            rows = sorted((d, r['v']) for d, r in wide.items() if r.get('v') is not None)
            if rows:
                print('  FRED %s (API): %d 行 (%s ~ %s)'
                      % (series_id, len(rows), rows[0][0], rows[-1][0]))
                return rows
            raise RuntimeError('API 返回为空')
        except Exception as e:
            print('  [WARN] FRED API %s 失败: %s，回退 graph' % (series_id, e))
    return fetch_fred_series(series_id, start)


def _macro_start(full_start):
    """增量窗口起点；SYNC_FULL=1 或每周一时全量重建（与 VIX 的每周校准同一思路）。"""
    if FULL_SYNC or datetime.now(timezone.utc).weekday() == 0:
        return full_start
    return _since(INCR_WINDOW_DAYS)


def _load_wide(path, ncol):
    """读本地宽表基线 → {date: [v1..vN]}；空串原样保留，不填补。"""
    out = {}
    if not os.path.exists(path):
        return out
    try:
        with open(path, newline='', encoding='utf-8') as f:
            rd = csv.reader(f)
            next(rd, None)
            for row in rd:
                if not row or not row[0]:
                    continue
                out[_norm_date(row[0])] = (row[1:] + [''] * ncol)[:ncol]
    except Exception as e:
        print('  [WARN] 读取基线 %s 失败: %s' % (path, e))
    return out


def _merge_wide(path, series, header, ncol, fmt='%.3f'):
    """series: {列名: [(date, float)]}；与本地基线按日期合并，新抓值覆盖同日旧值。
    某日若所有列都为空则丢弃，避免产生空行。"""
    base = _load_wide(path, ncol)
    for i, col in enumerate(header[1:]):
        for d, v in series.get(col, []):
            base.setdefault(d, [''] * ncol)[i] = fmt % v
    buf = io.StringIO()
    w = csv.writer(buf)
    w.writerow(header)
    kept = 0
    for d in sorted(base):
        if not any(x != '' for x in base[d]):
            continue
        w.writerow([d] + base[d])
        kept += 1
    print('  %s: %d 行 (%.1f KB)' % (path, kept, len(buf.getvalue()) / 1024.0))
    return buf.getvalue().encode('utf-8')


def build_treasury_csv():
    """10Y / 2Y / 10Y-2Y / BAA10Y 日频，默认 1986 起（BAA10Y 最早可得）。"""
    start = _macro_start(MACRO_START)
    print('  [treasury] 抓取起点 %s' % start)
    got = {}
    for col, sid in (('us10y', 'DGS10'), ('us2y', 'DGS2'),
                     ('t10y2y', 'T10Y2Y'), ('baa10y', 'BAA10Y')):
        try:
            got[col] = _fetch_macro_series(sid, start)
        except Exception as e:
            print('  [WARN] FRED %s 失败: %s' % (sid, e))
            got[col] = []
    if not any(got.values()):
        raise RuntimeError('treasury 四个序列全部抓取失败')
    if not got['t10y2y'] and got['us10y'] and got['us2y']:
        d10, d2 = dict(got['us10y']), dict(got['us2y'])
        got['t10y2y'] = sorted((d, d10[d] - d2[d]) for d in d10.keys() & d2.keys())
        print('  T10Y2Y 由 10Y-2Y 自算: %d 行' % len(got['t10y2y']))
    return _merge_wide('treasury_history.csv', got,
                       ['date', 'us10y', 'us2y', 't10y2y', 'baa10y'], 4)


def _fetch_multpl_cape():
    """Multpl 席勒 CAPE 月度表 → [(date, value)]；纯正则解析，不引入新依赖。"""
    html = download(MULTPL_CAPE_URL, min_size=5000, attempts=2, timeout=60)
    html = html.decode('utf-8', 'ignore')
    rows = []
    for m in re.finditer(
            r'([A-Z][a-z]{2})\s+(\d{1,2}),\s*(\d{4})</td>\s*<td[^>]*>\s*([\d.,]+)', html):
        try:
            d = datetime.strptime('%s %s %s' % m.group(1, 2, 3), '%b %d %Y').date().isoformat()
            rows.append((d, float(m.group(4).replace(',', ''))))
        except ValueError:
            continue
    if not rows:
        raise RuntimeError('Multpl CAPE 解析为空')
    rows.sort()
    print('  CAPE: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def _fetch_yale():
    """耶鲁 Shiller ie_data.xls → {'cape': [...], 'sp': [...]}。
    CAPE 在第 13 列（索引 12），日期为 '1871.01' 十进制年月。"""
    import tempfile
    import bisect  # noqa: F401
    try:
        import xlrd
    except ImportError:
        raise RuntimeError('缺少 xlrd（workflow 需 pip install xlrd）')
    raw = download(YALE_XLS_URL, min_size=100000, attempts=2, timeout=120)
    fd, tmp = tempfile.mkstemp(suffix='.xls')
    try:
        with os.fdopen(fd, 'wb') as f:
            f.write(raw)
        wb = xlrd.open_workbook(tmp)
        # 第 1 个 sheet 是封面（1×1），数据在名为 Data 的 sheet（通常是最后一个）
        names = [wb.sheet_by_index(i).name for i in range(wb.nsheets)]
        sh = wb.sheet_by_name('Data') if 'Data' in names else wb.sheet_by_index(wb.nsheets - 1)
        cape, sp = [], []
        for i in range(8, sh.nrows):          # 前 8 行为表头
            dv = sh.cell_value(i, 0)
            try:
                y = int(float(dv))
                m = int(round((float(dv) - y) * 100))
            except (ValueError, TypeError):
                continue
            if not (1 <= m <= 12):
                continue
            d = '%04d-%02d-01' % (y, m)
            for col, box in ((12, cape), (1, sp)):
                try:
                    box.append((d, float(sh.cell_value(i, col))))
                except (ValueError, TypeError):
                    pass                        # 'NA' 等直接跳过
        if not cape:
            raise RuntimeError('Yale CAPE 解析为空')
        print('  Yale: CAPE %d 行 (%s ~ %s)，S&P %d 行'
              % (len(cape), cape[0][0], cape[-1][0], len(sp)))
        return {'cape': cape, 'sp': sp}
    finally:
        try:
            os.unlink(tmp)
        except OSError:
            pass


def build_cape_csv():
    """席勒 CAPE 月度（估值因子）。耶鲁 xls 为主源，Multpl 备用，最后沿用基线。"""
    try:
        rows = _fetch_yale()['cape']
    except Exception as e:
        print('  [WARN] Yale CAPE 失败: %s，尝试 Multpl' % e)
        try:
            rows = _fetch_multpl_cape()
        except Exception as e2:
            base = _load_wide('cape_history.csv', 1)
            if not base:
                raise
            print('  [WARN] Multpl 亦失败: %s，沿用本地基线' % e2)
            rows = [(d, float(v[0])) for d, v in base.items() if v and v[0]]
    return _merge_wide('cape_history.csv', {'value': rows}, ['date', 'value'], 1, fmt='%.2f')


def build_buffett_csv():
    """巴菲特指标代理 = S&P500(耶鲁月度) / GDP(季度, 取不晚于当月最近一期) × 100。
    注意：FRED 的 WILL5000IND/WILL5000PR 已于 2024 年下架（返回 400），真实总市值
    序列不再可得。此处退化为指数口径，仅供横向分位比较，绝对水平不可与官方
    巴菲特指标直接对照。"""
    import bisect
    y = _fetch_yale()
    gdp = dict(_fetch_macro_series('GDP', VALUATION_START))
    gdates = sorted(gdp)
    if not gdates:
        raise RuntimeError('GDP 序列为空')
    rows = []
    for d, v in y['sp']:
        j = bisect.bisect_right(gdates, d) - 1
        if j < 0:
            continue
        g = gdp[gdates[j]]
        if not g:
            continue
        rows.append((d, v / g * 100.0))
    if not rows:
        raise RuntimeError('巴菲特代理序列为空')
    print('  巴菲特代理: %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return _merge_wide('buffett_proxy.csv', {'value': rows},
                       ['date', 'value'], 1, fmt='%.4f')


def build_gdp_csv():
    """名义 GDP 季度 —— 巴菲特指标的分母。季频序列变动慢，仅在周一/全量时刷新。"""
    if not (FULL_SYNC or datetime.now(timezone.utc).weekday() == 0) \
            and os.path.exists('gdp_history.csv'):
        return _merge_wide('gdp_history.csv', {}, ['date', 'value'], 1, fmt='%.2f')
    rows = _fetch_macro_series('GDP', VALUATION_START)
    return _merge_wide('gdp_history.csv', {'value': rows}, ['date', 'value'], 1, fmt='%.2f')


def _stooq_spx(start):
    """Stooq ^SPX 日线（约 1927 年起，免费无 key）。start 为 None 时取全量。"""
    url = 'https://stooq.com/q/d/l/?s=%5Espx&i=d'
    if start:
        url += '&d1=%s&d2=%s' % (start.replace('-', ''),
                                 datetime.now(timezone.utc).strftime('%Y%m%d'))
    raw = download(url, min_size=200, attempts=2, timeout=60).decode('utf-8-sig', 'ignore')
    rows = []
    for line in raw.splitlines():
        p = [x.strip() for x in line.split(',')]
        if len(p) < 5 or p[0].lower() == 'date':
            continue
        try:
            rows.append((_norm_date(p[0]), float(p[4])))   # 第 5 列为收盘
        except (ValueError, TypeError):
            continue
    if not rows:
        raise RuntimeError('Stooq ^SPX 解析为空（可能触发每日次数限制）')
    rows.sort()
    print('  SPX (Stooq): %d 行 (%s ~ %s)' % (len(rows), rows[0][0], rows[-1][0]))
    return rows


def build_sp500_csv():
    """标普 500 日线 —— UCM 趋势与乖离因子（20% 权重）。
    主源 Stooq（长历史），失败回退 FRED SP500（仅近 10 年，靠基线合并不丢历史）。"""
    start = _macro_start(VALUATION_START)
    try:
        rows = _stooq_spx(start)
    except Exception as e:
        print('  [WARN] Stooq ^SPX 失败: %s，回退 FRED SP500（近 10 年）' % e)
        rows = _fetch_macro_series('SP500', start)
    return _merge_wide('sp500_history.csv', {'value': rows}, ['date', 'value'], 1, fmt='%.2f')


def main():
    failed = []
    _sync_one('fear-greed.csv', build_fear_greed_csv, 'CNN API', failed)
    _sync_one('vix_history.csv', build_vix_csv, 'VIX 多源合并', failed)
    _sync_one('gold_history.csv', build_gold_csv, 'Yahoo GC=F + Sina GC', failed)
    _sync_one('us2y_history.csv', build_us2y_csv, 'FRED DGS2', failed)
    _sync_one('fedfunds_history.csv', build_fedfunds_csv, 'FRED DFF', failed)
    _sync_one('credit_spread_history.csv', build_credit_spread_csv, 'FRED BAML OAS', failed,
              extra_hint='排查：FRED 读超时可在 GitHub Secret 配 FRED_API_KEY（免费）走官方 API 通道')
    _sync_one('treasury_history.csv', build_treasury_csv, 'FRED DGS10/DGS2/T10Y2Y/BAA10Y', failed,
              extra_hint='BAA10Y 有 1986 起完整历史，不受 ICE OAS 三年截断影响')
    _sync_one('cape_history.csv', build_cape_csv, 'Multpl 席勒 CAPE', failed,
              extra_hint='Multpl 若被反爬，可改走耶鲁 ie_data.xls（需 xlrd）')
    _sync_one('buffett_proxy.csv', build_buffett_csv, 'Yale S&P / FRED GDP', failed,
              extra_hint='WILL5000IND 已被 FRED 下架，改用指数/GDP 代理（仅分位可比）')
    _sync_one('gdp_history.csv', build_gdp_csv, 'FRED GDP（季度）', failed)
    if os.environ.get('ENABLE_SP500', '1') == '1':
        _sync_one('sp500_history.csv', build_sp500_csv, 'Stooq ^SPX + FRED SP500', failed,
                  extra_hint='Stooq 有每日次数限制；失败可临时设 ENABLE_SP500=0 关闭')

    total = 11
    if not failed:
        print('全部 %d 个文件同步完成' % total)
        sys.exit(0)
    names = '、'.join(n for n, _e in failed)
    if len(failed) >= total:
        print('::error title=数据同步全部失败::%s' % names)
        sys.exit(1)
    # 部分失败只告警：其余文件已正常推送，本地基线仍会被 Keep fork active 步骤提交
    print('::warning title=数据同步部分失败::%s（其余 %d 个已同步）'
          % (names, total - len(failed)))
    sys.exit(0)


if __name__ == '__main__':
    main()
