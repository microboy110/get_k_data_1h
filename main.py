import asyncio
import httpx
import pandas as pd
import numpy as np
import os, time
import math
import json
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import HTMLResponse
from fastapi.middleware.cors import CORSMiddleware

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

sem = asyncio.Semaphore(30) 

# --- 全局标的管理类 ---
class SymbolManager:
    def __init__(self):
        self.active_symbols = []
        self.symbol_info = {}  # 存储 symbol -> {openTime, last_update_time}
        self.update_interval = 3600  # 1小时更新一次

    async def update_symbols_loop(self):
        """后台定时扫描任务"""
        while True:
            try:
                print("正在执行 [方案二 + 防异常值优化] 扫描...")
                url = "https://fapi.binance.com/fapi/v1/ticker/24hr"
                async with httpx.AsyncClient() as client:
                    resp = await client.get(url, timeout=10.0)
                    if resp.status_code == 200:
                        data = resp.json()
                        df = pd.DataFrame(data)
                        
                        # 1. 基础过滤：仅限 USDT 永续合约
                        df = df[df['symbol'].str.endswith('USDT')]
                        
                        # 时间过滤逻辑
                        current_ms = int(time.time() * 1000)
                        twenty_four_hours_ago = current_ms - 86400000 - 600000
                        df['openTime'] = pd.to_numeric(df['openTime'])
                        df = df[df['openTime'] >= twenty_four_hours_ago]

                        # 数值化
                        df['quoteVolume'] = pd.to_numeric(df['quoteVolume'])
                        df['high'] = pd.to_numeric(df['highPrice'])
                        df['low'] = pd.to_numeric(df['lowPrice'])
                        df['amplitude'] = (df['high'] - df['low']) / df['low']

                        if not df.empty:
                            # --- 异常值优化 A：成交额对数化 ---
                            # 加密货币成交额差距极大（BTC vs 小币），Log化能让分布更均匀
                            df['processed_vol'] = np.log1p(df['quoteVolume'])

                            # --- 异常值优化 B：百分位盖帽法 (Clipping) ---
                            # 限制在 1% 到 99% 分位数之间，剔除极端插针或流动性瞬间缺失的干扰
                            for col in ['processed_vol', 'amplitude']:
                                lower_bound = df[col].quantile(0.01)
                                upper_bound = df[col].quantile(0.99)
                                df[col] = df[col].clip(lower_bound, upper_bound)

                            # --- 归一化函数 ---
                            def normalize(series):
                                s_min = series.min()
                                s_max = series.max()
                                if s_max <= s_min:
                                    return 0
                                return (series - s_min) / (s_max - s_min)

                            # 执行归一化
                            df['norm_vol'] = normalize(df['processed_vol'])
                            df['norm_amp'] = normalize(df['amplitude'])

                            # --- 综合评分：0.3 额 / 0.7 振 ---
                            df['score'] = (df['norm_vol'] * 0.3) + (df['norm_amp'] * 0.7)

                            # 排序取前 80
                            df = df.sort_values(by='score', ascending=False).head(80)
                        
                        new_symbols = df['symbol'].tolist()
                        self.active_symbols = new_symbols
                        for _, row in df.iterrows():
                            self.symbol_info[row['symbol']] = {
                                'openTime': row['openTime'],
                                'last_update_time': current_ms
                            }

                        print(f"扫描完成！当前综合评分最高标的：{new_symbols[:5]}")
            except Exception as e:
                print(f"扫描标的出错: {e}")
            
            await asyncio.sleep(self.update_interval)

symbol_manager = SymbolManager()

# --- 共享数据缓存 ---
# 后台任务每 60 秒抓一次全量数据并序列化，所有 WS 连接共用同一份，
# 新连接直接发送缓存，不再各自重新抓取。
class DataCache:
    def __init__(self):
        self.init_json = None       # 全量 INIT 的 JSON 文本
        self.init_by_symbol = {}    # symbol -> 该币的 INIT 字典（给中途新增的币用）
        self.update_json = None     # 最近 2 根的 UPDATE JSON 文本
        self.symbols = set()        # 本轮的 symbol 集合
        self.version = 0
        self.updated_at = 0.0
        self.cond = asyncio.Condition()

    async def publish(self, init_payload):
        """用一轮完整抓取结果刷新缓存。init_payload 即原来要 send_json 的数组。"""
        update_payload = [
            {"symbol": r["symbol"], "type": "UPDATE", "data": r["data"][-2:]}
            for r in init_payload
        ]
        init_json = json.dumps(init_payload, separators=(",", ":"), ensure_ascii=False)
        update_json = json.dumps(update_payload, separators=(",", ":"), ensure_ascii=False)
        async with self.cond:
            self.init_json = init_json
            self.update_json = update_json
            self.init_by_symbol = {r["symbol"]: r for r in init_payload}
            self.symbols = {r["symbol"] for r in init_payload}
            self.updated_at = time.time()
            self.version += 1
            self.cond.notify_all()

    async def wait_next(self, version):
        async with self.cond:
            await self.cond.wait_for(lambda: self.version > version)
            return self.version

    async def wait_ready(self, timeout=180.0):
        waited = 0.0
        while self.init_json is None:
            await asyncio.sleep(0.5)
            waited += 0.5
            if waited > timeout:
                return False
        return True


data_cache = DataCache()


async def refresh_cache_loop():
    """后台定时刷新共享缓存，失败时沿用上一轮数据。"""
    while True:
        started = time.time()
        try:
            symbols = symbol_manager.active_symbols
            if not symbols:
                await asyncio.sleep(2)
                continue
            results = await asyncio.gather(*[fetch_binance_data(s, True) for s in symbols])
            valid = [r for r in results if r]
            if valid:
                await data_cache.publish(valid)
                print(f"[CACHE] 已刷新 {len(valid)} 个标的, 耗时 {time.time() - started:.1f}s")
            else:
                print("[CACHE] 本轮无有效数据，沿用上一轮缓存")
        except Exception as e:
            print(f"[CACHE] 刷新失败，沿用上一轮缓存: {type(e).__name__}: {e}")
        await asyncio.sleep(max(5.0, 60.0 - (time.time() - started)))


@app.on_event("startup")
async def startup_event():
    # 启动时立即运行一次扫描，并开启后台循环
    asyncio.create_task(symbol_manager.update_symbols_loop())
    asyncio.create_task(refresh_cache_loop())

# --- 辅助工具 ---
def clean_val(val):
    if val is None or (isinstance(val, float) and (math.isnan(val) or math.isinf(val))):
        return None
    return float(val)

async def get_data(client, url, params, label):
    async with sem:
        try:
            resp = await client.get(url, params=params, timeout=5.0)
            if resp.status_code == 200:
                return resp.json()
        except Exception as e:
            pass
        return []

# --- 策略核心逻辑 ---
async def fetch_binance_data(symbol: str, is_init=False):
    fapi = "https://fapi.binance.com"
    data_api = "https://fapi.binance.com/futures/data" # 1. 启用 data_api

    async with httpx.AsyncClient() as client:
        # 2. 并行请求 K线 和 持仓数据
        tasks = [
            get_data(client, f"{fapi}/fapi/v1/klines", {"symbol": symbol, "interval": "1h", "limit": 200}, "K线"),
            get_data(client, f"{data_api}/openInterestHist", {"symbol": symbol, "period": "1h", "limit": 200}, "持仓")
        ]
        klines_raw, oi_raw = await asyncio.gather(*tasks)

        if not klines_raw or len(klines_raw) < 90:
            print(f"[INFO] Not enough data for {symbol}: {len(klines_raw)} klines, skipping...")
            return None

        # 3. 处理 K 线数据
        df = pd.DataFrame(klines_raw).iloc[:, :6]
        df.columns = ['ts', 'open', 'high', 'low', 'close', 'vol']
        df = df.apply(pd.to_numeric)
        df = df.sort_values('ts') # merge_asof 必须排序

        # 4. 处理持仓数据并使用 merge_asof 对齐
        df_oi = pd.DataFrame(oi_raw)
        if not df_oi.empty:
            # 提取 timestamp 和 sumOpenInterest
            df_oi = df_oi[['timestamp', 'sumOpenInterest']].apply(pd.to_numeric)
            df_oi.rename(columns={'timestamp': 'ts', 'sumOpenInterest': 'oi'}, inplace=True)
            df_oi = df_oi.sort_values('ts')

            # 核心对齐逻辑：寻找 <= K线时间戳的最接近持仓记录
            # tolerance=900000 表示允许持仓数据滞后最多 15 分钟
            df = pd.merge_asof(df, df_oi, on='ts', direction='backward', tolerance=900000)
            df['oi'] = df['oi'].ffill() # 缺失值前向填充
        else:
            df['oi'] = 0

        # --- 以下保持原有的指标计算逻辑 ---
        df['ema7'] = df['close'].ewm(span=7, adjust=False).mean()
        df['ema14'] = df['close'].ewm(span=14, adjust=False).mean()
        df['ema21'] = df['close'].ewm(span=21, adjust=False).mean()

        df['ema7_slope'] = df['ema7'] - df['ema7'].shift(3)
        df['ema14_slope'] = df['ema14'] - df['ema14'].shift(3)
        df['ema21_slope'] = df['ema21'] - df['ema21'].shift(3)
        slope_consistency = (df['ema7_slope'] > 0) & (df['ema14_slope'] > 0) & (df['ema21_slope'] > 0)

		# 动态阈值 (ATR)
        tr = pd.concat([(df['high'] - df['low']), (df['high'] - df['close'].shift()).abs(), (df['low'] - df['close'].shift()).abs()], axis=1).max(axis=1)
        atr = tr.rolling(14).mean()
        dynamic_threshold = atr / df['close'] * 0.3
		
		# 排列判断
        spacing_7_14 = (df['ema7'] - df['ema14']).abs() / df['close']
        bullish = (df['close'] > df['ema7']) & (df['ema7'] > df['ema14']) & (df['ema14'] > df['ema21'])
		
		# 成交量确认
        vol_ratio = df['vol'] / df['vol'].rolling(14).mean()
		
		# --- 新增策略条件：当前收盘价 > 前三根K线最高价 ---
        df['prev3_max_high'] = df['high'].shift(1).rolling(window=3).max()
        df['close_gt_prev3_high'] = df['close'] > df['prev3_max_high']		

		# --- 信号生成：同一个波段只触发一次 ---
        raw_condition = (bullish) & (slope_consistency) & (spacing_7_14 > dynamic_threshold) & (vol_ratio > 1.2)& (df['close_gt_prev3_high'])
        df['is_entry'] = raw_condition & (~raw_condition.shift(1).fillna(False).infer_objects())

        def format_row(idx):
            if idx < 0 or idx >= len(df): return None
            row = df.iloc[idx]
            return {
                "time": int(row['ts'] / 1000), # 这里的 time 也是持仓数据的 timestamp
                "open": clean_val(row['open']),
                "high": clean_val(row['high']),
                "low": clean_val(row['low']),
                "close": clean_val(row['close']),
                "is_entry": bool(row['is_entry']),
                "metrics": {
                    "ema7": clean_val(row.get('ema7')),
                    "ema14": clean_val(row.get('ema14')),
                    "ema21": clean_val(row.get('ema21')),
                    "vol": clean_val(row.get('vol')),
                    "oi": clean_val(row.get('oi')) # 5. 将持仓数据返回给前端
                }
            }

        if is_init:
            return {"symbol": symbol, "type": "INIT", "data": [format_row(i) for i in range(len(df)) if format_row(i)]}
        else:
            return {"symbol": symbol, "type": "UPDATE", "data": [format_row(len(df)-2), format_row(len(df)-1)]}

# --- WebSocket 路由 ---
@app.websocket("/ws/strategy")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    try:
        # 等后台缓存就绪（服务刚启动、第一轮抓取还没完成时会稍等）
        if not await data_cache.wait_ready():
            await websocket.close(code=1013)
            return

        sent_version = data_cache.version
        sent_symbols = set(data_cache.symbols)

        # 💥 直接推送缓存中的全量 INIT，不再当场抓取
        await websocket.send_text(data_cache.init_json)

        while True:
            sent_version = await data_cache.wait_next(sent_version)

            # 🔥 中途新增的标的：补发该币的 INIT（数据不足的币不会进缓存）
            added = data_cache.symbols - sent_symbols
            if added:
                added_payload = [data_cache.init_by_symbol[s] for s in added if s in data_cache.init_by_symbol]
                if added_payload:
                    print(f"[INFO] 新增监控symbol: {[r['symbol'] for r in added_payload]}")
                    await websocket.send_json(added_payload)
                    sent_symbols |= {r["symbol"] for r in added_payload}

            # 🔄 推送所有当前标的的 UPDATE（最近 2 根）
            if data_cache.update_json:
                await websocket.send_text(data_cache.update_json)

            # 已被移出监控的标的不再跟踪
            sent_symbols &= data_cache.symbols

    except WebSocketDisconnect:
        pass
    except Exception as e:
        print(f"WS Error: {type(e).__name__}: {e}")

@app.get("/")
async def get_index():
    return HTMLResponse("<h1>Hello World!</h1>")

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=int(os.environ.get("PORT", 8080)),ws_ping_interval=30,ws_ping_timeout=600)
