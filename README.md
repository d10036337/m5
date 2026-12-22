# 台指期 Tradovate 看盤介面 m5

可獨立運行的單一 `index.html` 頁面（無後端、無資料庫），GitHub Pages 服務：https://d10036337.github.io/m5/

- 歷史資料：2011-01-03 至 2026-12-18，共 3,912 個交易日，來自 GitHub 備份 `b10036337/m4`（不使用 Drive）。
- 核心資料與最近 60 個交易日 tick 已內嵌，開啟即可顯示日K／60分／5分／1分、看盤／逐筆回測、指標、B交易明細與策略面板。
- 更早日期的 tick 會即時從 GitHub 備援來源下載。

## 自動更新（v16 起）

GitHub Actions（`.github/workflows/update-data.yml`）台北時間 05:40（夜盤後）與 17:10（日盤後）執行 `scripts/update-data.mjs`，抓期交所官方「前30個交易日期貨每筆成交資料」`Daily_YYYY_MM_DD.zip`，口徑對齊原版 m4（TX 近月最小到期、夜盤歸次一交易日），產生：

- `data/update.json`：新交易日的日K／60分K／近60日5分K、catalog、嚴格版 MAXMA-200 延伸交易（由 2026-12-18 種子逐 tick 重算）。
- `data/tick/YYYY-MM-DD.bin.gz.b64`：逐日 tick（gzip columnar varints，與內嵌格式相同）。

頁面同源 fetch `data/update.json` 合併顯示；載入失敗時維持內嵌資料至 2026-12-18。抓不到／休市／無新資料時不產生 commit。期交所只保留約 30 個交易日，Actions 若停超過約 40 日曆天，缺口無法自動補回。

限制：B v11 交易明細與策略面板仍為 2026-12-18 快照，未隨自動更新延伸；嚴格版 MAXMA-200 標記會延伸。
