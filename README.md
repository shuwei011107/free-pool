# 免费节点池（GitHub Actions 自动维护）

每天北京 02:00 从 7 个公开源拉节点 → 过滤 → 去重 → 用 mihomo 真测（generate_204，5 秒超时）→ 通过节点查**出口 IP** 分国家、家宽/机房 → 并入池。
每小时（xx:17）把池里所有节点再测一遍：连续 3 次超时剔除；每个节点保留最近 48 次结果，用来挑「稳定节点」。

## 用法

1. 新建一个**公开**仓库，把本目录全部文件放进去（含 `.github/workflows/pool.yml`）。
2. 仓库 Settings → Actions → General → Workflow permissions 选 **Read and write**。
3. Actions 页手动点一次 `free-pool` → Run workflow（mode 选 both），以后自动跑。

## 订阅链接（填进 MiSub，把 `<用户>/<仓库>` 换成你的）

| 内容 | 链接 |
|---|---|
| 稳定节点（满 48 小时、成功率 ≥95%、延迟中位数 ≤800ms，名称前缀「稳定\|」） | `https://raw.githubusercontent.com/<用户>/<仓库>/main/output/stable.yaml` |
| 只要家宽 | `https://raw.githubusercontent.com/<用户>/<仓库>/main/output/home.yaml` |
| 只要机房 | `https://raw.githubusercontent.com/<用户>/<仓库>/main/output/dc.yaml` |
| 全部 | `https://raw.githubusercontent.com/<用户>/<仓库>/main/output/all.yaml` |
| 某个国家（ISO 两位码，如 JP/US/HK/TW） | `https://raw.githubusercontent.com/<用户>/<仓库>/main/output/country/JP.yaml` |
| 统计 | `https://raw.githubusercontent.com/<用户>/<仓库>/main/output/summary.json` |

都是 Clash 格式，只有 `proxies:`。节点名：`🇯🇵 日本-家宽-01`；`?` 结尾 = 没拿到出口 IP，按入口 IP 猜的；`-移动` = 移动网络出口。
稳定节点刚开始是空的，要等节点在池里待满 48 小时（且每小时检查跑满 48 次）才会出现。

## 可调参数（`freepool.py` 顶部）

`KEEP_MAX=500` 总数上限（家宽不受挤）· `MIN_ALIVE=20` 活的少于此数视为网络问题不覆盖 · `FAIL_DROP=3` · `HIST_LEN=48` ·
`STABLE_MIN_HOURS=48` · `STABLE_MIN_RATE=0.95` · `STABLE_MAX_MEDIAN=800` · `DC_WORDS` 机房 ISP 关键词。

## 注意

- 测活在 GitHub 的美国机房里做，**国内直连能不能用不保证**；拿到后在自己客户端里再测一次。
- 家宽判断靠 ip-api.com 的 hosting/proxy/mobile 标记 + ISP 关键词，会有误判。
- 公开仓库 60 天没有活动 GitHub 会停掉定时任务；本 workflow 每小时有提交，并在最后调用 enable 接口续命。若还是被停，到 Actions 页手动 Enable。
- 节点来自公开源，安全性未知，别用来登录重要账号。

本地运行：`pip install pyyaml`，下载 mihomo，`MIHOMO=./mihomo python freepool.py daily` / `hourly` / `render`；离线测试 `python tests/test_logic.py`。
