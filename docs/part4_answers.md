# Part 4 — Analytical Task

All figures from the final aggregated table `tz_nvs.marketing_funnel_agg` and source tables in the local Docker ClickHouse.

---

## Task 1 — Funnel drop-off

Unique subjects per step (device_id fallback for missing/`undefined` user_id):

| Step | Users | % of previous |
|---|---:|---:|
| landing_page | 299,864 | — |
| start_quiz | 125,867 | **42.0%** |
| email_page | 64,936 | 51.6% |
| email_submitted | 53,091 | 81.8% |
| selling_page | 50,254 | 94.7% |
| paywall_page | 16,747 | **33.3%** |
| purchase_intent | 8,436 | 50.4% |
| subscribe | 7,136 | 84.6% |

**Largest absolute drop:** landing → start_quiz loses **173,997 users (58%)** — over half the traffic never engages with the quiz.

**Largest relative drop:** selling_page → paywall retains only **33.3%** — two-thirds vanish at the paywall step.

**One possible reason (paywall drop):** the paywall is the first moment price is revealed. Users completing a quiz and reading a selling page are still in "free evaluation" mode; hitting an explicit price wall triggers exit, especially if the price/framing doesn't match the quiz-personalized expectation set up earlier. Note the *next* step (purchase_intent 50.4%) filters for users already past that shock — so the funnel's psychology, not tracking, is the likely cause. For landing→quiz, likely cause is traffic quality / slow page or an unclear quiz entry point.

---

## Task 2 — Top 5 adset/ad by `ltv - spend`

Filter: `landing_users >= 100 AND spend > 0`, aggregated across dates:

| # | adset_id | ad_id | net (LTV−spend) | spend | LTV | landing | subs | ROI |
|---|---|---|---:|---:|---:|---:|---:|---:|
| 1 | 120249070293710281 | 120250590167800281 | **8,577.53** | 7,913.09 | 16,490.62 | 6,447 | 162 | 1.08 |
| 2 | 120247207521050744 | 120247207535510744 | 6,300.83 | 7,538.47 | 13,839.30 | 4,414 | 126 | 0.84 |
| 3 | 120245880055940744 | 120245880055960744 | 5,730.25 | 10,769.34 | 16,499.59 | 9,756 | 157 | 0.53 |
| 4 | 120247781374590744 | 120247781374600744 | 5,543.16 | 5,230.89 | 10,774.05 | 4,635 | 111 | 1.06 |
| 5 | 120247440115050744 | 120247440115080744 | 5,380.29 | 7,996.21 | 13,376.50 | 6,792 | 160 | 0.67 |

**Strongest ads:** #1 (EV_WW_Scale_CL_XL_11520+11600) is the only one with both the highest absolute net *and* ROI > 1 — it's profitable, not just big. #4 is nearly identical economically (ROI 1.06, ~$5.5K net on ~$5.2K spend — a much better capital-efficiency profile than #1). #3 buys the *most* revenue ($16.5K) but at ROI 0.53 — half its spend is wasted.

**Would I decide on this alone? No.**
1. **13 days of data, and `ltv_test` is a *potential* revenue snapshot, not realized revenue** — the field sums forward-looking values, so net is an estimate whose accuracy decays with cohort age.
2. **No statistical significance**: 111–162 subscriptions per ad; at typical plan LTV variance the ROI ranking of #1 vs #4 is inside noise.
3. **Attribution mismatch**: funnel/LTV joins on user/device, spend on ad IDs — users clicking multiple ads credit the last touch only.
4. Missing costs (fees, refunds) and missing context on creatives' age (fatigue). Decision: *scale #1 and #4 gradually with a holdout, monitor realized ROAS weekly, cap #3* — not a hard kill/scale call from this table alone.

---

## Task 3 — Subscription plan quality

| Plan | Subs | Total LTV | Avg LTV | Unsub ≤12h |
|---|---:|---:|---:|---:|
| 4Week | 4,670 | 468,116 | 100.24 | 4.60% |
| 12Week | 1,989 | 198,869 | 99.98 | **3.72%** |
| 1Week | 476 | 21,479 | 45.12 | 4.62% |

**Best plan:** **4Week** — it dominates volume (65% of subscribers) and total revenue, with per-sub LTV statistically tied with 12Week (100.24 vs 99.98) *and* it's the default-scale option. **12Week is the quality pick**: equal LTV per sub with the lowest early churn (3.72% vs 4.6%), meaning its LTV is likely more durable. **1Week is clearly weakest**: half the per-sub LTV (45.12) with churn no better than 4Week — it neither retains nor monetizes; its only value could be as a low-friction entry point that upgrades later (not visible in this data).

**Additional data needed before a product decision:**
- realized revenue + refunds/chargebacks per plan (not potential LTV)
- 30/60/90-day retention curves and *full* unsubscribe distribution, not just 12h
- plan-switch/upgrade paths (1Week → 4Week migration would change the verdict)
- price points and margin per plan, payment-method mix
- acquisition channel × plan mix (plan choice is confounded with audience)
- A/B evidence: plan assignment is observational here, not randomized
