---
name: pnl-review
description: Review Binquant entry Telegram notices against completed live or paper bot P&L and propose which entry score factors to promote or demote.
---

# Review entry P&L

Run a read-only review from the repository root. Use the requested UTC
close-time window, defaulting to the last seven days ending now. Capture the
end time once and report the window. Keep results in the conversation.

## Match notices and outcomes

- Read production through `ProductionApi(Config()).client.get_bots()` with
  `status=Status.all`, `include_closed=True` and `bot_name="agent"`. Filter
  by the deal's closing timestamp locally so positions opened before the window
  can still count. Include only closed trades with entry and exit fills.
- Open `agent/entry.sqlite3` with SQLite URI `mode=ro`. Join applied
  `proposals.payload.created_bot_id` to the production bot UUID. The saved
  `score_breakdown` and `gate_analysis` are the data used by the Telegram
  renderer. Label them **delivery unverified** when no export is supplied.
- If the user supplies a Telegram Desktop chat JSON export, verify notices
  using the bot UUID in the dashboard URL. Read links from message text and
  entities. Use the exported scoring breakdown for verified notices, and
  report missing or conflicting matches separately. Match by UUID even when
  the same symbol was traded more than once.
- Estimate P&L in the bot's fiat from signed fill-price change, filled contracts, contract
  multiplier, and recorded commissions and interest. Prefer the proposal's
  saved `contract_multiplier`. For older proposals, use the matching entry
  assessment or a verified contract specification effective on the fill date.
  For partial exits, reconcile all fills or report the trade as unpriced.
  Report funding as unverified unless an authoritative record is available.
  Report matched-but-unpriced trades separately from trades missing notices.
- For Hyperliquid trades, report USDC P&L. Reconcile opening and closing fills
  by order ID, use fees from the exchange fills, and include funding from the
  exchange's account funding records when it can be attributed to the bot.

## Paper bots

Paper bots measure every agent entry, also the ones that live did not open.
Review them when the user asks, or when there are too few live trades. Report
live and paper results separately. Do not add them together: one decision can
have both.

- Read the bots with `client.get_paper_bots()` and the same filters as above.
- Join them to `agent/paper_entry.sqlite3`, opened with `mode=ro`, in the same
  way. The paper bot UUID is in `proposals.payload.created_bot_id`.
- Paper fills are simulated. Use `deal.total_commissions` for fees.
  pybinbot drops the funding field. Read `data[].deal.total_funding` with
  `client.request(url=client.bb_paper_trading_url, params={"status": "all",
  "limit": 200, "offset": 0})` and page with `offset`.
- To compare live and paper, use pairs with the same symbol and decision time.
  Show the difference in order size.
- For `paper-model-v1` and `paper-model-v2`, separately, compare the saved model `score` with
  `baseline_paper_score` for the same paper trades. Group by model and
  reasoning effort. The model score has no gate-point breakdown. Use
  `baseline_paper_score_breakdown` from the matching paper assessment for
  a separate analysis of the rule-based factors. In v1 the model chose its score
  freely. In v2 it is the count of supporting `model_reasons`, out
  of ten, while `baseline_paper_score` stays out of 100. Compare how well each one ranks
  the trades, not their values.

## Model decisions

The model decides which bots open and can close them. Each newer live and paper
proposal has ten `model_reasons`. Count the supporting reasons for the model score.
Report live and paper separately.

- Compare groups by model score, for example 0–3, 4–6 and 7–10. Show the trade
  count, win rate, net and average P&L after fees and funding, and the largest loss.
- For each reason, compare trades where `supports` is true and false. Name the
  reasons that separate good and bad trades, and those that do not.
- Repeat the comparison without the largest win and the largest loss. Check long
  and short trades separately, because one market move can affect many trades.
- Entries that the model refused have no P&L. Read its HOLD assessments and compare
  the later price with the planned direction. Label this as an estimate.
- For model closes, read `CLOSE` decisions from the exit history and compare the
  exit price with the later price and with the saved stop. Say if the close saved or
  lost money.
- With fewer than 30 closed trades in a group, report the result as not yet known.

## Compare entry decision models

- Join the saved proposal's `decision_provenance.model` and
  `decision_provenance.reasoning_effort` to the closed bot by UUID. These
  values identify the model and effort requested by the runner when making the
  entry decision. Review the entry model even if deployment changed before the
  bot closed. Mark supplied decision files and older records with no verified
  deployment evidence as unknown.
- Compare the same exchange, scoring revision and entry mode. For each model
  and effort, show the closed trade count, win rate, net and average P&L, fees
  and funding. When schedule logs and fill records cover the comparison
  window, count only rows with `model_launched: true` as model attempts. Show
  errors after launch, skips before launch, and fills separately. For older
  rows without the launch flag, report attempt counts as unverified. Use
  similar observation periods and report differences in the market, settings,
  and opportunity count before
  attributing any P&L change to a model switch.

## Recommend weights

- Group scores by verified `scoring_revision`, factor name, and maximum
  points. Use the revision on the saved proposal or in the exported notice.
  For older records, identify the deployed rules at assessment time through
  retained evidence or confirmed deployment history. For example, historical
  market-activity open interest and completed 5m open interest used the same
  factor name and maximum. Keep unknown revisions separate from the verified
  comparisons.
- Within each verified revision, compare trades that earned points with
  trades that earned zero. Exclude rows where the factor was absent. Show
  trade counts, win rate, net and average P&L, and whether the conclusion
  changes when excluding the largest loss.
- Review the largest losses against the recorded entry evidence and stop
  fills. Distinguish adverse price moves from execution beyond a stop trigger.
  Describe associations without assigning causation to a score factor.
- Propose explicit current and revised point awards, including any affected
  tiers. Read the current weights from `agent/entry/rules.py` and balance
  proposed reallocations against the current score budget. Leave factors
  unchanged where the evidence is sparse, mixed, or driven by one trade.

Report recommendations only. Reading a notice or reviewing its outcome does
not authorize changing live weights, running entry or exit commands, or
sending Telegram messages.
